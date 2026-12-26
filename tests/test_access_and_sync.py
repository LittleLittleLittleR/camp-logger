"""Tests for who may use the admin routes, and for keeping sheet-only data safe during sync."""
import asyncio
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

import httpx
from fastapi.testclient import TestClient

from database import database_main
from database.SQLite import execute
from telegram import tele_main

SECRET = "test-secret"
OWNER_CHAT = 42
REAL_CALL_TELEGRAM_API = tele_main._call_telegram_api
ADMIN_ROUTES = [
	("GET", "/sync/status"),
	("POST", "/sync"),
	("POST", "/telegram/send-test"),
	("POST", "/telegram/set-webhook"),
	("GET", "/telegram/webhook-info"),
	("POST", "/telegram/delete-webhook"),
]


class FakeSheets:
	"""In-memory stand-in for GoogleSheets."""

	def __init__(self, tabs):
		self.tabs = tabs
		self.meta = {}

	def read_all_sheets(self):
		return [
			{"sheetName": name, "columns": values[0], "rows": values[1:]}
			for name, values in self.tabs.items()
			if values
		]

	def overwrite_sheet(self, name, values):
		self.tabs[name] = values

	def get_last_modified_timestamp(self):
		return "2026-01-01T00:00:00Z"

	def get_sync_meta(self, key):
		return self.meta.get(key)

	def set_sync_meta(self, key, value):
		self.meta[key] = value


class AppTestCase(unittest.TestCase):
	"""Runs the app with a temporary database, a fake sheet and a fake Telegram."""

	def setUp(self):
		folder = tempfile.TemporaryDirectory()
		self.addCleanup(folder.cleanup)
		self.db_path = Path(folder.name) / "database.db"
		with sqlite3.connect(self.db_path) as conn:
			conn.execute("CREATE TABLE events (id TEXT, name TEXT)")
		conn.close()

		self.sheets = FakeSheets({})
		self.telegram = AsyncMock(return_value={
			"ok": True,
			"result": {"url": f"https://app.example/telegram/webhook/{SECRET}"},
		})
		for target, name, value in [
			(execute, "DB_PATH", self.db_path),
			(database_main, "GoogleSheets", lambda sheet_id: self.sheets),
			(tele_main, "WEBHOOK_SECRET", SECRET),
			(tele_main, "DEFAULT_CHAT_ID", str(OWNER_CHAT)),
			(tele_main, "BOT_TOKEN", "test-token"),
			(tele_main, "PUBLIC_BASE_URL", "https://app.example"),
			(tele_main, "_call_telegram_api", self.telegram),
		]:
			patcher = patch.object(target, name, value)
			patcher.start()
			self.addCleanup(patcher.stop)
		env = patch.dict("os.environ", {"SHEET_ID": "test"})
		env.start()
		self.addCleanup(env.stop)

		self.client = TestClient(tele_main.app)
		self.admin = {"X-Admin-Secret": SECRET}

	def add_event(self, event_id, name):
		with sqlite3.connect(self.db_path) as conn:
			conn.execute("INSERT INTO events VALUES (?, ?)", (event_id, name))
		conn.close()

	def send_command(self, text, chat_id):
		"""Send a bot command as Telegram would, and return the bot's reply."""
		response = self.client.post(
			f"/telegram/webhook/{SECRET}",
			json={"update_id": 1, "message": {"text": text, "chat": {"id": chat_id}}},
			headers={"X-Telegram-Bot-Api-Secret-Token": SECRET},
		)
		self.assertEqual(response.status_code, 200)
		return self.telegram.call_args.kwargs["payload"]["text"]


class AccessTests(AppTestCase):
	def test_admin_routes_reject_missing_and_wrong_secret(self):
		for method, path in ADMIN_ROUTES:
			for headers in ({}, {"X-Admin-Secret": "wrong"}):
				with self.subTest(path=path, headers=headers):
					self.assertEqual(self.client.request(method, path, headers=headers).status_code, 403)
		self.telegram.assert_not_called()

	def test_admin_routes_stay_closed_when_no_secret_is_configured(self):
		with patch.object(tele_main, "WEBHOOK_SECRET", ""):
			for method, path in ADMIN_ROUTES:
				with self.subTest(path=path):
					response = self.client.request(method, path, headers={"X-Admin-Secret": ""})
					self.assertEqual(response.status_code, 503)

	def test_admin_routes_work_with_secret_and_never_show_it(self):
		for method, path in ADMIN_ROUTES:
			with self.subTest(path=path):
				response = self.client.request(method, path, headers=self.admin)
				self.assertEqual(response.status_code, 200)
				if path in ("/telegram/set-webhook", "/telegram/webhook-info"):
					self.assertNotIn(SECRET, response.text)

	def test_public_routes_stay_open(self):
		for path in ("/", "/health", "/api/tables"):
			self.assertEqual(self.client.get(path).status_code, 200)

	def test_only_owner_chat_can_sync(self):
		self.sheets.tabs = {"events": [["id", "name"], ["1", "Hike"]]}
		for command in ("/sync", "/sync sheets_to_db", "/sync_status", "/sync/status"):
			self.assertIn("only available in the owner's chat", self.send_command(command, 7))
		self.assertEqual(execute.read_table("events")[1], [])

		self.assertIn("Import completed", self.send_command("/sync sheets_to_db", OWNER_CHAT))
		self.assertEqual(execute.read_table("events")[1], [("1", "Hike")])

	def test_bot_sync_stays_closed_when_no_secret_is_configured(self):
		"""Without a secret anyone could post a fake update that claims to come from the owner."""
		with patch.object(tele_main, "WEBHOOK_SECRET", ""):
			self.assertFalse(tele_main._can_sync(OWNER_CHAT))

	def test_telegram_errors_and_logs_hide_the_secret(self):
		url = f"https://app.example/telegram/webhook/{SECRET}"
		response = httpx.Response(400, text=f"bad url {url}")
		with patch.object(tele_main, "_call_telegram_api", REAL_CALL_TELEGRAM_API), \
				patch.object(httpx.AsyncClient, "post", AsyncMock(return_value=response)):
			result = self.client.post("/telegram/set-webhook", headers=self.admin)
		self.assertEqual(result.status_code, 502)
		self.assertNotIn(SECRET, result.text)

		self.telegram.return_value = {"ok": True, "result": {"url": url}}
		with self.assertLogs("telegram.webhook", "INFO") as logs:
			asyncio.run(tele_main._sync_webhook_if_needed())
		self.assertNotIn(SECRET, " ".join(logs.output))

	def test_status_command_does_not_sync(self):
		self.assertIn("Sync status:", self.send_command("/sync_status", OWNER_CHAT))


class SheetSafetyTests(AppTestCase):
	def export(self):
		return self.client.post("/sync", params={"action": "db_to_sheets"}, headers=self.admin)

	def assert_export_refused(self, values):
		self.sheets.tabs = {"events": [list(row) for row in values]}
		response = self.export()
		self.assertEqual(response.status_code, 409)
		self.assertEqual(self.sheets.tabs["events"], values)

	def test_fresh_database_does_not_erase_sheet(self):
		"""A fresh checkout has a new file time, so auto sync picks the database over the sheet."""
		values = [["id", "name"], ["1", "Hike"]]
		self.sheets.tabs = {"events": values}
		response = self.client.post("/sync", headers=self.admin)
		self.assertEqual(response.status_code, 409)
		self.assertEqual(self.sheets.tabs["events"], values)

	def test_refuses_when_database_has_other_rows(self):
		self.add_event("1", "Hike")
		self.assert_export_refused([["id", "name"], ["1", "Hike"], ["2", "Campfire"]])

	def test_refuses_to_drop_row_without_id_duplicate_id_or_extra_column(self):
		self.add_event("1", "Hike")
		self.assert_export_refused([["id", "name"], ["1", "Hike"], ["", "Campfire"]])
		self.assert_export_refused([["id", "name"], ["1", "Hike"], ["1", "Campfire"]])
		self.assert_export_refused([["id", "name", "day"], ["1", "Hike", "Monday"]])

	def test_refuses_repeated_header(self):
		self.add_event("1", "Hike")
		self.assert_export_refused([["id", "name", "name"], ["1", "Hike", "Only in sheet"]])

	def test_auto_sync_adds_rows_but_never_changes_existing_ones(self):
		self.add_event("1", "Hike")
		self.add_event("2", "Campfire")
		edited = [["id", "name"], ["1", "Hike moved"]]
		self.sheets.tabs = {"events": edited}
		self.assertEqual(self.client.post("/sync", headers=self.admin).status_code, 409)
		self.assertEqual(self.sheets.tabs["events"], edited)

		self.sheets.tabs = {"events": [["id", "name"], ["1", "Hike"]]}
		self.assertEqual(self.client.post("/sync", headers=self.admin).status_code, 200)
		self.assertEqual(self.sheets.tabs["events"], [["id", "name"], ["1", "Hike"], ["2", "Campfire"]])

	def test_exports_new_and_updated_rows(self):
		self.add_event("1", "Night hike")
		self.add_event("2", "Campfire")
		self.sheets.tabs = {"events": [["id", "name"], ["1", "Hike"], ["", ""]], "my notes": [["x"], ["y"]]}
		self.assertEqual(self.export().status_code, 200)
		self.assertEqual(self.sheets.tabs["events"], [["id", "name"], ["1", "Night hike"], ["2", "Campfire"]])
		self.assertEqual(self.sheets.tabs["my notes"], [["x"], ["y"]])


if __name__ == "__main__":
	unittest.main()
