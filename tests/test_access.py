"""Tests for who may use the admin routes, plus the shared setup for tests that run the app."""
import asyncio
import json
import os
import unittest
from unittest.mock import AsyncMock, patch

import httpx
from fastapi.testclient import TestClient

from sheets import camp_data
from telegram import tele_main

SECRET = "test-secret"
CHAT = -42
# The same number without the minus sign, which must count as a different chat.
OTHER_CHAT = 42
REAL_CALL_TELEGRAM_API = tele_main._call_telegram_api
ADMIN_ROUTES = [
	("POST", "/telegram/send-test"),
	("POST", "/telegram/set-webhook"),
	("GET", "/telegram/webhook-info"),
	("POST", "/telegram/delete-webhook"),
]


class AppTestCase(unittest.TestCase):
	"""Runs the app with a fake Google Sheet and a fake Telegram."""

	def setUp(self):
		self.tabs = {}
		self.sheet = patch.object(camp_data, "GoogleSheets").start()
		self.sheet.return_value.read_tabs.side_effect = lambda names: dict(self.tabs)
		self.telegram = AsyncMock(return_value={
			"ok": True,
			"result": {"url": f"https://app.example/telegram/webhook/{SECRET}"},
		})
		for target, name, value in [
			(camp_data, "_cached", None),
			(camp_data, "_next_load", 0.0),
			(tele_main, "WEBHOOK_SECRET", SECRET),
			(tele_main, "GROUP_CHAT_ID", str(CHAT)),
			(tele_main, "BOT_TOKEN", "test-token"),
			(tele_main, "PUBLIC_BASE_URL", "https://app.example"),
			(tele_main, "_call_telegram_api", self.telegram),
		]:
			patch.object(target, name, value).start()
		patch.dict(os.environ, {"SHEET_ID": "test"}).start()
		self.addCleanup(patch.stopall)

		self.client = TestClient(tele_main.app)
		self.admin = {"X-Admin-Secret": SECRET}

	def send_update(self, **update):
		"""Send an update as Telegram would."""
		response = self.client.post(
			f"/telegram/webhook/{SECRET}",
			json={"update_id": 1, **update},
			headers={"X-Telegram-Bot-Api-Secret-Token": SECRET},
		)
		self.assertEqual(response.status_code, 200)

	def ask(self, text, chat=CHAT):
		"""Send a bot command and return the text of the bot's reply, which is the caption if it is a picture."""
		self.telegram.reset_mock()
		with patch.object(tele_main, "_upload_to_telegram") as upload:
			self.send_update(message={"text": text, "chat": {"id": chat}})
		if self.telegram.called:
			return self.telegram.call_args.kwargs["payload"]["text"]
		fields = upload.call_args.args[-1]
		return fields["caption"] if "caption" in fields else json.loads(fields["media"])[0]["caption"]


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
		for path in ("/", "/health"):
			self.assertEqual(self.client.get(path).status_code, 200)

	def test_updates_without_telegrams_secret_are_rejected(self):
		response = self.client.post(
			"/telegram/webhook",
			json={"update_id": 1, "message": {"text": "/help", "chat": {"id": CHAT}}},
		)
		self.assertEqual(response.status_code, 403)
		self.telegram.assert_not_called()

	def test_other_chats_get_no_reply(self):
		for text in ("/start", "/help", "/day 1", "/tables"):
			self.send_update(message={"text": text, "chat": {"id": OTHER_CHAT}})
		self.send_update(callback_query={
			"id": "1", "data": "table:get:schedule", "message": {"message_id": 5, "chat": {"id": OTHER_CHAT}},
		})
		self.send_update(callback_query={"id": "1", "data": "table:get:schedule"})
		self.send_update(message={"chat": {"id": OTHER_CHAT}, "migrate_to_chat_id": -100})
		self.telegram.assert_not_called()
		self.sheet.assert_not_called()

	def test_normal_messages_in_the_group_get_no_reply(self):
		self.send_update(message={"text": "Where is the rope?", "chat": {"id": CHAT}})
		self.telegram.assert_not_called()

	def test_without_a_group_the_bot_only_tells_each_chat_its_id(self):
		with patch.object(tele_main, "GROUP_CHAT_ID", ""):
			for text in ("/start", "/day 1", "/tables"):
				self.assertIn("This chat's ID is 42.", self.ask(text, OTHER_CHAT))
			self.telegram.reset_mock()
			self.send_update(message={"text": "hello", "chat": {"id": OTHER_CHAT}})
			self.send_update(callback_query={
				"id": "1", "data": "table:get:schedule", "message": {"message_id": 5, "chat": {"id": OTHER_CHAT}},
			})
			self.telegram.assert_not_called()
		self.sheet.assert_not_called()

	def test_new_id_is_posted_when_the_group_becomes_a_supergroup(self):
		self.send_update(message={"chat": {"id": CHAT}, "migrate_to_chat_id": -100123})
		payload = self.telegram.call_args.kwargs["payload"]
		self.assertEqual(payload["chat_id"], -100123)
		self.assertIn("This chat's ID is -100123.", payload["text"])

	def test_sync_no_longer_exists(self):
		self.assertEqual(self.client.post("/sync", headers=self.admin).status_code, 404)
		self.assertIn("Unknown command", self.ask("/sync db_to_sheets"))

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


if __name__ == "__main__":
	unittest.main()
