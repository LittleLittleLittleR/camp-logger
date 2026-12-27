"""Tests for the read-only connection to Google Sheets, with gspread faked."""
import unittest
from unittest.mock import Mock, patch

from sheets import google_sheets
from sheets.camp_data import CAMP_TABS
from sheets.google_sheets import GOOGLE_TIMEOUT_SECONDS, GoogleSheets


def worksheet(title, values):
	return Mock(title=title, get_all_values=Mock(return_value=values))


class GoogleSheetsTests(unittest.TestCase):
	def setUp(self):
		patch.dict("os.environ", {
			name: "a\\nb" for name in google_sheets.REQUIRED_ENV_KEYS
		}).start()
		self.credentials = patch.object(google_sheets, "Credentials").start()
		self.client = patch.object(google_sheets, "gspread").start().authorize.return_value
		self.addCleanup(patch.stopall)

	def test_asks_google_for_read_only_access_with_a_time_limit(self):
		GoogleSheets("sheet-id")
		scopes = self.credentials.from_service_account_info.call_args.kwargs["scopes"]
		self.assertEqual(scopes, ["https://www.googleapis.com/auth/spreadsheets.readonly"])
		account = self.credentials.from_service_account_info.call_args.args[0]
		self.assertEqual(account["private_key"], "a\nb")  # Vercel stores the key's line breaks as "\\n".
		self.client.set_timeout.assert_called_once_with(GOOGLE_TIMEOUT_SECONDS)
		self.client.open_by_key.assert_called_once_with("sheet-id")

	def test_reads_only_camp_tabs(self):
		private = worksheet("Budget", [["secret"]])
		self.client.open_by_key.return_value.worksheets.return_value = [
			worksheet("Schedule ", [["id"], ["1"]]),
			worksheet("schedule", [["id"], ["an old copy"]]),
			worksheet("items", []),
			private,
		]
		self.assertEqual(GoogleSheets("sheet-id").read_tabs(CAMP_TABS), {"schedule": (["id"], [["1"]]), "items": ([], [])})
		private.get_all_values.assert_not_called()


if __name__ == "__main__":
	unittest.main()
