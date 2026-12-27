"""Tests for the bot's answers, and for how it reads and caches the sheet."""
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import AsyncMock, patch

import httpx

from sheets import camp_data
from sheets.camp_data import CampData
from telegram import tele_main
from telegram.camp_answers import SHORTENED_NOTE, _parse_number, _parse_time, answer_day, shorten
from tests.test_access import CHAT, AppTestCase

CAMP_TABS = {
	"events": (
		["id", "name", "day", "start_time", "end_time", "location_id"],
		[
			["1", "Campfire", "1", "19:30", "21:00", "1"],
			["2", "Hike", "1", "9:00", "11:00", "9"],
			["3", "Camp breakfast", "2", "", "", ""],
		],
	),
	"locations": (["id", "name"], [["1", "COOS Chapel"]]),
	"items": (["id", "name", "current_amount"], [["1", "Rope", "9"], ["2", "Torch", "20"]]),
	"allocations": (
		["id", "item_id", "event_id", "needed_amount"],
		[["1", "1", "1", "10"], ["2", "2", "1", "10"], ["3", "8", "2", ""]],
	),
	"categories": (["id", "name"], []),
}


class CampAnswerTests(AppTestCase):
	def setUp(self):
		super().setUp()
		self.tabs = dict(CAMP_TABS)

	def reload_next_time(self):
		camp_data._next_load = 0.0

	def fail_google(self):
		return patch.object(camp_data, "GoogleSheets", side_effect=OSError("offline"))

	def test_day_lists_events_in_time_order_with_places(self):
		self.assertEqual(
			self.ask("/day 1"),
			"Events on Day 1:\n"
			"\n9:00 to 11:00: Hike\nPlace: unknown (id 9)\n"
			"\n19:30 to 21:00: Campfire\nPlace: COOS Chapel",
		)
		for same_question in ("/day Day 1", "/DAY@camp_bot  day1", "/day\n1", "/day\t1"):
			self.assertEqual(self.ask(same_question), self.ask("/day 1"))
		self.assertIn("time not set: Camp breakfast\nPlace: not set", self.ask("/day 2"))

	def test_day_without_a_match_lists_known_days(self):
		self.assertIn("Days with events: 1, 2", self.ask("/day"))
		self.assertIn("No events found for '5'.\nDays with events: 1, 2", self.ask("/day 5"))

	def test_event_shows_items_and_compares_amounts_as_numbers(self):
		self.assertEqual(
			self.ask("/event campfire"),
			"Campfire\nWhen: Day 1, 19:30 to 21:00\nPlace: COOS Chapel\nItems:\n"
			"- Rope: need 10, have 9 (short by 1)\n"
			"- Torch: need 10, have 20",
		)
		self.assertIn("unknown item (id 8): need ?, have ?", self.ask("/event Hike"))
		self.assertIn("Items: none listed", self.ask("/event breakfast"))

	def test_times_sort_in_common_formats(self):
		times = ["12:15 am", "7.30am", "9", "930", "11:00:00 AM", "1:10 p.m.", "1530", "6pm", "19:30hrs", "24:00", "after lunch"]
		self.assertEqual(sorted(reversed(times), key=_parse_time), times)

	def test_amounts(self):
		for text, number in [("1,000", 1000), ("2.5", 2.5), ("1,5", None), ("10m", None), ("inf", None), ("nan", None), ("", None)]:
			with self.subTest(text=text):
				self.assertEqual(_parse_number(text), number)

	def test_exact_event_name_wins_over_partial_matches(self):
		columns, rows = CAMP_TABS["events"]
		self.tabs["events"] = (columns, [["4", "Hike briefing", "1", "", "", ""], *rows])
		self.assertTrue(self.ask("/event hike").startswith("Hike\n"))

	def test_event_with_several_or_no_matches(self):
		self.assertEqual(self.ask("/event camp"), "Several events match 'camp':\nCampfire\nCamp breakfast")
		self.assertIn("No event found for 'swim'", self.ask("/event swim"))
		self.assertIn("Which event?", self.ask("/event"))

	def test_blank_and_repeated_headers_do_not_break_answers(self):
		self.tabs["events"] = (["id", "Name ", "Day", "", "name", "Start Time"], [["1", "Hike", "1", "x", "Other", "9:00"], [""] * 6])
		self.assertIn("9:00: Hike", self.ask("/day 1"))

	def test_empty_sheet(self):
		self.tabs = {}
		self.assertIn("no days filled in", self.ask("/day 1"))
		self.assertIn("no events yet", self.ask("/event Hike"))
		self.assertIn("no camp tables yet", self.ask("/tables"))

	def test_day_spellings_are_listed_once(self):
		self.tabs["events"] = (["name", "day"], [["A", "Day 1"], ["B", "1"], ["C", "2"]])
		self.assertIn("Days with events: Day 1, 2", self.ask("/day"))

	def test_sheet_is_reloaded_after_the_cache_expires(self):
		self.ask("/day 1")
		self.tabs["events"] = (["id", "name", "day"], [["1", "Bonfire", "1"]])
		self.assertIn("Campfire", self.ask("/day 1"))
		self.reload_next_time()
		self.assertIn("Bonfire", self.ask("/day 1"))

	def test_google_failure_uses_the_last_copy_and_says_so(self):
		self.ask("/day 1")
		self.reload_next_time()
		with self.fail_google() as google, self.assertLogs(camp_data.logger, "ERROR"):
			for _ in range(2):
				reply = self.ask("/day 1")
				self.assertIn("may be out of date", reply)
				self.assertIn("Campfire", reply)
			self.assertEqual(google.call_count, 1)
			data = camp_data.load_camp_data()
		self.assertIn("may be out of date", tele_main._table_contents_reply("events", data)["caption"])

		self.reload_next_time()
		self.assertNotIn("may be out of date", self.ask("/day 1"))

	def test_google_failure_without_a_copy_asks_to_try_again(self):
		with self.fail_google() as google, self.assertLogs(camp_data.logger, "ERROR"):
			for command in ("/day 1", "/event Hike", "/tables"):
				self.assertIn("Please try again", self.ask(command))
			self.press("tables:back")
			self.assertIn("Please try again", self.telegram.call_args.kwargs["payload"]["text"])
			self.assertIn("Commands:", self.ask("/help"))
			self.assertEqual(google.call_count, 1)
		self.reload_next_time()
		self.assertIn("Campfire", self.ask("/day 1"))

	def press(self, button):
		self.send_update(callback_query={
			"id": "1", "data": button, "message": {"message_id": 5, "chat": {"id": CHAT}},
		})

	def test_table_buttons(self):
		self.assertEqual(self.ask("/tables"), "Choose a table:")
		keyboard = self.telegram.call_args.kwargs["payload"]["reply_markup"]["inline_keyboard"]
		self.assertEqual([row[0]["text"] for row in keyboard], list(CAMP_TABS))

		with patch.object(tele_main, "_send_telegram_photo") as send_photo:
			self.press("table:get:events")
		self.assertEqual(send_photo.call_args.kwargs["caption"], "events (3 rows)")

		self.press("table:get:categories")
		self.assertIn("has no rows", self.telegram.call_args.kwargs["payload"]["text"])
		self.press("table:select:private notes")
		self.assertIn("does not exist", self.telegram.call_args.kwargs["payload"]["text"])
		self.press("tables:back")
		self.assertEqual(self.telegram.call_args.kwargs["payload"]["text"], "Choose a table:")

	def test_large_tables_are_sent_as_a_file(self):
		response = httpx.Response(200, json={"ok": True})
		for row_count, method in [(3, "sendPhoto"), (215, "sendDocument"), (400, "sendDocument")]:
			self.tabs["items"] = (["id", "name"], [[str(i), "Rope"] for i in range(row_count)])
			self.reload_next_time()
			with patch.object(httpx.AsyncClient, "post", AsyncMock(return_value=response)) as post:
				self.press("table:get:items")
			self.assertTrue(post.call_args.args[0].endswith(method))

	def test_messages_at_the_same_time_load_the_sheet_once(self):
		self.sheet.side_effect = lambda sheet_id: time.sleep(0.05) or self.sheet.return_value
		with ThreadPoolExecutor(8) as pool:
			list(pool.map(lambda _: camp_data.load_camp_data(), range(8)))
		self.assertEqual(self.sheet.call_count, 1)

	def test_button_is_acknowledged_before_the_sheet_is_loaded(self):
		self.sheet.return_value.read_tabs.side_effect = lambda names: (
			self.assertEqual(self.telegram.call_args.args[0], "answerCallbackQuery") or dict(self.tabs)
		)
		with self.assertNoLogs(camp_data.logger, "ERROR"):
			self.press("tables:back")

	def test_sheet_is_loaded_outside_the_main_thread(self):
		"""A slow sheet must not hold up other requests."""
		threads = []
		self.sheet.return_value.read_tabs.side_effect = lambda names: threads.append(threading.current_thread().name) or {}
		self.ask("/day 1")
		self.reload_next_time()
		self.press("tables:back")
		self.assertEqual(len(threads), 2)
		for name in threads:
			self.assertTrue(name.startswith("asyncio_"), name)

	def test_missing_sheet_id_is_reported(self):
		with patch.dict("os.environ", {"SHEET_ID": ""}), self.assertLogs(camp_data.logger, "ERROR") as logs:
			self.assertIn("Please try again", self.ask("/day 1"))
		self.assertIn("SHEET_ID is not configured", logs.output[0])

	def test_help_lists_every_command(self):
		for command in ("/day", "/event", "/tables"):
			self.assertIn(command, self.ask("/help"))

	def test_long_answers_fit_in_one_message(self):
		rows = [[str(i), "\N{CAMPING}" * 20, "1"] for i in range(300)]
		data = CampData({"events": (["id", "name", "day"], rows)}, is_current=True)
		reply = shorten(answer_day(data, "1"))
		self.assertTrue(reply.endswith(SHORTENED_NOTE))
		self.assertLessEqual(len(reply.encode("utf-16-le")) // 2, 4096)

		reply = self.ask("/event " + "x" * 5000)
		self.assertTrue(reply.startswith("No event found for 'xxx"))
		self.assertLessEqual(len(reply), 4096)
