"""Tests for the bot's answers, and for how it reads and caches the sheet."""
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import AsyncMock, patch

import httpx
from fastapi import HTTPException
from gspread.exceptions import SpreadsheetNotFound

from sheets import camp_data
from sheets.camp_data import CampData
from telegram import tele_main
from telegram.camp_answers import SHORTENED_NOTE, _parse_time, answer_day, shorten
from tests.test_access import CHAT, AppTestCase

CAMP_TABS = {
	"schedule": (
		["Day", "Start", "End", "Activity", "Place", "Notes"],
		[
			["1", "7:30 PM", "9:00 PM", "Versus Games", "Hall", "Bring water"],
			["1", "9:00 AM", "11:00 AM", "Hike", "", ""],
			["2", "", "", "Camp breakfast", "Canteen", ""],
		],
	),
	"items": (
		["Item", "Total", "Get From", "Status", "Return To", "Notes"],
		[
			["Chair", "24", "Campsite", "Not obtained", "", ""],
			["Plastic Cup", "20", "Church", "Obtained", "Church", "Wash first"],
			["Foam Ball", "6", "Borrow (CCSS)", "", "CCSS", ""],
			["Paper Cup", "", "", "Returned", "", ""],
		],
	),
	"needs": (
		["Item", "Activity", "Game", "Quantity", "Needed By"],
		[
			["Chair", "Versus Games", "Captain's Ball", "2", "Day 0"],
			["Plastic Cup", "Versus Games", "Dodge Ball", "12", ""],
			["foam ball ", "Versus Games", "Dodge Ball", "5", ""],
			["Whistle", "Versus Games", "", "", ""],
		],
	),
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
			"\n9:00 AM to 11:00 AM: Hike\nPlace: not set\n"
			"\n7:30 PM to 9:00 PM: Versus Games\nPlace: Hall\nNotes: Bring water",
		)
		for same_question in ("/day Day 1", "/DAY@camp_bot  day1", "/day\n1", "/day\t1"):
			self.assertEqual(self.ask(same_question), self.ask("/day 1"))
		self.assertIn("time not set: Camp breakfast\nPlace: Canteen", self.ask("/day 2"))

	def test_day_without_a_match_lists_known_days(self):
		self.assertIn("Days with events: 1, 2", self.ask("/day"))
		self.assertIn("No events found for '5'.\nDays with events: 1, 2", self.ask("/day 5"))

	def test_event_shows_an_activity_with_items_by_game(self):
		self.assertEqual(
			self.ask("/event versus games"),
			"Versus Games\nWhen: Day 1, 7:30 PM to 9:00 PM\nPlace: Hall\nNotes: Bring water\nItems:\n"
			"- Whistle: ? | not in the Items tab\n"
			"\nCaptain's Ball\n- Chair: 2 | Not obtained | Campsite\n"
			"\nDodge Ball\n- Plastic Cup: 12 | Obtained\n- foam ball: 5 | status not set | Borrow (CCSS)",
		)
		self.assertIn("Items: none listed", self.ask("/event Hike"))

	def test_event_shows_one_game(self):
		reply = self.ask("/event captain\N{RIGHT SINGLE QUOTATION MARK}s  ball")
		self.assertTrue(reply.startswith("Captain's Ball (Versus Games)\nWhen: Day 1"), reply)
		self.assertTrue(reply.endswith("Items:\n- Chair: 2 | Not obtained | Campsite"), reply)

	def test_game_in_two_activities_shows_both(self):
		columns, rows = CAMP_TABS["needs"]
		self.tabs["needs"] = (columns, [*rows, ["Rope", "Hike", "Dodge Ball", "3", ""]])
		reply = self.ask("/event dodge ball")
		self.assertIn("Dodge Ball (Versus Games)", reply)
		self.assertIn("Dodge Ball (Hike)\nWhen: Day 1, 9:00 AM to 11:00 AM\nPlace: not set\nItems:\n- Rope: 3", reply)

	def test_names_of_only_punctuation_match_nothing(self):
		self.assertIn("No event found", self.ask("/event '"))
		self.assertIn("No event found", self.ask("/event dodgeball"))

	def test_event_missing_from_the_schedule(self):
		self.tabs["schedule"] = (["Day", "Activity"], [])
		self.assertIn("When: not in the Schedule tab\nItems:\n- Plastic Cup: 12", self.ask("/event dodge"))

	def test_item_shows_its_source_and_uses(self):
		self.assertEqual(
			self.ask("/item chair"),
			"Chair\nTotal: 24\nGet from: Campsite\nStatus: Not obtained\nUsed for:\n- Captain's Ball: 2, by Day 0",
		)
		self.assertIn("Return to: Church\nNotes: Wash first\nUsed for:\n- Dodge Ball: 12", self.ask("/item plastic"))
		self.assertEqual(self.ask("/item cup"), "Several items match 'cup':\nPlastic Cup\nPaper Cup")
		self.assertIn("No item found for 'tent'", self.ask("/item tent"))
		self.assertIn("Which item?", self.ask("/item"))

	def test_missing_lists_items_by_source(self):
		self.assertEqual(
			self.ask("/missing"),
			"Not obtained yet (2 of 4 items):\n\nBorrow (CCSS)\n- Foam Ball: 6\n\nCampsite\n- Chair: 24",
		)
		self.tabs["items"] = (["Item", "Status"], [["Rope", "OBTAINED"]])
		self.reload_next_time()
		self.assertEqual(self.ask("/missing"), "Everything has been obtained.")

	def test_times_sort_in_common_formats(self):
		times = ["12:15 am", "7.30am", "9", "930", "11:00:00 AM", "1:10 p.m.", "1530", "6pm", "19:30hrs", "24:00", "after lunch"]
		self.assertEqual(sorted(reversed(times), key=_parse_time), times)

	def test_exact_event_name_wins_over_partial_matches(self):
		columns, rows = CAMP_TABS["schedule"]
		self.tabs["schedule"] = (columns, [["1", "", "", "Hike briefing", "", ""], *rows])
		self.assertTrue(self.ask("/event hike").startswith("Hike\n"))

	def test_event_with_several_or_no_matches(self):
		self.assertEqual(self.ask("/event ball"), "Several events match 'ball':\nCaptain's Ball\nDodge Ball")
		self.assertIn("No event found for 'swim'", self.ask("/event swim"))
		self.assertIn("Which event?", self.ask("/event"))

	def test_blank_and_repeated_headers_do_not_break_answers(self):
		self.tabs["schedule"] = (["Activity ", "DAY", "", "activity", "Start"], [["Hike", "1", "x", "Other", "9:00"], [""] * 5])
		self.assertIn("9:00: Hike", self.ask("/day 1"))

	def test_empty_sheet(self):
		self.tabs = {}
		self.assertIn("no days filled in", self.ask("/day 1"))
		self.assertIn("no activities yet", self.ask("/event Hike"))
		self.assertIn("no items yet", self.ask("/item Rope"))
		self.assertIn("no items yet", self.ask("/missing"))
		self.assertIn("no camp tables yet", self.ask("/tables"))

	def test_day_spellings_are_listed_once(self):
		self.tabs["schedule"] = (["Activity", "Day"], [["A", "Day 1 (12/12)"], ["B", "1"], ["C", "2"]])
		self.assertIn("Days with events: Day 1 (12/12), 2", self.ask("/day"))
		self.assertIn("time not set: B", self.ask("/day 1"))

	def test_sheet_is_reloaded_after_the_cache_expires(self):
		self.ask("/day 1")
		self.tabs["schedule"] = (["Activity", "Day"], [["Bonfire", "1"]])
		self.assertIn("Hike", self.ask("/day 1"))
		self.reload_next_time()
		self.assertIn("Bonfire", self.ask("/day 1"))

	def test_google_failure_uses_the_last_copy_and_says_so(self):
		self.ask("/day 1")
		self.reload_next_time()
		with self.fail_google() as google, self.assertLogs(camp_data.logger, "ERROR"):
			for _ in range(2):
				reply = self.ask("/day 1")
				self.assertIn("may be out of date", reply)
				self.assertIn("Hike", reply)
			self.assertEqual(google.call_count, 1)
			data = camp_data.load_camp_data()
		self.assertIn("may be out of date", tele_main._table_contents_reply("schedule", data)["caption"])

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
		self.assertIn("Hike", self.ask("/day 1"))

	def press(self, button):
		self.send_update(callback_query={
			"id": "1", "data": button, "message": {"message_id": 5, "chat": {"id": CHAT}},
		})

	def test_table_buttons(self):
		self.assertEqual(self.ask("/tables"), "Choose a table:")
		keyboard = self.telegram.call_args.kwargs["payload"]["reply_markup"]["inline_keyboard"]
		self.assertEqual([row[0]["text"] for row in keyboard], list(CAMP_TABS))

		with patch.object(tele_main, "_send_telegram_photo") as send_photo:
			self.press("table:get:schedule")
		self.assertEqual(send_photo.call_args.kwargs["caption"], "schedule (3 rows)")

		self.tabs["needs"] = (["Item"], [])
		self.reload_next_time()
		self.press("table:get:needs")
		self.assertIn("has no rows", self.telegram.call_args.kwargs["payload"]["text"])
		self.press("table:select:private notes")
		self.assertIn("does not exist", self.telegram.call_args.kwargs["payload"]["text"])
		self.press("tables:back")
		self.assertEqual(self.telegram.call_args.kwargs["payload"]["text"], "Choose a table:")

	def fail_telegram(self, failing_method, reason):
		"""Make one Telegram method fail the way _call_telegram_api reports it."""
		async def call(method, **_):
			if method == failing_method:
				raise HTTPException(status_code=502, detail=f"Telegram {method} failed: {reason}")
			return {"ok": True}
		self.telegram.side_effect = call

	def sent_texts(self):
		return [
			call.kwargs["payload"]["text"] for call in self.telegram.call_args_list if call.args[0] == "sendMessage"
		]

	# press() checks for status 200. With any other status, Telegram holds back the user's next button presses.
	def test_pressing_a_button_twice_does_not_block_the_next_press(self):
		self.fail_telegram("editMessageText", "Bad Request: message is not modified: same content")
		self.press("table:select:schedule")
		self.press("tables:back")
		self.assertEqual(self.sent_texts(), [])

	def test_an_old_button_press_is_still_answered(self):
		self.fail_telegram("answerCallbackQuery", "Bad Request: query is too old")
		with patch.object(tele_main, "_send_telegram_photo") as send_photo, \
				self.assertLogs("telegram.webhook", "WARNING"):
			self.press("table:get:schedule")
		send_photo.assert_called_once()

	def test_a_failed_answer_is_reported_in_the_group(self):
		for error in (httpx.ReadTimeout("slow"), HTTPException(status_code=502, detail="refused")):
			self.telegram.reset_mock()
			with patch.object(tele_main, "_send_telegram_photo", side_effect=error), \
					self.assertLogs("telegram.webhook", "ERROR"):
				self.press("table:get:schedule")
			self.assertIn("Please try again", self.sent_texts()[0])

	def test_a_failed_command_does_not_block_the_next_one(self):
		self.fail_telegram("sendMessage", "Too Many Requests")
		with self.assertLogs("telegram.webhook", "ERROR"):
			self.ask("/tables")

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
			self.assertIn("SHEET_ID setting is empty", self.ask("/day 1"))
		self.assertIn("SHEET_ID is not configured", logs.output[0])

	def test_sheet_problems_say_what_to_check(self):
		for error, advice in [(SpreadsheetNotFound("private"), "Check the SHEET_ID"), (PermissionError("private"), "Share the sheet")]:
			self.reload_next_time()
			with patch.object(camp_data, "GoogleSheets", side_effect=error), self.assertLogs(camp_data.logger, "ERROR"):
				reply = self.ask("/day 1")
			self.assertIn(advice, reply)
			self.assertNotIn("private", reply)

	def test_help_lists_every_command(self):
		for command in ("/day", "/event", "/item", "/missing", "/tables"):
			self.assertIn(command, self.ask("/help"))

	def test_long_answers_fit_in_one_message(self):
		rows = [[str(i), "\N{CAMPING}" * 20, "1"] for i in range(300)]
		data = CampData({"schedule": (["id", "activity", "day"], rows)}, is_current=True)
		reply = shorten(answer_day(data, "1"))
		self.assertTrue(reply.endswith(SHORTENED_NOTE))
		self.assertLessEqual(len(reply.encode("utf-16-le")) // 2, 4096)

		reply = self.ask("/event " + "x" * 5000)
		self.assertTrue(reply.startswith("No event found for 'xxx"))
		self.assertLessEqual(len(reply), 4096)
