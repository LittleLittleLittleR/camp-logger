"""Tests for the table images: what they show, and how they are sent to Telegram."""
import io
import json
from unittest.mock import AsyncMock, patch

import httpx
from fastapi import HTTPException
from PIL import Image

from sheets.camp_data import CampData
from telegram import table_image, tele_main
from tests.test_access import CHAT, AppTestCase
from tests.test_camp_answers import CAMP_TABS

ITEM_COLUMNS = ["Item", "Category", "Total", "Get From", "Status", "Return To", "Notes"]


def many_items(count):
	return ITEM_COLUMNS, [[f"Item {i}", "Games", "2", "Buy", "Not obtained", "Church", f"Note {i}"] for i in range(count)]


class TableImageTests(AppTestCase):
	def setUp(self):
		super().setUp()
		self.tabs = dict(CAMP_TABS)
		self.drawn = []

	def draw(self, table_name, columns, rows):
		"""Draw a table and return its page sizes. self.drawn holds every text put on them."""
		data = CampData({table_name: (columns, rows)}, is_current=True)
		return self.record(lambda: table_image.draw_table(table_name, data))

	def draw_answer(self, draw, question):
		"""Draw the answer to a camp question from self.tabs, and return the texts on it."""
		self.drawn = []
		self.record(lambda: draw(CampData(self.tabs, is_current=True), question))
		return self.drawn

	def record(self, draw_pages):
		real_text = table_image.ImageDraw.ImageDraw.text

		def record_text(draw, position, text, *args, **kwargs):
			font = kwargs["font"]
			if kwargs.get("anchor") is None:
				self.assertLessEqual(position[0] + font.getlength(text), table_image.PAGE_WIDTH - table_image.MARGIN + 1)
			self.drawn.append(text)
			return real_text(draw, position, text, *args, **kwargs)

		with patch.object(table_image.ImageDraw.ImageDraw, "text", record_text):
			pages = draw_pages()
		return [Image.open(io.BytesIO(page)).size for page in pages]

	def test_every_table_shows_every_value(self):
		for table_name, (columns, rows) in CAMP_TABS.items():
			with self.subTest(table=table_name):
				self.drawn = []
				self.draw(table_name, columns, rows)
				words = " ".join(self.drawn).split()
				for value in " ".join(cell for row in rows for cell in row).split():
					self.assertTrue(any(value in word for word in words), value)

	def test_long_tables_are_split_between_rows(self):
		columns, rows = many_items(40)
		sizes = self.draw("items", columns, rows)
		self.assertGreater(len(sizes), 1)
		self.assertTrue(all(width == 1080 and height <= 1280 for width, height in sizes))
		self.assertEqual([text for text in self.drawn if text.startswith("Item ")], [row[0] for row in rows])
		self.assertIn(f"2 of {len(sizes)}", self.drawn)
		self.assertIn("Games (continued)", self.drawn)

	def test_long_text_is_wrapped_and_not_lost(self):
		long_word = "x" * 200
		self.draw("items", ITEM_COLUMNS, [[long_word, "", "many words " * 20, "", "", "", ""]])
		self.assertEqual("".join(self.drawn).count("x"), 200)
		self.assertEqual(" ".join(self.drawn).count("many"), 20)

	def test_columns_added_by_the_user_are_shown(self):
		self.draw("schedule", ["Day", "Activity", "In Charge"], [["1", "Hike", "Sam"]])
		self.assertIn("In charge: Sam", self.drawn)

	def test_days_are_in_order_and_unset_days_come_last(self):
		self.draw("schedule", ["Day", "Activity"], [["", "A"], ["10", "B"], ["2", "C"], ["Day 2", "D"]])
		headings = [text for text in self.drawn if text in ("Day 2", "Day 10", "Day not set")]
		self.assertEqual(headings, ["Day 2", "Day 10", "Day not set"])

	def test_full_table_has_room_for_short_rows_and_many_rows(self):
		image, shown_count = table_image.draw_full_table(["Item", "Status"], [["Rope"]] * 500)
		header_and_rows = Image.open(io.BytesIO(image)).height / (table_image.MAX_FULL_ROWS + 1)
		self.assertEqual(header_and_rows, 83)
		self.assertEqual(shown_count, 200)

	def test_huge_cells_stay_within_the_limits(self):
		for cell in ("many words " * 500, "x" * 5000, "a\n" * 500):
			with self.subTest(cell=cell[:12]):
				rows = [[cell] * 7] * 25
				for width, height in self.draw("items", ITEM_COLUMNS, rows):
					self.assertLessEqual(width + height, 10_000)  # Telegram's limit for a photo
				image, shown_count = table_image.draw_full_table(ITEM_COLUMNS, rows)
				width, height = Image.open(io.BytesIO(image)).size
				self.assertLessEqual(width * height, table_image.MAX_FULL_PIXELS)
				self.assertGreater(shown_count, 0)

	def test_line_breaks_are_allowed_in_every_cell_and_header(self):
		columns = [f"{column}\n" for column in ITEM_COLUMNS]
		self.draw("items", columns, [["A\nB"] * 7])
		self.assertIn("A B", self.drawn)
		self.assertIn("Return to: A B", self.drawn)
		table_image.draw_full_table(["Two\nlines"], [["A\nB"]])

	def sent_by(self, action):
		"""Run action with a fake upload. Return (method, form fields, file names) of each call to Telegram."""
		response = httpx.Response(200, json={"ok": True})
		with patch.object(httpx.AsyncClient, "post", AsyncMock(return_value=response)) as post:
			action()
		return [
			(call.args[0].rsplit("/", 1)[1], call.kwargs["data"], list(call.kwargs["files"]))
			for call in post.call_args_list
		]

	def get_table(self, name):
		self.send_update(callback_query={
			"id": "1", "data": f"table:get:{name}", "message": {"message_id": 5, "chat": {"id": CHAT}},
		})

	def test_short_table_is_one_photo(self):
		sent = self.sent_by(lambda: self.get_table("schedule"))
		self.assertEqual(sent, [("sendPhoto", {"chat_id": str(CHAT), "caption": "schedule (3 rows)"}, ["photo"])])

	def test_long_table_is_an_album_and_a_file(self):
		self.tabs["items"] = many_items(40)
		(album, fields, files), (document, file_fields, _) = self.sent_by(lambda: self.get_table("items"))
		self.assertEqual((album, document), ("sendMediaGroup", "sendDocument"))
		media = json.loads(fields["media"])
		self.assertEqual([photo["media"] for photo in media], [f"attach://{name}" for name in files])
		self.assertEqual([photo.get("caption") for photo in media], ["items (40 rows)"] + [None] * (len(media) - 1))
		self.assertEqual(file_fields["caption"], "Full table, for zooming in")

	def test_very_long_table_uses_several_albums_up_to_the_page_limit(self):
		self.tabs["items"] = many_items(400)
		*albums, (_, file_fields, _) = self.sent_by(lambda: self.get_table("items"))
		self.assertEqual([len(files) for _, _, files in albums], [10, 10])
		self.assertEqual(file_fields["caption"], "First 200 rows, for zooming in")

	def test_missing_is_sent_as_an_image(self):
		sent = self.sent_by(lambda: self.send_update(message={"text": "/missing", "chat": {"id": CHAT}}))
		self.assertEqual(sent[0][:2], ("sendPhoto", {"chat_id": str(CHAT), "caption": "Items not obtained yet"}))

	def test_day_picture_shows_events_in_time_order(self):
		self.assertEqual(self.draw_answer(table_image.draw_day, "day 1"), [
			"Day 1", "", "Time", "Activity", "Place",
			"9:00 AM to", "11:00 AM", "Hike", "not set", "",
			"7:30 PM to", "9:00 PM", "Versus Games", "Hall", "", "Bring water",
		])

	def test_event_picture_shows_times_then_items_by_game(self):
		drawn = self.draw_answer(table_image.draw_event, "versus games")
		in_order = [
			"Versus Games", "Day", "Day 1", "Hall", "Bring water", "Item", "Whistle", "Not in the Items tab",
			"Captain's Ball", "Chair", "Campsite", "Not obtained", "Dodge Ball", "Plastic Cup", "Obtained", "No status",
		]
		self.assertEqual([text for text in drawn if text in in_order], in_order)

	def test_event_picture_of_one_game(self):
		drawn = self.draw_answer(table_image.draw_event, "captain")
		self.assertEqual(drawn[0], "Captain's Ball (Versus Games)")
		self.assertIn("Chair", drawn)
		self.assertNotIn("Plastic Cup", drawn)

	def test_event_picture_of_a_game_in_two_activities(self):
		columns, rows = CAMP_TABS["needs"]
		self.tabs["needs"] = (columns, [*rows, ["Rope", "Hike", "Dodge Ball", "3", ""]])
		drawn = self.draw_answer(table_image.draw_event, "dodge ball")
		in_order = ["Dodge Ball", "Versus Games", "Plastic Cup", "Hike", "Rope"]
		self.assertEqual([text for text in drawn if text in in_order], in_order)

	def test_event_picture_says_what_is_not_filled_in(self):
		self.assertIn("None listed", self.draw_answer(table_image.draw_event, "hike"))
		self.tabs["schedule"] = (["Day"], [])
		self.assertIn("This activity is not in the Schedule tab.", self.draw_answer(table_image.draw_event, "dodge"))

	def test_long_event_repeats_its_column_names_on_each_page(self):
		self.tabs["needs"] = (["Item", "Activity", "Game"], [[f"Item {i}", "Hike", "Tag"] for i in range(40)])
		drawn = self.draw_answer(table_image.draw_event, "hike")
		page_count = drawn.count("Hike")
		self.assertGreater(page_count, 1)
		self.assertEqual(drawn.count("Item"), page_count)
		self.assertEqual(drawn.count("Tag (continued)"), page_count - 1)
		self.assertEqual([text for text in drawn if text.startswith("Item ")], [f"Item {i}" for i in range(40)])

	def test_long_title_leaves_room_for_the_page_number(self):
		title = "A very long name " * 10
		self.tabs["needs"] = (["Item", "Activity"], [[f"Item {i}", title] for i in range(40)])
		drawn = self.draw_answer(table_image.draw_event, title)
		self.assertTrue(drawn[0].endswith("…"))
		self.assertLess(table_image._font(30, bold=True).getlength(drawn[0]) + table_image.MARGIN, 1080 - 130)

	def test_nothing_is_drawn_without_one_match(self):
		for draw, question in [
			(table_image.draw_day, ""), (table_image.draw_day, "9"),
			(table_image.draw_event, ""), (table_image.draw_event, "ball"), (table_image.draw_event, "swim"),
		]:
			with self.subTest(question=question):
				self.assertEqual(draw(CampData(self.tabs, is_current=True), question), [])

	def command(self, text):
		return lambda: self.send_update(message={"text": text, "chat": {"id": CHAT}})

	def test_day_and_event_are_photos_with_folded_text(self):
		# The tent takes 2 of the units that Telegram counts in.
		self.tabs["schedule"] = (["Day", "Activity"], [["1", "Hike \N{CAMPING}"]])
		for command, text in [
			("/day 1", "Events on Day 1:\n\ntime not set: Hike \N{CAMPING}\nPlace: not set"),
			("/event hike", "Hike \N{CAMPING}\nWhen: Day 1, time not set\nPlace: not set\nItems: none listed"),
		]:
			with self.subTest(command=command):
				[(method, fields, _)] = self.sent_by(self.command(command))
				self.assertEqual((method, fields["caption"]), ("sendPhoto", text))
				self.assertEqual(
					json.loads(fields["caption_entities"]),
					[{"type": "expandable_blockquote", "offset": 0, "length": len(text) + 1}],
				)
		self.telegram.assert_not_called()

	def test_text_too_long_for_a_caption_follows_the_photos(self):
		self.tabs["needs"] = (["Item", "Activity"], [[f"Item {i}", "Hike"] for i in range(60)])
		[(method, fields, _)] = self.sent_by(self.command("/event hike"))
		self.assertEqual(method, "sendMediaGroup")
		self.assertEqual(json.loads(fields["media"])[0]["caption"], "")
		payload = self.telegram.call_args.kwargs["payload"]
		self.assertIn("- Item 59: ?", payload["text"])
		self.assertEqual(payload["entities"][0]["type"], "expandable_blockquote")

	def test_day_and_event_fall_back_to_text(self):
		def assert_plain_text():
			for command, start in [("/day 1", "Events on Day 1:"), ("/event hike", "Hike\nWhen: Day 1")]:
				self.telegram.reset_mock()
				with self.subTest(command=command), self.assertLogs("telegram.webhook", "ERROR"):
					self.command(command)()
					payload = self.telegram.call_args.kwargs["payload"]
					self.assertTrue(payload["text"].startswith(start))
					self.assertNotIn("entities", payload)

		with patch.object(table_image, "_font", side_effect=OSError("no font")):
			assert_plain_text()
		for error in (httpx.ReadTimeout("slow"), HTTPException(status_code=502, detail="refused")):
			with patch.object(tele_main, "_upload_to_telegram", side_effect=error):
				assert_plain_text()

	def test_text_is_sent_when_an_image_cannot_be_drawn(self):
		with patch.object(table_image, "_font", side_effect=OSError("no font")), \
				self.assertLogs("telegram.webhook", "ERROR"):
			self.assertIn("Not obtained yet (2 of 4 items)", self.ask("/missing"))
			self.get_table("schedule")
		self.assertIn("Could not draw", self.telegram.call_args.kwargs["payload"]["text"])

	def test_a_table_of_blank_rows_has_no_rows(self):
		self.tabs["items"] = (ITEM_COLUMNS, [[""] * 7])
		self.get_table("items")
		self.assertIn("has no rows", self.telegram.call_args.kwargs["payload"]["text"])
