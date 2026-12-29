"""Tests for the table images: what they show, and how they are sent to Telegram."""
import io
import json
from unittest.mock import AsyncMock, patch

import httpx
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
		real_text = table_image.ImageDraw.ImageDraw.text

		def record_text(draw, position, text, *args, **kwargs):
			font = kwargs["font"]
			if kwargs.get("anchor") is None:
				self.assertLessEqual(position[0] + font.getlength(text), table_image.PAGE_WIDTH - table_image.MARGIN + 1)
			self.drawn.append(text)
			return real_text(draw, position, text, *args, **kwargs)

		with patch.object(table_image.ImageDraw.ImageDraw, "text", record_text):
			pages = table_image.draw_table(table_name, CampData({table_name: (columns, rows)}, is_current=True))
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
