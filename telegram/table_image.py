"""Draws the camp tables as images that can be read on a phone without zooming."""
import io
from bisect import bisect_right
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Callable

from PIL import Image, ImageDraw, ImageFont

from sheets.camp_data import CampData
from .camp_answers import _day_key, _day_label, _parse_time, _place, _time_range, missing_by_source

FONT_FOLDER = Path(__file__).parent / "fonts"

# A page has about the size that Telegram shows without shrinking it, so its text stays sharp.
PAGE_WIDTH = 1080
PAGE_HEIGHT = 1280
MARGIN = 36
TITLE_HEIGHT = 96
COLUMN_NAMES_HEIGHT = 56
HEADING_HEIGHT = 58
BOTTOM_SPACE = 10
ROW_PADDING = 9
STATUS_HEIGHT = 44
# Where the text beside the status starts. The widest status, "Not obtained", ends before it.
BESIDE_STATUS_X = MARGIN + 270

TEXT_SIZE = 34
NOTE_SIZE = 28

# Limits that keep a huge sheet from using too much memory or flooding the group.
MAX_PAGES = 20
MAX_FULL_ROWS = 200
# One pixel takes 3 bytes of memory, so this is 120 MB.
MAX_FULL_PIXELS = 40_000_000
MAX_CELL_CHARACTERS = 1000
MAX_CELL_LINES = 25
# More characters than any line can hold, so that a very long word is measured in small parts.
LONGEST_LINE = 200
MAX_FULL_COLUMN_WIDTH = 600
FULL_CELL_PADDING = 20

INK = "#1B2430"
GREY = "#56616E"
LINE = "#D5DADF"
GREEN = "#356854"
PALE_GREEN = "#E6EEEA"
STRIPE = "#F6F8F9"
# Background and text colour of each status. Any other status is shown in the last pair.
STATUS_COLOURS = {
	"obtained": ("#D4EDBC", "#11734B"),
	"not obtained": ("#FFE0B0", "#7A4100"),
}
OTHER_STATUS_COLOURS = ("#E3E6EA", "#3F4852")


@dataclass
class Row:
	"""One row of a page: cells side by side, then the status, then the smaller text."""
	cells: list[str]
	status: str = ""
	return_to: str = ""
	notes: str = ""


@dataclass
class Column:
	name: str
	x: int
	width: int
	bold: bool = False


# Rows under one heading, such as the events of one day.
Section = tuple[str, list[Row]]

SCHEDULE_COLUMNS = [Column("Time", 36, 236), Column("Activity", 290, 320, bold=True), Column("Place", 630, 414)]
ITEM_COLUMNS = [Column("Item", 36, 380, bold=True), Column("Total", 430, 304), Column("Get from", 760, 284)]
NEED_COLUMNS = [Column("Item", 36, 380, bold=True), Column("Quantity", 430, 304), Column("Needed by", 760, 284)]
MISSING_COLUMNS = [Column("Item", 36, 640, bold=True), Column("Total", 700, 344)]


def draw_table(table_name: str, data: CampData) -> list[bytes]:
	"""Return a camp table as PNG pages, or an empty list if it has no rows."""
	make_sections, columns = TABLES[table_name]
	return _draw_pages(table_name.capitalize(), make_sections(data.records(table_name)), columns)


def draw_missing(data: CampData) -> list[bytes]:
	"""Return the items that are not obtained yet as PNG pages, or an empty list if there are none."""
	by_source = missing_by_source(data)
	sections = [
		(source, [Row([item["item"], item.get("total") or "?"], notes=item.get("notes", "")) for item in items])
		for source, items in by_source.items()
	]
	item_count = sum(1 for item in data.records("items") if item.get("item"))
	missing_count = sum(len(items) for items in by_source.values())
	return _draw_pages(f"Not obtained yet: {missing_count} of {item_count}", sections, MISSING_COLUMNS)


def draw_full_table(columns: list[str], rows: list[list[str]]) -> tuple[bytes, int]:
	"""
	Return one large PNG with every column, for zooming in, and the number of rows that it shows.

	Rows that would make the image too large are left out.
	"""
	font, bold = _font(TEXT_SIZE), _font(TEXT_SIZE, bold=True)
	columns = [_one_line(column) for column in columns]
	fonts = [bold] + [font] * (len(columns) - 1)
	# Rows can be shorter than the header if the last cells are empty.
	rows = [(row + [""] * len(columns))[: len(columns)] for row in rows[:MAX_FULL_ROWS]]

	widths = []
	for index, column in enumerate(columns):
		cell_lines = [line for row in rows for line in _shorten_cell(row[index]).splitlines()]
		widest = max([bold.getlength(column)] + [fonts[index].getlength(line) for line in cell_lines])
		widths.append(int(min(widest, MAX_FULL_COLUMN_WIDTH)) + 1 + 2 * FULL_CELL_PADDING)

	def wrap_row(values: list[str], row_fonts: list) -> list[list[str]]:
		return [
			_wrap(value, row_fonts[index], widths[index] - 2 * FULL_CELL_PADDING) for index, value in enumerate(values)
		]

	wrapped = []
	heights = []
	for index, row in enumerate([columns] + rows):
		lines_by_cell = wrap_row(row, fonts if index else [bold] * len(columns))
		height = max(len(lines) for lines in lines_by_cell) * _line_height(font) + 2 * FULL_CELL_PADDING
		if (sum(heights) + height) * sum(widths) > MAX_FULL_PIXELS:
			break
		wrapped.append(lines_by_cell)
		heights.append(height)
	image = Image.new("RGB", (sum(widths), sum(heights)), "white")
	draw = ImageDraw.Draw(image)

	y = 0
	for row_index, (row, height) in enumerate(zip(wrapped, heights)):
		is_header = row_index == 0
		if is_header:
			draw.rectangle((0, 0, image.width, height), fill=GREEN)
		elif row_index % 2 == 0:
			draw.rectangle((0, y, image.width, y + height), fill=STRIPE)
		x = 0
		for index, lines in enumerate(row):
			cell_font = bold if is_header else fonts[index]
			if not is_header and lines[0] and columns[index].strip().casefold() == "status":
				background, _ = _status_colours(" ".join(lines))
				right = x + FULL_CELL_PADDING + max(font.getlength(line) for line in lines) + 8
				draw.rounded_rectangle((x + 12, y + 14, right, y + 26 + len(lines) * _line_height(font)), 14, fill=background)
			_draw_lines(draw, x + FULL_CELL_PADDING, y + FULL_CELL_PADDING, lines, cell_font, "white" if is_header else INK)
			x += widths[index]
		y += height
		draw.line((0, y - 1, image.width, y - 1), fill=LINE, width=2)
	return _to_png(image), len(wrapped) - 1


def _schedule_sections(events: list[dict[str, str]]) -> list[Section]:
	days: dict[str, list[dict[str, str]]] = {}
	for event in events:
		days.setdefault(_day_key(event.get("day", "")), []).append(event)

	sections = []
	# Numbered days go in order. Other days, such as dates, follow in the sheet's order.
	for day in sorted(days, key=lambda day: int(day) if day.isdecimal() else float("inf")):
		rows = [
			Row([_time_range(event), event.get("activity") or "(no name)", _place(event)],
				notes=_notes(event, "day", "start", "end", "activity", "place"))
			for event in sorted(days[day], key=lambda event: _parse_time(event.get("start", "")))
		]
		sections.append((_day_label(days[day][0].get("day", "")) or "Day not set", rows))
	return sections


def _item_sections(items: list[dict[str, str]]) -> list[Section]:
	sections: dict[str, list[Row]] = {}
	for item in items:
		return_to = f"Return to: {_one_line(item['return_to'])}" if item.get("return_to") else ""
		row = Row(
			[item.get("item") or "(no name)", item.get("total", ""), item.get("get_from", "")],
			item.get("status", ""),
			return_to,
			_notes(item, "item", "category", "total", "get_from", "status", "return_to"),
		)
		sections.setdefault(item.get("category", ""), []).append(row)
	return list(sections.items())


def _need_sections(needs: list[dict[str, str]]) -> list[Section]:
	sections: dict[str, list[Row]] = {}
	for need in needs:
		heading = ": ".join(filter(None, [need.get("activity"), need.get("game")]))
		row = Row(
			[need.get("item") or "(no name)", need.get("quantity", ""), need.get("needed_by", "")],
			notes=_notes(need, "item", "activity", "game", "quantity", "needed_by"),
		)
		sections.setdefault(heading or "Activity not set", []).append(row)
	return list(sections.items())


# How to arrange each table of the sheet (CAMP_TABS) on a page.
TABLES: dict[str, tuple[Callable[[list[dict[str, str]]], list[Section]], list[Column]]] = {
	"schedule": (_schedule_sections, SCHEDULE_COLUMNS),
	"items": (_item_sections, ITEM_COLUMNS),
	"needs": (_need_sections, NEED_COLUMNS),
}


def _notes(record: dict[str, str], *shown_elsewhere: str) -> str:
	"""Join the notes with any columns that the user added, so that no column is lost."""
	parts = [record.get("notes", "")]
	for name, value in record.items():
		if value and name != "notes" and name not in shown_elsewhere:
			parts.append(f"{name.replace('_', ' ').capitalize()}: {value}")
	return "\n".join(filter(None, parts))


class _Block:
	"""A row with its text already wrapped, so that its height is known before it is drawn."""

	def __init__(self, row: Row, columns: list[Column]):
		self.columns = columns
		self.cells = [
			_wrap(text, _font(TEXT_SIZE, column.bold), column.width) for text, column in zip(row.cells, columns)
		]
		self.cells_height = max(len(lines) for lines in self.cells) * _line_height(_font(TEXT_SIZE))
		self.status = row.status
		self.return_to, self.note_beside, self.notes_below = self._place_small_text(row)
		self.status_height = 0
		if row.status or self.return_to:
			self.status_height = max(STATUS_HEIGHT, len(self.return_to) * _line_height(_font(NOTE_SIZE)))
		self.height = (
			2 * ROW_PADDING + self.cells_height + self.status_height
			+ len(self.notes_below) * _line_height(_font(NOTE_SIZE))
		)

	@staticmethod
	def _place_small_text(row: Row) -> tuple[list[str], str, list[str]]:
		"""Return the Return To lines and a note for beside the status, and the notes for below it."""
		font = _font(NOTE_SIZE)
		beside_width = PAGE_WIDTH - MARGIN - BESIDE_STATUS_X
		return_to = _wrap(row.return_to, font, beside_width) if row.return_to else []
		if not row.notes:
			return return_to, "", []

		# A short note goes on the same line, which saves space.
		note = f". {row.notes}" if row.return_to else row.notes
		fits = "\n" not in note and font.getlength(row.return_to + note) <= beside_width
		if fits and (row.status or row.return_to):
			return return_to, note, []
		return return_to, "", _wrap(row.notes, font, PAGE_WIDTH - 2 * MARGIN)

	def draw(self, draw: ImageDraw.ImageDraw, y: int) -> None:
		font = _font(NOTE_SIZE)
		for lines, column in zip(self.cells, self.columns):
			_draw_lines(draw, column.x, y + ROW_PADDING, lines, _font(TEXT_SIZE, column.bold), INK)

		small_y = y + ROW_PADDING + self.cells_height
		if self.status:
			_draw_status(draw, small_y, self.status)
		_draw_lines(draw, BESIDE_STATUS_X, small_y + 6, self.return_to, font, INK)
		note_x = BESIDE_STATUS_X + (font.getlength(self.return_to[0]) if self.return_to else 0)
		draw.text((note_x, small_y + 6), self.note_beside, font=font, fill=GREY)
		_draw_lines(draw, MARGIN, small_y + self.status_height, self.notes_below, font, GREY)

		line_y = y + self.height - 1
		draw.line((MARGIN, line_y, PAGE_WIDTH - MARGIN, line_y), fill=LINE, width=2)


def _draw_pages(title: str, sections: list[Section], columns: list[Column]) -> list[bytes]:
	pages, is_complete = _split_into_pages(sections, columns)
	# "20 of 20+" tells the reader that there is more in the sheet.
	total = f"{len(pages)}" if is_complete else f"{len(pages)}+"
	return [
		_draw_page(title, f"{number} of {total}" if len(pages) > 1 else "", page, columns)
		for number, page in enumerate(pages, start=1)
	]


def _split_into_pages(sections: list[Section], columns: list[Column]) -> tuple[list[list[str | _Block]], bool]:
	"""
	Fill up to MAX_PAGES pages, and say whether every row fitted.

	A row is never split, and a heading is repeated when its rows continue on the next page.
	"""
	pages: list[list[str | _Block]] = []
	space_left = 0
	for heading, rows in sections:
		for index, row in enumerate(rows):
			block = _Block(row, columns)
			needs_heading = bool(heading) and index == 0
			if not pages or block.height + needs_heading * HEADING_HEIGHT > space_left:
				if len(pages) == MAX_PAGES:
					return pages, False
				pages.append([])
				space_left = PAGE_HEIGHT - TITLE_HEIGHT - COLUMN_NAMES_HEIGHT - BOTTOM_SPACE
				needs_heading = bool(heading)
			if needs_heading:
				pages[-1].append(f"{heading} (continued)" if index else heading)
				space_left -= HEADING_HEIGHT
			pages[-1].append(block)
			space_left -= block.height
	return pages, True


def _draw_page(title: str, page_number: str, content: list[str | _Block], columns: list[Column]) -> bytes:
	top = TITLE_HEIGHT + COLUMN_NAMES_HEIGHT
	content_height = sum(HEADING_HEIGHT if isinstance(part, str) else part.height for part in content)
	image = Image.new("RGB", (PAGE_WIDTH, top + content_height + BOTTOM_SPACE), "white")
	draw = ImageDraw.Draw(image)

	draw.rectangle((0, 0, PAGE_WIDTH, TITLE_HEIGHT), fill=GREEN)
	draw.text((MARGIN, TITLE_HEIGHT / 2), title, font=_font(44, bold=True), fill="white", anchor="lm")
	draw.text((PAGE_WIDTH - MARGIN, TITLE_HEIGHT / 2), page_number, font=_font(34), fill="white", anchor="rm")
	draw.rectangle((0, TITLE_HEIGHT, PAGE_WIDTH, top), fill=PALE_GREEN)
	for column in columns:
		draw.text((column.x, top - 28), column.name, font=_font(30, bold=True), fill=GREEN, anchor="lm")

	y = top
	for part in content:
		if isinstance(part, str):
			font = _font(38, bold=True)
			draw.text((MARGIN, y + 34), _cut_to_width(part, font), font=font, fill=GREEN, anchor="lm")
			y += HEADING_HEIGHT
		else:
			part.draw(draw, y)
			y += part.height
	return _to_png(image)


def _draw_status(draw: ImageDraw.ImageDraw, y: int, status: str) -> None:
	"""Draw the status as a coloured label. The word stays, so that colour is not the only sign."""
	font = _font(27, bold=True)
	background, text_colour = _status_colours(status)
	status = _cut_to_width(status, font, BESIDE_STATUS_X - MARGIN - 38)
	draw.rounded_rectangle((MARGIN, y + 3, MARGIN + font.getlength(status) + 32, y + 41), 19, fill=background)
	draw.text((MARGIN + 16, y + 22), status, font=font, fill=text_colour, anchor="lm")


def _status_colours(status: str) -> tuple[str, str]:
	"""Return the background and text colour of a status."""
	return STATUS_COLOURS.get(status.strip().casefold(), OTHER_STATUS_COLOURS)


def _draw_lines(draw: ImageDraw.ImageDraw, x: float, y: float, lines: list[str], font, colour: str) -> None:
	for index, line in enumerate(lines):
		draw.text((x, y + index * _line_height(font)), line, font=font, fill=colour)


def _wrap(text: str, font, width: float) -> list[str]:
	"""Split text into lines that fit the width, breaking inside a word only if the word is too long."""
	lines = []
	for paragraph in _shorten_cell(text).splitlines() or [""]:
		line = ""
		for word in paragraph.split():
			if line and font.getlength(f"{line} {word}") > width:
				lines.append(line)
				line = ""
			while len(word) > LONGEST_LINE or font.getlength(word) > width:
				if len(lines) > MAX_CELL_LINES:
					break
				end = _fitting_length(word, font, width)
				lines.append(word[:end])
				word = word[end:]
			line = f"{line} {word}" if line else word
		lines.append(line)
	if len(lines) > MAX_CELL_LINES:
		lines[MAX_CELL_LINES - 1 :] = ["…"]
	return lines


def _one_line(text: str) -> str:
	"""Replace line breaks with spaces, where the layout has room for only one line."""
	return " ".join(text.split())


def _shorten_cell(text: str) -> str:
	return text if len(text) <= MAX_CELL_CHARACTERS else text[:MAX_CELL_CHARACTERS] + "…"


def _cut_to_width(text: str, font, width: float = PAGE_WIDTH - 2 * MARGIN) -> str:
	text = _shorten_cell(_one_line(text))
	if font.getlength(text) <= width:
		return text
	return text[: _fitting_length(text, font, width - font.getlength("…"))] + "…"


def _fitting_length(text: str, font, width: float) -> int:
	"""Return how many of the text's first characters fit the width: at least 1, at most LONGEST_LINE."""
	lengths = range(1, min(len(text), LONGEST_LINE) + 1)
	return max(1, bisect_right(lengths, width, key=lambda length: font.getlength(text[:length])))


def _line_height(font) -> int:
	return round(font.size * 1.26)


@lru_cache
def _font(size: int, bold: bool = False):
	"""Load the font that comes with the app, because a server may have no fonts installed."""
	path = FONT_FOLDER / ("DejaVuSans-Bold.ttf" if bold else "DejaVuSans.ttf")
	# The basic layout is much faster, and works the same on every server.
	return ImageFont.truetype(str(path), size, layout_engine=ImageFont.Layout.BASIC)


def _to_png(image: Image.Image) -> bytes:
	buffer = io.BytesIO()
	image.save(buffer, format="PNG")
	return buffer.getvalue()
