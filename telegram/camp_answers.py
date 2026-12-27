"""Turns camp data into short text answers for the bot's /day and /event commands."""
import math
import re

from sheets.camp_data import CampData

TELEGRAM_TEXT_LIMIT = 4096
SHORTENED_NOTE = "\n(More results did not fit in this message.)"
# Matches times such as 9, 9:00, 7.30am, 19:30:00, 1930 and 7:30 PM.
TIME_PATTERN = re.compile(r"(\d{1,2})[:.]?(\d{2})?(?:[:.]\d{2})?\s*(am|pm|h|hrs?)?")


def answer_day(data: CampData, day: str) -> str:
	"""List the events on one day in time order, or the known days if none is given or found."""
	events = data.records("events")
	days_by_key: dict[str, str] = {}
	for event in events:
		if event.get("day"):
			days_by_key.setdefault(_day_key(event["day"]), event["day"])
	days = list(days_by_key.values())
	if not days:
		return "The events table has no days filled in yet."

	known_days = "Days with events: " + ", ".join(days)
	if not day:
		return f"Which day? For example: /day {days[0]}\n{known_days}"

	matches = [event for event in events if event.get("day") and _day_key(event["day"]) == _day_key(day)]
	if not matches:
		return f"No events found for '{day}'.\n{known_days}"

	matches.sort(key=lambda event: _parse_time(event.get("start_time", "")))
	places = _names_by_id(data, "locations")
	lines = [f"Events on {_day_label(matches[0]['day'])}:"]
	for event in matches:
		lines.append(f"\n{_time_range(event)}: {_name(event)}\nPlace: {_place(event, places)}")
	return "\n".join(lines)


def answer_event(data: CampData, name: str) -> str:
	"""Show the time, place and needed items of the events that match a name."""
	events = [event for event in data.records("events") if event.get("name")]
	if not events:
		return "The events table has no events yet."
	if not name:
		return f"Which event? For example: /event {events[0]['name']}"

	wanted = name.casefold()
	matches = [event for event in events if event["name"].casefold() == wanted]
	if not matches:
		matches = [event for event in events if wanted in event["name"].casefold()]
		names = list(dict.fromkeys(event["name"] for event in matches))
		if len(names) > 1:
			return f"Several events match '{name}':\n" + "\n".join(names)
	if not matches:
		return f"No event found for '{name}'. Use /day to browse events by day."

	places = _names_by_id(data, "locations")
	return "\n\n".join(_event_details(data, event, places) for event in matches)


def shorten(text: str, limit: int = TELEGRAM_TEXT_LIMIT) -> str:
	"""Cut text so that Telegram, which counts UTF-16 units (2 bytes each), accepts it."""
	encoded = text.encode("utf-16-le")
	if len(encoded) <= limit * 2:
		return text

	room = (limit - len(SHORTENED_NOTE)) * 2
	kept = encoded[:room].decode("utf-16-le", errors="ignore")
	# Prefer to end on a whole line, unless that would drop most of the answer.
	line_end = kept.rfind("\n")
	if line_end > len(kept) // 2:
		kept = kept[:line_end]
	return kept.rstrip() + SHORTENED_NOTE


def _event_details(data: CampData, event: dict[str, str], places: dict[str, str]) -> str:
	day = _day_label(event["day"]) if event.get("day") else "day not set"
	lines = [event["name"], f"When: {day}, {_time_range(event)}", f"Place: {_place(event, places)}"]

	items = {item["id"]: item for item in data.records("items") if item.get("id")}
	needed = [
		allocation
		for allocation in data.records("allocations")
		if event.get("id") and allocation.get("event_id") == event["id"]
	]
	if not needed:
		return "\n".join(lines + ["Items: none listed"])

	lines.append("Items:")
	for allocation in needed:
		item = items.get(allocation.get("item_id", ""), {})
		lines.append("- " + _item_line(allocation, item))
	return "\n".join(lines)


def _item_line(allocation: dict[str, str], item: dict[str, str]) -> str:
	name = item.get("name") or f"unknown item (id {allocation.get('item_id') or 'not set'})"
	needed = allocation.get("needed_amount", "")
	in_stock = item.get("current_amount", "")
	line = f"{name}: need {needed or '?'}, have {in_stock or '?'}"

	needed_number, stock_number = _parse_number(needed), _parse_number(in_stock)
	if needed_number is not None and stock_number is not None and needed_number > stock_number:
		line += f" (short by {needed_number - stock_number:,.10g})"
	return line


def _names_by_id(data: CampData, table_name: str) -> dict[str, str]:
	return {row["id"]: row.get("name", "") for row in data.records(table_name) if row.get("id")}


def _name(event: dict[str, str]) -> str:
	return event.get("name") or "(no name)"


def _place(event: dict[str, str], places: dict[str, str]) -> str:
	location_id = event.get("location_id", "")
	if not location_id:
		return "not set"
	return places.get(location_id) or f"unknown (id {location_id})"


def _time_range(event: dict[str, str]) -> str:
	start, end = event.get("start_time", ""), event.get("end_time", "")
	if start and end:
		return f"{start} to {end}"
	return start or (f"until {end}" if end else "time not set")


def _day_key(day: str) -> str:
	"""Let '1', 'day 1' and 'Day 1' all mean the same day."""
	return re.sub(r"^day\s*(?=\d)", "", day.strip().casefold())


def _day_label(day: str) -> str:
	return f"Day {day}" if day.isdigit() else day


def _parse_time(value: str) -> float:
	"""Return minutes after midnight, for sorting. Unreadable or missing times sort last."""
	match = TIME_PATTERN.fullmatch(value.lower().replace("a.m.", "am").replace("p.m.", "pm").strip())
	if not match:
		return math.inf

	hour, minute, suffix = int(match[1]), int(match[2] or 0), match[3]
	if hour > 24 or minute > 59:
		return math.inf
	if suffix == "pm" and hour < 12:
		hour += 12
	elif suffix == "am" and hour == 12:
		hour = 0
	return hour * 60 + minute


def _parse_number(value: str) -> float | None:
	if re.fullmatch(r"\d{1,3}(,\d{3})+(\.\d+)?", value):
		value = value.replace(",", "")
	try:
		number = float(value)
	except ValueError:
		return None
	return number if math.isfinite(number) else None
