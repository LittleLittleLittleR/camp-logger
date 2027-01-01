"""Turns camp data into short text answers for the bot's camp questions."""
import math
import re
from dataclasses import dataclass

from sheets.camp_data import CampData

TELEGRAM_TEXT_LIMIT = 4096
OBTAINED_STATUSES = ("obtained", "returned")
SHORTENED_NOTE = "\n(More results did not fit in this message.)"
# Matches times such as 9, 9:00, 7.30am, 19:30:00, 1930 and 7:30 PM.
TIME_PATTERN = re.compile(r"(\d{1,2})[:.]?(\d{2})?(?:[:.]\d{2})?\s*(am|pm|h|hrs?)?")


@dataclass
class EventDetails:
	"""One activity, or one game in it, with its times and the items it needs."""
	title: str
	activity: str
	# Empty if the details are for the whole activity.
	game: str
	times: list[dict[str, str]]
	# Each need comes with its row in the Items tab, or None if it is not there. The key "" holds
	# the items for the whole activity.
	needs_by_game: dict[str, list[tuple[dict[str, str], dict[str, str] | None]]]


def answer_day(data: CampData, day: str) -> str:
	"""List the events on one day in time order, or the known days if none is given or found."""
	events = data.records("schedule")
	days_by_key: dict[str, str] = {}
	for event in events:
		if event.get("day"):
			days_by_key.setdefault(_day_key(event["day"]), event["day"])
	days = list(days_by_key.values())
	if not days:
		return "The Schedule tab has no days filled in yet."

	known_days = "Days with events: " + ", ".join(days)
	if not day:
		return f"Which day? For example: /day {days[0]}\n{known_days}"

	matches = find_day(data, day)
	if not matches:
		return f"No events found for '{day}'.\n{known_days}"

	lines = [f"Events on {_day_label(matches[0]['day'])}:"]
	for event in matches:
		lines.append(f"\n{_time_range(event)}: {event.get('activity') or '(no name)'}\nPlace: {_place(event)}")
		if event.get("notes"):
			lines.append(f"Notes: {event['notes']}")
	return "\n".join(lines)


def find_day(data: CampData, day: str) -> list[dict[str, str]]:
	"""Return one day's events in time order."""
	if not day:
		return []
	matches = [
		event for event in data.records("schedule") if event.get("day") and _day_key(event["day"]) == _day_key(day)
	]
	return sorted(matches, key=lambda event: _parse_time(event.get("start", "")))


def answer_event(data: CampData, name: str) -> str:
	"""Show the time, place and needed items of an activity, or of one game in it."""
	names = _event_names(data)
	if not names:
		return "The Schedule and Needs tabs have no activities yet."
	if not name:
		return f"Which event? For example: /event {names[0]}"

	matches = _find_names(names, name)
	if not matches:
		return f"No event found for '{name}'. Use /day to browse events by day."
	if len(matches) > 1:
		return f"Several events match '{name}':\n" + "\n".join(matches)

	return "\n\n".join(_event_text(event) for event in find_event(data, name))


def find_event(data: CampData, name: str) -> list[EventDetails]:
	"""
	Return the details of the activity or game with this name, or nothing unless exactly one name matches.

	A game that is part of several activities has one entry for each of them.
	"""
	matches = _find_names(_event_names(data), name)
	if len(matches) != 1:
		return []

	rows = _event_rows(data)
	wanted = _name_key(matches[0])
	if any(_name_key(row["activity"]) == wanted for row in rows):
		return [_event_details(data, matches[0], matches[0], "")]
	activities = {_name_key(row["activity"]): row["activity"] for row in rows if _name_key(row.get("game", "")) == wanted}
	return [
		_event_details(data, f"{matches[0]} ({activity})", activity, matches[0]) for activity in activities.values()
	]


def _event_rows(data: CampData) -> list[dict[str, str]]:
	return [row for row in data.records("schedule") + data.records("needs") if row.get("activity")]


def _event_names(data: CampData) -> list[str]:
	"""Return the names of all activities, then of all games."""
	rows = _event_rows(data)
	return [row["activity"] for row in rows] + [row["game"] for row in rows if row.get("game")]


def answer_item(data: CampData, name: str) -> str:
	"""Show how many of an item there are, where it comes from, its status and what uses it."""
	items = [item for item in data.records("items") if item.get("item")]
	if not items:
		return "The Items tab has no items yet."
	if not name:
		return f"Which item? For example: /item {items[0]['item']}"

	matches = _find_names([item["item"] for item in items], name)
	if not matches:
		return f"No item found for '{name}'."
	if len(matches) > 1:
		return f"Several items match '{name}':\n" + "\n".join(matches)

	item = next(item for item in items if item["item"] == matches[0])
	lines = [item["item"]]
	for label, column in [
		("Total", "total"), ("Get from", "get_from"), ("Status", "status"), ("Return to", "return_to"), ("Notes", "notes"),
	]:
		if item.get(column):
			lines.append(f"{label}: {item[column]}")

	uses = [need for need in data.records("needs") if _name_key(need.get("item", "")) == _name_key(item["item"])]
	if uses:
		lines.append("Used for:")
	for need in uses:
		where = need.get("game") or need.get("activity") or "not set"
		by = f", by {need['needed_by']}" if need.get("needed_by") else ""
		lines.append(f"- {where}: {need.get('quantity') or '?'}{by}")
	return "\n".join(lines)


def answer_missing(data: CampData, _: str) -> str:
	"""List the items that are not obtained yet, grouped by where to get them."""
	items = [item for item in data.records("items") if item.get("item")]
	if not items:
		return "The Items tab has no items yet."

	by_source = missing_by_source(data)
	if not by_source:
		return "Everything has been obtained."

	groups = []
	for source, missing in by_source.items():
		groups.append("\n".join([source] + [f"- {item['item']}: {item.get('total') or '?'}" for item in missing]))
	missing_count = sum(len(missing) for missing in by_source.values())
	return f"Not obtained yet ({missing_count} of {len(items)} items):\n\n" + "\n\n".join(groups)


def missing_by_source(data: CampData) -> dict[str, list[dict[str, str]]]:
	"""Return the items that are not obtained yet, grouped by where to get them, in alphabetical order."""
	by_source: dict[str, list[dict[str, str]]] = {}
	for item in data.records("items"):
		if item.get("item") and item.get("status", "").casefold() not in OBTAINED_STATUSES:
			by_source.setdefault(item.get("get_from") or "Source not set", []).append(item)
	return dict(sorted(by_source.items(), key=lambda group: group[0].casefold()))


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


def _event_details(data: CampData, title: str, activity: str, game: str) -> EventDetails:
	"""Collect the details of an activity. If game is given, include only that game's items."""
	items = {_name_key(item.get("item", "")): item for item in data.records("items")}
	# Items for the whole activity come first, so they don't look like part of a game.
	needs_by_game: dict[str, list] = {"": []}
	for need in data.records("needs"):
		if _name_key(need.get("activity", "")) != _name_key(activity):
			continue
		if game and _name_key(need.get("game", "")) != _name_key(game):
			continue
		item = items.get(_name_key(need.get("item", "")))
		needs_by_game.setdefault(need.get("game", ""), []).append((need, item))

	return EventDetails(
		title,
		activity,
		game,
		[row for row in data.records("schedule") if _name_key(row.get("activity", "")) == _name_key(activity)],
		{game_name: needs for game_name, needs in needs_by_game.items() if needs},
	)


def _event_text(event: EventDetails) -> str:
	lines = [event.title]
	for time in event.times:
		day = _day_label(time["day"]) if time.get("day") else "day not set"
		lines += [f"When: {day}, {_time_range(time)}", f"Place: {_place(time)}"]
		if time.get("notes"):
			lines.append(f"Notes: {time['notes']}")
	if not event.times:
		lines.append("When: not in the Schedule tab")

	if not event.needs_by_game:
		return "\n".join(lines + ["Items: none listed"])
	lines.append("Items:")
	for game_name, needs in event.needs_by_game.items():
		if game_name and not event.game:
			lines.append(f"\n{game_name}")
		lines += [_need_line(need, item) for need, item in needs]
	return "\n".join(lines)


def _need_line(need: dict[str, str], item: dict[str, str] | None) -> str:
	line = f"- {need.get('item') or '(no item)'}: {need.get('quantity') or '?'}"
	if item is None:
		return line + " | not in the Items tab"
	status = item.get("status") or "status not set"
	if status.casefold() not in OBTAINED_STATUSES and item.get("get_from"):
		status += f" | {item['get_from']}"
	return f"{line} | {status}"


def _find_names(names: list[str], wanted: str) -> list[str]:
	"""Return the name that equals wanted, or else every name that contains it, without repeats."""
	by_key: dict[str, str] = {}
	for name in names:
		by_key.setdefault(_name_key(name), name)
	key = _name_key(wanted)
	if key in by_key:
		return [by_key[key]]
	return [name for name_key, name in by_key.items() if key and key in name_key]


def _name_key(name: str) -> str:
	"""Let names match whatever their capitals, spacing or apostrophes, which phones often curl."""
	return " ".join(re.sub(r"['\u2018\u2019]", "", name.casefold()).split())


def _place(event: dict[str, str]) -> str:
	return event.get("place") or "not set"


def _time_range(event: dict[str, str]) -> str:
	start, end = event.get("start", ""), event.get("end", "")
	if start and end:
		return f"{start} to {end}"
	return start or (f"until {end}" if end else "time not set")


def _day_key(day: str) -> str:
	"""Let '1', 'day 1' and 'Day 1 (12/12)' all mean the same day."""
	without_date = re.sub(r"\s*\(.*\)$", "", day.strip().casefold())
	return re.sub(r"^day\s*(?=\d)", "", without_date)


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
