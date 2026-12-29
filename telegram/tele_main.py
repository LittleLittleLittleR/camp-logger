import asyncio
import hmac
import os
import logging
import struct
from typing import Any, Optional

import httpx
import io
try:
	from PIL import Image, ImageDraw, ImageFont
	PIL_AVAILABLE = True
except Exception:
	PIL_AVAILABLE = False
from dotenv import load_dotenv
from fastapi import Depends, FastAPI, Header, HTTPException, Query

from sheets.camp_data import CampData, SheetUnavailableError, load_camp_data
from .camp_answers import answer_day, answer_event, answer_item, answer_missing, shorten
from .model import TelegramCallbackQuery, TelegramMessage, TelegramUpdate

load_dotenv()
logger = logging.getLogger("telegram.webhook")
TELEGRAM_TIMEOUT_SECONDS = 15.0


BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
WEBHOOK_SECRET = os.getenv("TELEGRAM_WEBHOOK_SECRET", "")
# The one chat that the bot answers. While it is empty, the bot only tells each chat its ID.
GROUP_CHAT_ID = os.getenv("TELEGRAM_GROUP_CHAT_ID", "").strip(" \n\"'")
PUBLIC_BASE_URL = os.getenv("TELEGRAM_PUBLIC_BASE_URL", "")
VERCEL_PROJECT_PRODUCTION_URL = os.getenv("VERCEL_PROJECT_PRODUCTION_URL", "")
VERCEL_URL = os.getenv("VERCEL_URL", "")
AUTO_SET_WEBHOOK = os.getenv("TELEGRAM_AUTO_SET_WEBHOOK", "true").strip().lower() in {
	"1",
	"true",
	"yes",
	"on",
}


app = FastAPI(
	title="Camp Logger Telegram Backend",
	description="Webhook backend and utility API for Telegram bot integration.",
	version="0.1.0",
)


def _require_admin(x_admin_secret: str | None = Header(default=None)) -> None:
	"""Allow a request only if its X-Admin-Secret header matches TELEGRAM_WEBHOOK_SECRET."""
	if not WEBHOOK_SECRET:
		# Fail closed: a missing setting must not leave these routes open to everyone.
		raise HTTPException(status_code=503, detail="TELEGRAM_WEBHOOK_SECRET is not configured")

	if not hmac.compare_digest((x_admin_secret or "").encode(), WEBHOOK_SECRET.encode()):
		raise HTTPException(status_code=403, detail="Missing or invalid X-Admin-Secret header")


def _hide_secret(value: Any) -> Any:
	"""Return a copy of value with the webhook secret masked, for responses and logs."""
	if not WEBHOOK_SECRET:
		return value
	if isinstance(value, str):
		return value.replace(WEBHOOK_SECRET, "***")
	if isinstance(value, dict):
		return {key: _hide_secret(item) for key, item in value.items()}
	if isinstance(value, list):
		return [_hide_secret(item) for item in value]
	return value


@app.on_event("startup")
async def startup_webhook_sync() -> None:
	if not AUTO_SET_WEBHOOK:
		logger.info("Webhook auto-sync disabled by TELEGRAM_AUTO_SET_WEBHOOK")
		return

	await _sync_webhook_if_needed()


def _build_telegram_api_url(method: str) -> str:
	if not BOT_TOKEN:
		raise HTTPException(status_code=500, detail="TELEGRAM_BOT_TOKEN is not configured")

	return f"https://api.telegram.org/bot{BOT_TOKEN}/{method}"


async def _call_telegram_api(
	method: str,
	*,
	payload: dict[str, Any] | None = None,
	http_method: str = "post",
) -> dict[str, Any]:
	url = _build_telegram_api_url(method)

	async with httpx.AsyncClient(timeout=TELEGRAM_TIMEOUT_SECONDS) as client:
		if http_method == "get":
			response = await client.get(url)
		else:
			response = await client.post(url, json=payload)

	if response.status_code >= 400:
		raise HTTPException(status_code=502, detail=_hide_secret(f"Telegram {method} failed: {response.text}"))

	data = response.json()
	if not data.get("ok", False):
		raise HTTPException(status_code=502, detail=_hide_secret(f"Telegram {method} not ok: {data}"))

	return data


async def _send_telegram_message(
	chat_id: int,
	text: str,
	reply_markup: dict[str, Any] | None = None,
) -> dict[str, Any]:
	payload = {
		"chat_id": chat_id,
		"text": text,
	}
	if reply_markup is not None:
		payload["reply_markup"] = reply_markup
	return await _call_telegram_api("sendMessage", payload=payload)


async def _edit_telegram_message(
	chat_id: int,
	message_id: int,
	text: str,
	reply_markup: dict[str, Any] | None = None,
) -> dict[str, Any]:
	payload: dict[str, Any] = {
		"chat_id": chat_id,
		"message_id": message_id,
		"text": text,
	}
	if reply_markup is not None:
		payload["reply_markup"] = reply_markup
	try:
		return await _call_telegram_api("editMessageText", payload=payload)
	except HTTPException as exc:
		# Pressing a button twice asks for the text that is already shown, which Telegram reports as an error.
		if "message is not modified" in str(exc.detail):
			return {"ok": True}
		raise


async def _answer_callback_query(
	callback_query_id: str,
	text: str | None = None,
	show_alert: bool = False,
) -> dict[str, Any]:
	payload: dict[str, Any] = {
		"callback_query_id": callback_query_id,
		"show_alert": show_alert,
	}
	if text is not None:
		payload["text"] = text
	return await _call_telegram_api("answerCallbackQuery", payload=payload)


def _build_webhook_url(base_url: str) -> str:
	selected = base_url.strip()
	if not selected:
		raise HTTPException(status_code=400, detail="public_base_url is required")
	if not selected.startswith("https://"):
		raise HTTPException(status_code=400, detail="public_base_url must start with https://")

	base = selected.rstrip("/")
	if WEBHOOK_SECRET:
		return f"{base}/telegram/webhook/{WEBHOOK_SECRET}"
	return f"{base}/telegram/webhook"


def _discover_public_base_url() -> str | None:
	# Priority: explicit override, then stable Vercel production URL, then deployment URL.
	if PUBLIC_BASE_URL.strip():
		return PUBLIC_BASE_URL.strip()

	if VERCEL_PROJECT_PRODUCTION_URL.strip():
		return f"https://{VERCEL_PROJECT_PRODUCTION_URL.strip()}"

	if VERCEL_URL.strip():
		return f"https://{VERCEL_URL.strip()}"

	return None


def _resolve_public_base_url(public_base_url: str | None = None) -> str:
	if public_base_url and public_base_url.strip():
		return public_base_url.strip()

	discovered = _discover_public_base_url()
	if discovered:
		return discovered

	raise HTTPException(
		status_code=400,
		detail=(
			"public_base_url is required. Set TELEGRAM_PUBLIC_BASE_URL or pass public_base_url explicitly"
		),
	)


async def _fetch_webhook_info() -> dict[str, Any]:
	return await _call_telegram_api("getWebhookInfo", http_method="get")


async def _sync_webhook_if_needed() -> None:
	if not BOT_TOKEN:
		logger.warning("Webhook auto-sync skipped: TELEGRAM_BOT_TOKEN is not configured")
		return

	base_url = _discover_public_base_url()
	if not base_url:
		logger.warning(
			"Webhook auto-sync skipped: no public base URL. Set TELEGRAM_PUBLIC_BASE_URL for deterministic behavior"
		)
		return

	target_webhook_url = _build_webhook_url(base_url)

	try:
		info = await _fetch_webhook_info()
		current_webhook_url = info.get("result", {}).get("url", "")
	except Exception:
		logger.exception("Webhook auto-sync failed while fetching webhook info")
		return

	if current_webhook_url == target_webhook_url:
		logger.info("Webhook already up-to-date: %s", _hide_secret(target_webhook_url))
		return

	payload: dict[str, Any] = {"url": target_webhook_url}
	if WEBHOOK_SECRET:
		payload["secret_token"] = WEBHOOK_SECRET

	try:
		data = await _call_telegram_api("setWebhook", payload=payload)
		if data.get("ok", False):
			logger.info("Webhook auto-sync completed: %s", _hide_secret(target_webhook_url))
		else:
			logger.error("Webhook auto-sync not ok: %s", _hide_secret(data))
	except HTTPException as exc:
		logger.error("Webhook auto-sync setWebhook failed: %s", exc.detail)
	except Exception:
		logger.exception("Webhook auto-sync failed while setting webhook")


async def _process_telegram_update(
	update: TelegramUpdate,
	x_telegram_bot_api_secret_token: str | None,
	secret_in_path: str | None,
) -> dict[str, Any]:
	if WEBHOOK_SECRET and secret_in_path is not None and secret_in_path != WEBHOOK_SECRET:
		raise HTTPException(status_code=403, detail="Invalid webhook path secret")

	if WEBHOOK_SECRET and x_telegram_bot_api_secret_token != WEBHOOK_SECRET:
		raise HTTPException(status_code=403, detail="Invalid Telegram secret header")

	if not GROUP_CHAT_ID:
		return await _reply_with_chat_id(update.message)

	message = update.callback_query.message if update.callback_query else update.message
	if not message or str(message.chat.id) != GROUP_CHAT_ID:
		logger.info("Webhook update ignored: update_id=%s reason=not-the-allowed-group", update.update_id)
		return {"ok": True, "handled": False, "reason": "Chat is not allowed"}

	if message.migrate_to_chat_id:
		await _send_telegram_message(message.migrate_to_chat_id, _setup_text(message.migrate_to_chat_id))
		return {"ok": True, "handled": True}

	try:
		return await _answer_group(update, message)
	except Exception:
		# Report success anyway. After an error, Telegram sends the same update again and holds back
		# the user's next button presses until that one works, so one failure would freeze every button.
		logger.exception("Could not answer update_id=%s", update.update_id)
		return await _apologise(message.chat.id)


async def _answer_group(update: TelegramUpdate, message: TelegramMessage) -> dict[str, Any]:
	"""Answer a command or button press from the allowed group."""
	if update.callback_query:
		logger.info(
			"Webhook callback received: update_id=%s data=%s",
			update.update_id,
			update.callback_query.data,
		)
		return await _handle_callback_query(update.callback_query)

	if not (message.text or "").startswith("/"):
		logger.info("Webhook update ignored: update_id=%s reason=no-command", update.update_id)
		return {"ok": True, "handled": False, "reason": "No command"}

	logger.info(
		"Webhook update received: update_id=%s chat_id=%s text=%s",
		update.update_id,
		message.chat.id,
		message.text,
	)

	# Loading the sheet can take seconds, so do it in a thread that does not hold up other requests.
	reply = await asyncio.to_thread(_handle_text_command, message.text)

	await _send_bot_reply(message.chat.id, reply)
	return {"ok": True, "handled": True}


async def _apologise(chat_id: int) -> dict[str, Any]:
	"""Tell the group that an answer failed, if Telegram can be reached."""
	try:
		await _send_telegram_message(chat_id, "Sorry, something went wrong. Please try again in a minute.")
	except Exception:
		logger.exception("Could not send the error message")
	return {"ok": True, "handled": False, "reason": "Answer failed"}


async def _reply_with_chat_id(message: TelegramMessage | None) -> dict[str, Any]:
	"""Before a group is chosen, answer commands with only the chat's ID and no camp data."""
	if not message or not (message.text or "").startswith("/"):
		return {"ok": True, "handled": False, "reason": "No command"}

	await _send_telegram_message(message.chat.id, _setup_text(message.chat.id))
	return {"ok": True, "handled": True}


async def _handle_callback_query(callback_query: TelegramCallbackQuery) -> dict[str, Any]:
	action = callback_query.data or ""
	message = callback_query.message
	# Acknowledge the button first, because Telegram rejects late answers and loading the sheet can be slow.
	try:
		await _answer_callback_query(callback_query.id)
	except (HTTPException, httpx.HTTPError):
		# This only stops the button's loading sign. Telegram refuses it for an old press, which can still be answered.
		logger.warning("Could not acknowledge a button press", exc_info=True)
	if not message:
		return {"ok": True, "handled": True}

	try:
		data = await asyncio.to_thread(load_camp_data)
	except SheetUnavailableError as exc:
		await _send_telegram_message(message.chat.id, str(exc))
		return {"ok": True, "handled": True}

	if action == "tables:back":
		text, keyboard = _table_list(data)
		await _edit_telegram_message(message.chat.id, message.message_id, text, keyboard)
		return {"ok": True, "handled": True}

	if action.startswith("table:select:"):
		table_name = action[len("table:select:") :]
		if table_name not in data.tables:
			await _edit_telegram_message(message.chat.id, message.message_id, f"Table '{table_name}' does not exist.")
			return {"ok": True, "handled": True}

		await _edit_telegram_message(
			message.chat.id,
			message.message_id,
			f"Table selected: {table_name}\nChoose an action:",
			_table_action_keyboard(table_name),
		)
		return {"ok": True, "handled": True}

	if action.startswith("table:get:"):
		await _send_bot_reply(message.chat.id, _table_contents_reply(action[len("table:get:") :], data))
		return {"ok": True, "handled": True}

	return {"ok": True, "handled": False, "reason": "Unsupported callback data"}


def _setup_text(chat_id: int) -> str:
	return (
		f"This chat's ID is {chat_id}.\n"
		"To let the bot answer here, set TELEGRAM_GROUP_CHAT_ID to this ID and redeploy."
	)


def _help_text() -> str:
	return (
		"Camp Logger Bot\n\n"
		"Commands:\n"
		"/start - Welcome message\n"
		"/help - Show this help menu\n\n"
		"Camp Questions:\n"
		"/day - Events on a day, for example /day 1\n"
		"/event - Time, place and items of an activity or game, for example /event Dodge Ball\n"
		"/item - Where an item comes from, its status and its uses, for example /item Rope\n"
		"/missing - Items not obtained yet, by where to get them\n\n"
		"Table Options:\n"
		"/tables - Browse tables"
	)


def _render_table_image(columns: list[str], rows: list[tuple]) -> bytes:
	if not PIL_AVAILABLE:
		raise RuntimeError("Pillow library is not available. Install Pillow to enable image rendering.")

	# Render at natural size (no post-resize) so text stays crisp.
	try:
		font = ImageFont.truetype("DejaVuSansMono.ttf", size=22)
	except Exception:
		font = ImageFont.load_default()

	tmp_img = Image.new("RGB", (1, 1), "white")
	tmp_draw = ImageDraw.Draw(tmp_img)

	def _measure_text(text: str) -> tuple[int, int]:
		try:
			left, top, right, bottom = tmp_draw.textbbox((0, 0), text, font=font)
			return max(1, right - left), max(1, bottom - top)
		except Exception:
			left, top, right, bottom = font.getbbox(text)
			return max(1, right - left), max(1, bottom - top)

	padding_x = 14
	padding_y = 10
	_, base_text_height = _measure_text("Ag")
	line_height = base_text_height + 6

	# Split only on explicit newlines; do not auto-wrap or clip.
	prepared_rows: list[list[list[str]]] = []
	for row in rows:
		prepared_row: list[list[str]] = []
		for i, cell in enumerate(row):
			text = "" if cell is None else str(cell)
			lines = text.splitlines() if text else [""]
			prepared_row.append(lines)
		prepared_rows.append(prepared_row)

	# Compute column widths from all contents so the image fits naturally.
	col_widths: list[int] = []
	for i, col in enumerate(columns):
		header_w = _measure_text(str(col))[0]
		col_w = header_w
		for prepared_row in prepared_rows:
			for line in prepared_row[i]:
				line_w = _measure_text(line)[0]
				if line_w > col_w:
					col_w = line_w
		col_widths.append(col_w + padding_x * 2)

	# Row heights are dynamic because cells can wrap to multiple lines.
	header_height = line_height + padding_y * 2
	row_heights: list[int] = []
	for prepared_row in prepared_rows:
		max_lines_in_row = max(len(cell_lines) for cell_lines in prepared_row)
		row_heights.append(max_lines_in_row * line_height + padding_y * 2)

	table_width = sum(col_widths)
	table_height = header_height + sum(row_heights)

	img = Image.new("RGB", (max(table_width, 64), max(table_height, 64)), "white")
	draw = ImageDraw.Draw(img)

	# Header
	x = 0
	y = 0
	for i, col in enumerate(columns):
		draw.rectangle([x, y, x + col_widths[i], y + header_height], fill=(242, 244, 247))
		draw.text((x + padding_x, y + padding_y), str(col), fill=(20, 24, 32), font=font)
		x += col_widths[i]

	# Body with zebra striping
	y = header_height
	for row_index, prepared_row in enumerate(prepared_rows):
		row_h = row_heights[row_index]
		if row_index % 2 == 1:
			draw.rectangle([0, y, table_width, y + row_h], fill=(249, 250, 252))

		x = 0
		for i, cell_lines in enumerate(prepared_row):
			for line_index, line in enumerate(cell_lines):
				draw.text(
					(x + padding_x, y + padding_y + line_index * line_height),
					line,
					fill=(33, 37, 41),
					font=font,
				)
			x += col_widths[i]
		y += row_h

	# Grid lines
	grid = (210, 214, 220)
	x = 0
	for w in col_widths:
		draw.line([(x, 0), (x, table_height)], fill=grid, width=1)
		x += w
	draw.line([(x - 1, 0), (x - 1, table_height)], fill=grid, width=1)

	y = 0
	draw.line([(0, y), (table_width, y)], fill=grid, width=1)
	y += header_height
	draw.line([(0, y), (table_width, y)], fill=grid, width=1)
	for row_h in row_heights:
		y += row_h
		draw.line([(0, y), (table_width, y)], fill=grid, width=1)

	buf = io.BytesIO()
	img.save(buf, format="PNG", optimize=False)
	buf.seek(0)
	return buf.read()


def _fits_photo_limits(image_bytes: bytes) -> bool:
	"""Check Telegram's sendPhoto limits: width + height up to 10,000 and a side ratio up to 20."""
	# A PNG file stores its width and height in bytes 16 to 24.
	width, height = struct.unpack(">II", image_bytes[16:24])
	return width + height <= 10_000 and max(width, height) <= 20 * min(width, height)


async def _send_telegram_photo(chat_id: int, image_bytes: bytes, filename: str = "table.png", caption: str | None = None) -> dict[str, Any]:
	# Telegram refuses very large or very narrow photos, but accepts the same image as a file.
	kind = "photo" if _fits_photo_limits(image_bytes) else "document"
	method = f"send{kind.capitalize()}"
	url = _build_telegram_api_url(method)

	data = {"chat_id": str(chat_id)}
	if caption:
		data["caption"] = caption

	files = {kind: (filename, image_bytes, "image/png")}

	async with httpx.AsyncClient(timeout=TELEGRAM_TIMEOUT_SECONDS) as client:
		response = await client.post(url, data=data, files=files)

	if response.status_code >= 400:
		raise HTTPException(status_code=502, detail=f"Telegram {method} failed: {response.text}")

	data = response.json()
	if not data.get("ok", False):
		raise HTTPException(status_code=502, detail=f"Telegram {method} not ok: {data}")

	return data


def _table_list(data: CampData) -> tuple[str, dict[str, Any] | None]:
	"""Return the message text and buttons for choosing a table."""
	if not data.tables:
		return "The Google Sheet has no camp tables yet.", None
	return _with_freshness_note("Choose a table:", data.is_current), _table_list_keyboard(list(data.tables))


def _table_list_keyboard(table_names: list[str]) -> dict[str, Any]:
	return {
		"inline_keyboard": [
			[{"text": table_name, "callback_data": f"table:select:{table_name}"}]
			for table_name in table_names
		],
	}


def _table_action_keyboard(table_name: str) -> dict[str, Any]:
	return {
		"inline_keyboard": [
			[{"text": "Get table", "callback_data": f"table:get:{table_name}"}],
			[{"text": "Back to tables", "callback_data": "tables:back"}],
		],
	}


def _table_contents_reply(table_name: str, data: CampData) -> Any:
	if table_name not in data.tables:
		return f"Table '{table_name}' does not exist."

	columns, rows = data.tables[table_name]
	if not rows:
		return _with_freshness_note(f"Table '{table_name}' exists but has no rows.", data.is_current)

	# Render image and instruct caller to send a photo to Telegram.
	# Cap rows for image rendering to avoid extremely large images.
	max_rows_for_image = 500
	rows_for_image = rows[:max_rows_for_image]
	try:
		img_bytes = _render_table_image(columns, rows_for_image)
	except Exception as exc:
		# Fall back to text reply if image rendering is not available.
		logger.exception("Image rendering failed for table %s: %s", table_name, exc)
		return f"{table_name} ({len(rows)} rows) — unable to render image: {exc}"

	caption = _with_freshness_note(f"{table_name} ({len(rows)} rows)", data.is_current)
	return {"photo": img_bytes, "caption": caption}


def _with_freshness_note(text: str, is_current: bool) -> str:
	"""Warn the reader when the Google Sheet could not be loaded."""
	if is_current:
		return text
	return f"Could not load the Google Sheet, so this may be out of date.\n\n{text}"


def _camp_question_reply(text: str) -> str | None:
	"""Answer a camp question, or return None if the text is another command."""
	command, *rest = text.split(maxsplit=1) or [""]
	# In group chats Telegram sends "/day@botname".
	answers = {"/day": answer_day, "/event": answer_event, "/item": answer_item, "/missing": answer_missing}
	answer = answers.get(command.split("@")[0].lower())
	if answer is None:
		return None

	data = load_camp_data()
	return shorten(_with_freshness_note(answer(data, rest[0].strip() if rest else ""), data.is_current))


async def _send_bot_reply(chat_id: int, reply: Any) -> dict[str, Any]:
	if isinstance(reply, dict):
		if reply.get("photo"):
			return await _send_telegram_photo(
				chat_id=chat_id,
				image_bytes=reply["photo"],
				caption=reply.get("caption"),
			)

		text = str(reply.get("text", ""))
		reply_markup = reply.get("reply_markup")
		return await _send_telegram_message(chat_id=chat_id, text=text, reply_markup=reply_markup)

	return await _send_telegram_message(chat_id=chat_id, text=str(reply))


def _handle_text_command(text: str) -> Any:
	lowered = text.strip().lower()

	if lowered.startswith("/start"):
		return "Bot backend is online. Use /help to view commands."

	if lowered.startswith("/help"):
		return _help_text()

	try:
		if lowered.startswith("/tables"):
			table_list, keyboard = _table_list(load_camp_data())
			return {"text": table_list, "reply_markup": keyboard}

		camp_answer = _camp_question_reply(text)
	except SheetUnavailableError as exc:
		return str(exc)

	return camp_answer or "Unknown command. Use /help."


@app.get("/")
def root() -> dict[str, str]:
	return {"message": "Telegram backend is running"}


@app.get("/health")
def health() -> dict[str, str]:
	return {"status": "ok"}


@app.post("/telegram/webhook/{secret}")
async def telegram_webhook(
	secret: str,
	update: TelegramUpdate,
	x_telegram_bot_api_secret_token: str | None = Header(default=None),
) -> dict[str, Any]:
	return await _process_telegram_update(update, x_telegram_bot_api_secret_token, secret)


@app.post("/telegram/webhook")
async def telegram_webhook_no_secret(
	update: TelegramUpdate,
	x_telegram_bot_api_secret_token: str | None = Header(default=None),
) -> dict[str, Any]:
	return await _process_telegram_update(update, x_telegram_bot_api_secret_token, None)


@app.post("/telegram/send-test", dependencies=[Depends(_require_admin)])
async def send_test_message(chat_id: int | None = None) -> dict[str, Any]:
	target_chat_id = chat_id
	if target_chat_id is None:
		if not GROUP_CHAT_ID:
			raise HTTPException(
				status_code=400,
				detail="chat_id is required when TELEGRAM_GROUP_CHAT_ID is not configured",
			)
		try:
			target_chat_id = int(GROUP_CHAT_ID)
		except ValueError as exc:
			raise HTTPException(status_code=500, detail="TELEGRAM_GROUP_CHAT_ID must be an integer") from exc

	result = await _send_telegram_message(target_chat_id, "Test message from FastAPI backend.")
	return {"ok": True, "telegram": result}


@app.post("/telegram/set-webhook", dependencies=[Depends(_require_admin)])
async def set_webhook(public_base_url: str | None = None) -> dict[str, Any]:
	base_url = _resolve_public_base_url(public_base_url)
	webhook_url = _build_webhook_url(base_url)
	payload = {
		"url": webhook_url,
	}
	if WEBHOOK_SECRET:
		payload["secret_token"] = WEBHOOK_SECRET
	data = await _call_telegram_api("setWebhook", payload=payload)
	return _hide_secret({
		"ok": data.get("ok", False),
		"webhook_url": webhook_url,
		"telegram": data,
	})


@app.get("/telegram/webhook-info", dependencies=[Depends(_require_admin)])
async def get_webhook_info(public_base_url: str | None = Query(default=None)) -> dict[str, Any]:
	data = await _fetch_webhook_info()
	result = data.get("result", {})
	try:
		expected_url = _build_webhook_url(_resolve_public_base_url(public_base_url))
	except HTTPException:
		expected_url = None
	return _hide_secret({
		"ok": True,
		"expected_webhook_url": expected_url,
		"current_webhook_url": result.get("url"),
		"pending_update_count": result.get("pending_update_count"),
		"last_error_date": result.get("last_error_date"),
		"last_error_message": result.get("last_error_message"),
		"has_custom_certificate": result.get("has_custom_certificate"),
		"max_connections": result.get("max_connections"),
		"allowed_updates": result.get("allowed_updates"),
		"telegram": data,
	})


@app.post("/telegram/delete-webhook", dependencies=[Depends(_require_admin)])
async def delete_webhook(drop_pending_updates: bool = False) -> dict[str, Any]:
	payload = {"drop_pending_updates": drop_pending_updates}
	data = await _call_telegram_api("deleteWebhook", payload=payload)

	return {
		"ok": True,
		"telegram": data,
	}


if __name__ == "__main__":
	import uvicorn

	uvicorn.run("telegram.tele_main:app", host="0.0.0.0", port=8000, reload=True)
