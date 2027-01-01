import asyncio
import hmac
import json
import os
import logging
from typing import Any, Callable

import httpx
from dotenv import load_dotenv
from fastapi import Depends, FastAPI, Header, HTTPException, Query

from sheets.camp_data import CampData, SheetUnavailableError, load_camp_data
from .camp_answers import answer_day, answer_event, answer_item, answer_missing, shorten
from .model import TelegramCallbackQuery, TelegramMessage, TelegramUpdate
from .table_image import draw_day, draw_event, draw_full_table, draw_missing, draw_table

load_dotenv()
logger = logging.getLogger("telegram.webhook")
TELEGRAM_TIMEOUT_SECONDS = 15.0
# The most photos that Telegram accepts in one message.
ALBUM_SIZE = 10
# The longest text that Telegram accepts under a photo.
CAPTION_LIMIT = 1024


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
	is_folded: bool = False,
) -> dict[str, Any]:
	payload: dict[str, Any] = {
		"chat_id": chat_id,
		"text": text,
	}
	if is_folded:
		payload["entities"] = _folded(text)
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
		# Drawing a long table takes a moment, so do it in a thread too.
		reply = await asyncio.to_thread(_table_contents_reply, action[len("table:get:") :], data)
		await _send_bot_reply(message.chat.id, reply)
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
		"/day - Picture of the events on a day, for example /day 1\n"
		"/event - Picture of the time, place and items of an activity or game, for example /event Dodge Ball\n"
		"/item - Where an item comes from, its status and its uses, for example /item Rope\n"
		"/missing - Items not obtained yet, by where to get them\n\n"
		"Table Options:\n"
		"/tables - Browse tables"
	)


def _telegram_length(text: str) -> int:
	"""Count characters as Telegram does, in UTF-16 units of 2 bytes."""
	return len(text.encode("utf-16-le")) // 2


def _folded(text: str) -> list[dict[str, Any]]:
	"""Return the formatting that shows only the first lines of text until the reader taps it."""
	return [{"type": "expandable_blockquote", "offset": 0, "length": _telegram_length(text)}]


async def _send_telegram_images(chat_id: int, images: list[bytes], caption: str, is_folded: bool = False) -> None:
	"""Send images as photos, in albums of up to ALBUM_SIZE. The caption goes under the first album."""
	entities = _folded(caption) if is_folded else None
	for start in range(0, len(images), ALBUM_SIZE):
		album = images[start : start + ALBUM_SIZE]
		album_caption = caption if start == 0 else ""
		if len(album) == 1:
			fields = {"caption": album_caption}
			if entities and start == 0:
				fields["caption_entities"] = json.dumps(entities)
			await _upload_to_telegram("sendPhoto", chat_id, {"photo": ("table.png", album[0])}, fields)
			continue

		files = {f"page{number}": (f"page{number}.png", image) for number, image in enumerate(album, start=start + 1)}
		media: list[dict[str, Any]] = [{"type": "photo", "media": f"attach://{name}"} for name in files]
		media[0]["caption"] = album_caption
		if entities and start == 0:
			media[0]["caption_entities"] = entities
		await _upload_to_telegram("sendMediaGroup", chat_id, files, {"media": json.dumps(media)})


async def _upload_to_telegram(
	method: str,
	chat_id: int,
	files: dict[str, tuple[str, bytes]],
	fields: dict[str, str],
) -> None:
	"""Call a Telegram method that takes files."""
	url = _build_telegram_api_url(method)
	async with httpx.AsyncClient(timeout=TELEGRAM_TIMEOUT_SECONDS) as client:
		response = await client.post(url, data={"chat_id": str(chat_id), **fields}, files=files)

	if response.status_code >= 400 or not response.json().get("ok", False):
		raise HTTPException(status_code=502, detail=_hide_secret(f"Telegram {method} failed: {response.text}"))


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

	row_count = len(data.records(table_name))
	if not row_count:
		return _with_freshness_note(f"Table '{table_name}' exists but has no rows.", data.is_current)

	try:
		pages = draw_table(table_name, data)
		# A table on one page is already easy to read. A longer one also comes as a file with every column.
		columns, rows = data.tables[table_name]
		rows = [row for row in rows if any(cell.strip() for cell in row)]
		full_table, shown_count = draw_full_table(columns, rows) if len(pages) > 1 else (None, 0)
	except Exception:
		logger.exception("Could not draw table %s", table_name)
		return f"Could not draw the table '{table_name}'. /day, /event, /item and /missing still work."

	caption = _with_freshness_note(f"{table_name} ({row_count} rows)", data.is_current)
	is_complete = shown_count == len(rows)
	file_caption = f"{'Full table' if is_complete else f'First {shown_count} rows'}, for zooming in"
	return {"images": pages, "caption": caption, "file": full_table, "file_caption": file_caption}


def _missing_reply(data: CampData) -> Any:
	"""Answer /missing with images, or in text if nothing is missing or the images cannot be drawn."""
	text = shorten(_with_freshness_note(answer_missing(data, ""), data.is_current))
	try:
		pages = draw_missing(data)
	except Exception:
		logger.exception("Could not draw the missing items")
		return text
	return {"images": pages, "caption": _with_freshness_note("Items not obtained yet", data.is_current)} if pages else text


def _picture_reply(draw: Callable[[CampData, str], list[bytes]], data: CampData, question: str, text: str) -> Any:
	"""Answer with images and the same answer as text, or only in text if there is nothing to draw or drawing fails."""
	try:
		pages = draw(data, question)
	except Exception:
		logger.exception("Could not draw the answer")
		return text
	return {"images": pages, "text": text} if pages else text


def _with_freshness_note(text: str, is_current: bool) -> str:
	"""Warn the reader when the Google Sheet could not be loaded."""
	if is_current:
		return text
	return f"Could not load the Google Sheet, so this may be out of date.\n\n{text}"


def _camp_question_reply(text: str) -> Any:
	"""Answer a camp question, or return None if the text is another command."""
	command, *rest = text.split(maxsplit=1) or [""]
	# In group chats Telegram sends "/day@botname".
	answers = {"/day": answer_day, "/event": answer_event, "/item": answer_item}
	name = command.split("@")[0].lower()
	if name == "/missing":
		return _missing_reply(load_camp_data())

	answer = answers.get(name)
	if answer is None:
		return None

	data = load_camp_data()
	question = rest[0].strip() if rest else ""
	reply = shorten(_with_freshness_note(answer(data, question), data.is_current))
	draw = {"/day": draw_day, "/event": draw_event}.get(name)
	return _picture_reply(draw, data, question, reply) if draw else reply


async def _send_bot_reply(chat_id: int, reply: Any) -> None:
	"""Send a reply: text, text with buttons, images with their text, or images with an optional file."""
	if not isinstance(reply, dict):
		await _send_telegram_message(chat_id, str(reply))
	elif "images" in reply and "text" in reply:
		await _send_picture_answer(chat_id, reply["images"], reply["text"])
	elif "images" in reply:
		await _send_telegram_images(chat_id, reply["images"], reply["caption"])
		if reply.get("file"):
			# Telegram shrinks photos but not files, so this one stays sharp when zoomed in.
			files = {"document": ("full-table.png", reply["file"])}
			await _upload_to_telegram("sendDocument", chat_id, files, {"caption": reply["file_caption"]})
	else:
		await _send_telegram_message(chat_id, reply["text"], reply["reply_markup"])


async def _send_picture_answer(chat_id: int, images: list[bytes], text: str) -> None:
	"""
	Send images with the same answer as folded text, which people can copy and search for.

	If Telegram does not accept that, send only the text.
	"""
	try:
		if _telegram_length(text) <= CAPTION_LIMIT:
			await _send_telegram_images(chat_id, images, text, is_folded=True)
		else:
			await _send_telegram_images(chat_id, images, "")
			await _send_telegram_message(chat_id, text, is_folded=True)
	except (HTTPException, httpx.HTTPError):
		logger.exception("Could not send the images")
		await _send_telegram_message(chat_id, text)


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
