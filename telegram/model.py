from pydantic import BaseModel


class TelegramChat(BaseModel):
	id: int


class TelegramMessage(BaseModel):
	message_id: int | None = None
	text: str | None = None
	chat: TelegramChat
	# Set when Telegram upgrades a group to a supergroup, which gives it a new ID.
	migrate_to_chat_id: int | None = None


class TelegramCallbackQuery(BaseModel):
	id: str
	data: str | None = None
	message: TelegramMessage | None = None


class TelegramUpdate(BaseModel):
	update_id: int
	message: TelegramMessage | None = None
	callback_query: TelegramCallbackQuery | None = None
