# Camp Logger

A Telegram bot that lets camp helpers look up events, places and items. The camp logistics IC keeps the data in one Google Sheet, and the bot only reads it.

## Bot commands

| Command | What it shows |
|---|---|
| `/day 1` | The events on a day, in time order, with places |
| `/event Campfire` | An event's time, place and items, and any shortage |
| `/tables` | A whole table as an image |

Changes in the sheet reach the bot within about a minute.

## Google Sheet layout

Each table is a tab, with these column names in the first row. The bot ignores every other tab.

| Tab | Columns |
|---|---|
| `events` | id, name, day, start_time, end_time, location_id |
| `items` | id, name, current_amount, status, get_from, is_reusable, notes |
| `allocations` | id, item_id, event_id, needed_amount, notes |
| `locations` | id, name, space, sheltered, air_conditioned, power_plug, hazards, notes |
| `facilities` | id, location_id, type, gender, count, notes |
| `categories` | id, name |

An allocation says which item an event needs, using the ids from those two tabs. Anyone who can use the bot can see all columns in these tabs through `/tables`, so keep private details in another tab.

## Settings

Set these as environment variables, or in a `.env` file on your own computer. Never commit them.

| Variable | Purpose |
|---|---|
| `SHEET_ID` | The part of the sheet's link between `/d/` and `/edit` |
| `GOOGLE_PROJECT_ID`, `GOOGLE_PRIVATE_KEY_ID`, `GOOGLE_PRIVATE_KEY`, `GOOGLE_CLIENT_EMAIL`, `GOOGLE_CLIENT_ID` | The Google service account. Share the sheet with its email address as a Viewer. |
| `TELEGRAM_BOT_TOKEN` | The bot's token from BotFather |
| `TELEGRAM_WEBHOOK_SECRET` | Proves that updates come from Telegram, and protects the bot setup routes |
| `TELEGRAM_PUBLIC_BASE_URL` | Optional. The app's public address, if it is not the Vercel one |
| `TELEGRAM_AUTO_SET_WEBHOOK` | Optional. Set to `false` when running on your own computer, so the live bot stays connected to Vercel |
| `TELEGRAM_DEFAULT_CHAT_ID` | Optional. The chat that gets the message from the `/telegram/send-test` route |

## Run and test

```
pip install -r requirements.txt
python -m uvicorn telegram.tele_main:app --reload
python -m unittest discover -s tests -t . -v
```
