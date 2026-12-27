# Camp Logger

A Telegram bot that lets camp helpers look up the schedule and the items each game needs. The camp logistics IC keeps the data in one Google Sheet, and the bot only reads it.

## Bot commands

| Command | What it shows |
|---|---|
| `/day 1` | The events on a day, in time order, with places |
| `/event Dodge Ball` | When and where an activity or game is, and the items it needs |
| `/item Rope` | How many, where to get it, its status, who it goes back to, and what uses it |
| `/missing` | Items not obtained yet, grouped by where to get them |
| `/tables` | A whole table as an image |

Changes in the sheet reach the bot within about a minute.

## Google Sheet layout

Each table is a tab, with these column names in the first row. The bot ignores every other tab.

| Tab | One row for each | Columns |
|---|---|---|
| `Schedule` | activity | Day, Start, End, Activity, Place, Notes |
| `Items` | item | Item, Category, Total, Get From, Status, Return To, Notes |
| `Needs` | item that a game or activity uses | Item, Activity, Game, Quantity, Needed By, Notes |

The tabs are linked by the names of items and activities, so spell them the same way in each tab. The status is Not obtained, Obtained or Returned. Everyone in the bot's group can see all columns in these tabs through `/tables`, so keep private details in another tab.

## Settings

Set these as environment variables, or in a `.env` file on your own computer. Never commit them.

| Variable | Purpose |
|---|---|
| `SHEET_ID` | The part of the sheet's link between `/d/` and `/edit` |
| `GOOGLE_PROJECT_ID`, `GOOGLE_PRIVATE_KEY_ID`, `GOOGLE_PRIVATE_KEY`, `GOOGLE_CLIENT_EMAIL`, `GOOGLE_CLIENT_ID` | The Google service account. Share the sheet with its email address as a Viewer. |
| `TELEGRAM_BOT_TOKEN` | The bot's token from BotFather |
| `TELEGRAM_GROUP_CHAT_ID` | The ID of the one group that the bot answers (see below) |
| `TELEGRAM_WEBHOOK_SECRET` | Proves that updates come from Telegram, and protects the bot setup routes |
| `TELEGRAM_PUBLIC_BASE_URL` | Optional. The app's public address, if it is not the Vercel one |
| `TELEGRAM_AUTO_SET_WEBHOOK` | Optional. Set to `false` when running on your own computer, so the live bot stays connected to Vercel |

## Choose the bot's group

The bot answers one Telegram group and ignores every other chat, including private ones. On Vercel, change settings under Settings > Environment Variables, then redeploy from the Deployments page. To choose the group:

1. Remove `TELEGRAM_GROUP_CHAT_ID` if it is set, and redeploy. The bot now shows no camp data to anyone.
2. Add the bot to the group and send `/start@` followed by the bot's username. It replies with the group's ID, usually a negative number.
3. Set `TELEGRAM_GROUP_CHAT_ID` to that ID, including the minus sign, and redeploy.

If the bot stays silent in the group, check the ID, including the minus sign.

Telegram gives a group a new ID when it upgrades it to a supergroup. The bot then posts the new ID in the group, for step 3.

## Run and test

```
pip install -r requirements.txt
python -m uvicorn telegram.tele_main:app --reload
python -m unittest discover -s tests -t . -v
```
