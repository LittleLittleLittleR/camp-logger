# Developer guide

This guide explains how Camp Logger works and how to change it safely. Read the [README](../README.md) first for what the bot does, the sheet's layout and the setup of a live bot.

- [How it works](#how-it-works)
- [Run it on your computer](#run-it-on-your-computer)
- [Tests and CI](#tests-and-ci)
- [Settings](#settings)
- [HTTP routes and access](#http-routes-and-access)
- [Caching and failures](#caching-and-failures)
- [Add a command](#add-a-command)
- [Deployment](#deployment)

## How it works

The app is a small [FastAPI](https://fastapi.tiangolo.com) server. Telegram sends it each message through a webhook, which is an HTTPS address that Telegram calls. There is no database: the Google Sheet is the only store, and the app asks Google for read-only access.

```mermaid
flowchart LR
    group["Telegram group"] <--> telegram["Telegram Bot API"]
    subgraph vercel["Vercel"]
        main["telegram/tele_main.py<br/>routes, access checks, replies"]
        answers["telegram/camp_answers.py<br/>text answers"]
        images["telegram/table_image.py<br/>answers and tables as images"]
        data["sheets/camp_data.py<br/>one-minute cache"]
        reader["sheets/google_sheets.py<br/>read-only connection"]
        main --> answers
        main --> images
        images --> answers
        main --> data
        data --> reader
    end
    telegram -- "webhook" --> main
    main -- "replies" --> telegram
    reader --> sheet["Google Sheet"]
```

When someone sends `/day 1` in the group:

1. Telegram posts the message to `/telegram/webhook/{secret}`.
2. `_process_telegram_update` checks the secret, then the chat ID. It ignores other chats, and messages that do not start with `/`.
3. `_handle_text_command` picks the command. It runs in a thread, so that a slow sheet does not hold up other requests.
4. `load_camp_data` returns the cached copy of the sheet, or loads a new one.
5. `answer_day` turns the data into text, and `shorten` cuts it to Telegram's limit of 4,096 characters.
6. `draw_day` draws the same events as an image.
7. `_send_bot_reply` sends the reply to the group: the image, with the text folded under it.

`/event` works the same way. The text and the image get their data from the same functions, `find_day` and `find_event`, so they always agree on what was asked for. If there is nothing to draw, such as when several names match, the answer is only text.

Text of up to 1,024 characters, Telegram's limit, is the image's caption. Longer text follows as its own message. It is sent as an `expandable_blockquote`, which Telegram folds until the reader taps it. If drawing or sending the image fails, the bot sends the text without folding.

`/tables` replies with buttons instead. Pressing one sends a callback query, which `_handle_callback_query` answers. `table_image.py` draws the chosen table with Pillow as pages of 1080 pixels wide, a size that Telegram does not need to shrink. Several pages are sent as an album. A table with more than one page is also sent as a PNG file with every column, because Telegram shrinks photos but not files. To protect memory and the group chat, there are limits: 20 pages, 1,000 characters or 25 lines in a cell, and 200 rows or 40 million pixels in the file. Longer cells end in "…", and the page number of a cut table ends in "+".

`/missing` is drawn the same way, without the text. If drawing fails, it answers in text.

### Files

| Path | Purpose |
|---|---|
| `telegram/tele_main.py` | The app: routes, access checks, commands, buttons and calls to Telegram |
| `telegram/camp_answers.py` | One function for each camp question, which turns data into text without using the network |
| `telegram/table_image.py` | Draws the tables and the answers to `/day`, `/event` and `/missing` as images |
| `telegram/fonts/` | The DejaVu Sans font and its licence. Servers may have no fonts installed, so the app brings its own. |
| `telegram/model.py` | The parts of a Telegram update that the app uses |
| `sheets/camp_data.py` | Which tabs are read (`CAMP_TABS`), the cache, and messages about sheet problems |
| `sheets/google_sheets.py` | Google credentials and reading the tabs |
| `tests/` | Unit tests. `test_access.py` also holds `AppTestCase`, the shared fake Telegram and fake sheet |
| `scripts/ci_smoke.py` | Checks that the main routes exist and that `/health` responds |
| `api/index.py`, `vercel.json` | Vercel's entry point, and the rule that sends every request to it |
| `Dockerfile`, `docker-compose.yml` | Optional local run in Docker |

[`notes.txt`](../notes.txt) is an early plan, kept for history. It does not describe the current app.

## Run it on your computer

Use Python 3.11, the version that CI uses, or later. In the repository's folder:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

In Windows PowerShell:

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

If PowerShell refuses to run the activation script, run `Set-ExecutionPolicy -Scope Process RemoteSigned` first. It applies only to that window.

The other commands in this section and the next are the same on every system once the environment is active.

### Keep the live bot connected

A Telegram bot has only one webhook. If your computer changes it, the live bot stops receiving messages. Before you start the app, create a file named `.env` in the repository's folder with this line:

```
TELEGRAM_AUTO_SET_WEBHOOK=false
```

Git ignores this file. Leave the live `TELEGRAM_BOT_TOKEN` out of it, because the steps below do not need it. With the live token, a local call to `set-webhook` or `delete-webhook` would also change the live bot.

### Try an answer with made-up data

This needs no accounts or settings. Start `python` and paste:

```python
from sheets.camp_data import CampData
from telegram.camp_answers import answer_day

schedule = (["Day", "Start", "Activity", "Place"], [["1", "9:00 AM", "Icebreakers", "Hall"]])
print(answer_day(CampData({"schedule": schedule}, is_current=True), "1"))
```

It prints:

```
Events on Day 1:

9:00 AM: Icebreakers
Place: Hall
```

### Ask a question about a real sheet

Add `SHEET_ID` and the five `GOOGLE_` settings to `.env`. Put `GOOGLE_PRIVATE_KEY` on one line, in double quotes, with each `\n` kept as it is in the JSON file. Use a test sheet if you can. Then run:

```
python -c "from telegram.tele_main import _handle_text_command as ask; print(ask('/day 1'))"
```

This prints the reply without using Telegram.

### Start the server

```
python -m uvicorn telegram.tele_main:app --reload
```

Open <http://127.0.0.1:8000/health> to check it, or <http://127.0.0.1:8000/docs> to see the routes. With Docker, `docker compose up --build` starts the same server. It needs the `.env` file.

To try your changes in Telegram itself, create a separate test bot. Telegram must be able to reach your app at a public HTTPS address, so deploy it as a separate Vercel project with the test bot's token. In that project, set the Production Branch to your branch, because the webhook points to the production address.

## Tests and CI

```
python -m unittest discover -s tests -t . -v
python scripts/ci_smoke.py
```

The tests fake Telegram and Google, so they need no settings or network. New tests of commands can extend `AppTestCase`: set `self.tabs` to made-up tables, and call `self.ask("/day 1")` to get the text of the reply.

[CI](../.github/workflows/ci.yml) runs on every pull request to `main` and every push to `main`. It installs the dependencies on Python 3.11, checks that they are compatible and that the code compiles, then runs the smoke check and the unit tests.

## Settings

The app reads these from environment variables, or from `.env` when it runs locally. The README explains [the settings a live bot needs](../README.md#4-put-the-bot-online) and [how to find the group's ID](../README.md#6-choose-the-group). These are the optional ones:

| Variable | Purpose |
|---|---|
| `TELEGRAM_PUBLIC_BASE_URL` | The app's public address, starting with `https://`. By default the app uses the address in `VERCEL_PROJECT_PRODUCTION_URL` or `VERCEL_URL`, which Vercel provides. |
| `TELEGRAM_AUTO_SET_WEBHOOK` | Whether the app sets the bot's webhook when it starts. The default is `true`. |
| `GOOGLE_SERVICE_ACCOUNT_TYPE`, `GOOGLE_AUTH_URI`, `GOOGLE_TOKEN_URI`, `GOOGLE_AUTH_PROVIDER_X509_CERT_URL`, `GOOGLE_CLIENT_X509_CERT_URL`, `GOOGLE_UNIVERSE_DOMAIN` | The other fields of the service account's JSON file. Their defaults normally work. |

## HTTP routes and access

| Route | Purpose | Secret needed |
|---|---|---|
| `GET /`, `GET /health` | Show that the app is running | None |
| `GET /docs`, `GET /redoc`, `GET /openapi.json` | FastAPI's list of the routes | None |
| `POST /telegram/webhook/{secret}` | Receives updates from Telegram | In the path, and in the `X-Telegram-Bot-Api-Secret-Token` header |
| `POST /telegram/webhook` | The same, for a webhook without a secret in its path | In the `X-Telegram-Bot-Api-Secret-Token` header |
| `GET /telegram/webhook-info` | Compares the webhook set in Telegram with the expected one, and shows Telegram's last delivery error | In the `X-Admin-Secret` header |
| `POST /telegram/set-webhook` | Connects Telegram to this app | In the `X-Admin-Secret` header |
| `POST /telegram/delete-webhook` | Disconnects Telegram, so the bot stops answering | In the `X-Admin-Secret` header |
| `POST /telegram/send-test` | Sends a test message to the group, or to the `chat_id` in the query | In the `X-Admin-Secret` header |

Every secret in this table is the value of `TELEGRAM_WEBHOOK_SECRET`. Without that setting, the admin routes (those that need `X-Admin-Secret`) refuse every request with status 503, but the webhook routes accept updates from anyone. A live bot must therefore always have it.

To call an admin route from a terminal without leaving the secret in your command history, use one of these. Replace `your-app.vercel.app` with your own address first, so that the secret goes only to your app. The first line waits for you to paste the secret and press Enter. In `bash` and `zsh`, nothing is shown as you paste.

```bash
read -rs ADMIN_SECRET
curl -H "X-Admin-Secret: $ADMIN_SECRET" https://your-app.vercel.app/telegram/webhook-info
```

```powershell
$secret = Read-Host "Secret"
Invoke-RestMethod -Headers @{ "X-Admin-Secret" = $secret } https://your-app.vercel.app/telegram/webhook-info
```

For a `POST` route, add `-X POST` to `curl` or `-Method Post` to `Invoke-RestMethod`.

The bot sends camp data only to the chat in `TELEGRAM_GROUP_CHAT_ID`. While that setting is empty, it answers any command with only the chat's ID, and does not load the sheet.

## Caching and failures

The cache is in memory, so each running copy of the app has its own, and a restart clears it.

| Situation | What happens |
|---|---|
| The copy is under 60 seconds old | The app uses it. |
| The copy is older | The next question reloads the sheet. Questions that arrive at the same time wait for that one load. |
| Google fails and there is an earlier copy | The app answers from that copy with a warning that it may be out of date, and tries Google again after 60 seconds. |
| Google fails and there is no copy | The app replies with what to check, and tries Google again after 10 seconds. |
| The image for `/day` or `/event` cannot be drawn or sent | The app logs the reason and sends the answer as text. |
| Telegram refuses a reply, or an answer fails in another way | The app logs the reason and tries to tell the group that something went wrong. It still returns status 200, because Telegram holds back a user's next button presses after an error. |

The details of a sheet problem go to the app's log. The reply holds only advice that is safe to show in the group. Each request to read the sheet or to call Telegram has a 15-second time limit.

## Add a command

For a new question about the camp, such as `/place Hall`:

1. In `telegram/camp_answers.py`, write a function that takes the `CampData` and the text after the command, and returns a string. `data.records("schedule")` gives each row as a dictionary. Its keys are the column names in lower case with underscores, such as `get_from`. A column may be missing, so read it with `.get()`.
2. In `telegram/tele_main.py`, import the function and add it to `answers` in `_camp_question_reply`. This also handles `/place@botname`, the cache warning and long answers.
3. To answer with an image too, write a function in `telegram/table_image.py` that returns PNG pages, as `draw_day` does, and add it to `draw` in `_camp_question_reply`.
4. Add the command to `_help_text` in `telegram/tele_main.py`, and to the command table in the README.
5. Add tests to `tests/test_camp_answers.py`, and add the command to `test_help_lists_every_command`.

To read another tab, add its name in lower case to `CAMP_TABS` in `sheets/camp_data.py`, and say how to arrange it on a page in `TABLES` in `telegram/table_image.py`. Everyone in the group can then see the whole tab through `/tables`.

The code in `telegram/` is indented with tabs, and the code in `sheets/` with two spaces.

## Deployment

Vercel deploys every push to `main`, **even if CI fails**. Work on a branch, open a pull request, and merge it only after CI passes.

After a deployment, check `/health` and ask the bot a question. If the bot does not answer, `/telegram/webhook-info` shows whether Telegram has the right address and why its last delivery failed. `set-webhook` connects it again. If the group gets "Sorry, something went wrong", the reason is in the app's logs, not in `webhook-info`.
