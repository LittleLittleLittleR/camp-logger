# Camp Logger

Camp Logger is a Telegram bot that answers questions about a camp's schedule and equipment. Helpers ask it in their Telegram group, and it answers from one Google Sheet.

- **Camp helpers** can check what is happening, where, and what each game needs, without opening a spreadsheet on their phone.
- **The logistics IC** (the person in charge of logistics) keeps all the information in one sheet. A change there reaches everyone, with no list to send out again.

The bot only reads the sheet. Nobody can change the camp's data through Telegram.

**Where to go next:** helpers need only [Ask the bot](#ask-the-bot). The logistics IC should also read [Fill in the sheet](#fill-in-the-sheet) and [Set up the bot](#set-up-the-bot). Developers can go to the [developer guide](docs/developer-guide.md).

## Ask the bot

Send a command in the camp's Telegram group. For example, `/event Team Games` gets this picture:

<img src="docs/images/event-answer.png" width="400" alt="The bot's answer for Team Games: Day 1, 2:00 PM to 4:00 PM at the Field, with the items for Tug of War and Water Relay, their quantities, sources and status">

Each item shows the quantity needed, where it comes from and its status.

`/day` and `/event` also give the same answer as text, so that you can copy it or search for it. It is under the picture, or in the next message if it is long. Only its first lines show until you tap it. If the picture cannot be made or sent, you get only the text.

| Command | What it shows |
|---|---|
| `/day 1` | A picture of the events on a day, in time order, with places |
| `/event Team Games` | A picture of when and where an activity or game is, and the items it needs. A long one takes several pictures. |
| `/item Rope` | How many there are, where to get it, its status, who it goes back to, and what uses it |
| `/missing` | An image of the items not obtained yet, grouped by where to get them |
| `/tables` | Buttons for viewing a whole table as images that fit a phone. A long table also comes as one large file for zooming in. |
| `/help` | The list of commands |

If the bot does not answer, add its username to the command, such as `/day@` followed by the username, then ` 1`.

Capital letters do not matter, and part of a name is enough: `/item buck` finds Bucket. If several names match, the bot lists them so that you can ask again. Images cannot show Chinese characters or emoji. The text answers can.

## Fill in the sheet

The bot reads three tabs, named `Schedule`, `Items` and `Needs`. The first row of each tab must hold the column names shown below. The examples are made up, and are the data behind the reply above.

**Schedule** has one row for each time and place of an activity:

| Day | Start | End | Activity | Place | Notes |
|---|---|---|---|---|---|
| 1 | 9:00 AM | 10:00 AM | Icebreakers | Hall | Groups A and B |
| 1 | 9:00 AM | 10:00 AM | Icebreakers | Field | Groups C and D |
| 1 | 2:00 PM | 4:00 PM | Team Games | Field | Bring water |
| 2 | 9:00 AM | 10:00 AM | Icebreakers | Hall | All groups |

An activity that happens more than once gets several rows, like Icebreakers here. `/event Icebreakers` then lists every time and place. If one session uses several places at once, you can also put them in one row, such as `Hall, Field`.

**Items** has one row for each item:

| Item | Category | Total | Get From | Status | Return To | Notes |
|---|---|---|---|---|---|---|
| Rope | Games | 2 | Storeroom | Obtained | Storeroom | |
| Bucket | Games | 6 | Hardware shop | Not obtained | | |
| Name Tag | Stationery | 40 | Office | Not obtained | | |

The status is `Not obtained`, `Obtained` or `Returned`. `/missing` lists every item whose status is anything else or blank, as well as those marked `Not obtained`.

**Needs** has one row for each item that an activity or game uses:

| Item | Activity | Game | Quantity | Needed By | Notes |
|---|---|---|---|---|---|
| Rope | Team Games | Tug of War | 1 | Day 1 | |
| Bucket | Team Games | Water Relay | 6 | Day 1 | |
| Name Tag | Icebreakers | | 40 | Day 1 | |

Leave Game blank if the item is for the whole activity.

Three things to remember:

- **Spell names the same way in every tab.** The bot links the tabs by the names of items and activities.
- **Everyone in the group can see every column of these three tabs** through `/tables`. Keep private details in another tab, which the bot does not read.
- **Changes take about a minute to appear**, because the bot reloads the sheet at most once a minute.

## Set up the bot

You need a Google account, a Telegram account, a GitHub account with your own copy (fork) of this repository, and a [Vercel](https://vercel.com) account to run the bot. You do not need to write code.

Steps 2 to 4 give you secret values. Enter them only in Vercel's settings. Never put them in a chat, a commit or a shared file.

### 1. Create the sheet

Create a Google Sheet with the three tabs described above. Its ID is the part of its link between `/d/` and `/edit`. Keep the sheet private.

### 2. Let the bot read the sheet

The bot reads the sheet through a Google service account, which is a Google account for a program.

1. In the [Google Cloud console](https://console.cloud.google.com), create a project and turn on the **Google Sheets API** for it.
2. Create a service account in that project, then create a key for it in JSON format. Google downloads a file that holds the values for step 4. Some work and school accounts block this, so use a personal account if yours does.
3. Share the sheet with the service account's email address (`client_email` in the file) as a **Viewer**.

### 3. Create the Telegram bot

In Telegram, send `/newbot` to [@BotFather](https://t.me/BotFather) and follow its instructions. It gives you the bot's token, which lets anyone who has it control the bot.

### 4. Put the bot online

Import your copy of the repository into Vercel as a new project, and add these environment variables:

| Variable | Value |
|---|---|
| `SHEET_ID` | The sheet's ID from step 1 |
| `GOOGLE_PROJECT_ID` | `project_id` from the JSON file |
| `GOOGLE_PRIVATE_KEY_ID` | `private_key_id` from the JSON file |
| `GOOGLE_PRIVATE_KEY` | `private_key` from the JSON file, including every `\n` |
| `GOOGLE_CLIENT_EMAIL` | `client_email` from the JSON file |
| `GOOGLE_CLIENT_ID` | `client_id` from the JSON file |
| `TELEGRAM_BOT_TOKEN` | The token from step 3 |
| `TELEGRAM_WEBHOOK_SECRET` | A long, random password that you make up, using only letters and digits. It protects the bot's setup pages and proves that messages come from Telegram. |

Leave out `TELEGRAM_GROUP_CHAT_ID` until step 6. Deploy the project, then open `https://your-app.vercel.app/health`, using your own app's address. It should show `{"status":"ok"}`.

### 5. Connect Telegram to the bot

The app connects itself to Telegram when it starts. To check, send `/start` to your bot in a private chat. It should reply with that chat's ID.

If it stays silent, connect it yourself:

1. Open `https://your-app.vercel.app/docs`, which lists the app's web routes.
2. Open **POST /telegram/set-webhook** and choose **Try it out**.
3. Enter your `TELEGRAM_WEBHOOK_SECRET` as `x-admin-secret`, leave `public_base_url` empty, and choose **Execute**. The response should contain `"ok": true`.

This page shows your secret after you use it, so do not share a screenshot of it.

### 6. Choose the group

The bot answers one Telegram group and ignores every other chat, including private ones. Until you choose the group, it answers commands only with the chat's ID.

1. Add the bot to the group and send `/start@` followed by the bot's username. It replies with the group's ID, which is usually a negative number.
2. In Vercel, add `TELEGRAM_GROUP_CHAT_ID` with that ID, including the minus sign.
3. Redeploy the project. Vercel applies changed settings only to new deployments.

Send `/day 1` in the group to check that everything works. To move the bot to another group later, remove `TELEGRAM_GROUP_CHAT_ID`, redeploy, and repeat these steps.

## Troubleshooting

| Problem | What to do |
|---|---|
| The bot does not answer in the group | Send the command with the bot's username, such as `/help@` followed by the username. If that fails, check `TELEGRAM_GROUP_CHAT_ID`, including the minus sign, and redeploy. If it is still silent, connect Telegram through the `/docs` page, as in [step 5](#5-connect-telegram-to-the-bot). |
| The bot posts a new chat ID by itself | Telegram gave the group a new ID when it upgraded it to a supergroup. Set `TELEGRAM_GROUP_CHAT_ID` to the new ID and redeploy. |
| "Could not load the Google Sheet." | Follow the advice in the message. If it only says to try again and keeps doing so, check the `GOOGLE_` settings. |
| "Could not load the Google Sheet, so this may be out of date." | The bot is using its last copy of the sheet. It tries again after a minute. |
| "not in the Items tab" or "not in the Schedule tab" | Check that the name is spelled the same way in both tabs. |
| A whole tab or column seems to be missing | Check the tab's name, and that the column names are in its first row. |
| A changed setting has no effect | Redeploy the project in Vercel. |
