# Telegram Join Request Approver Bot

Auto-approves group/channel join requests with randomized "stealth" delays,
plus owner-only stats: joins per invite link, and daily joins/leaves.

## Files

- `bot.py` — the bot
- `requirements.txt` — Python dependencies
- `Procfile` — tells Railway to run this as a background `worker` process
- `runtime.txt` — pins the Python version
- `.env.example` — list of all environment variables (copy for local testing only)
- `.gitignore` — keeps secrets and local runtime files out of git

## 1. Push to GitHub

```bash
git init
git add .
git commit -m "Initial commit"
git branch -M main
git remote add origin https://github.com/<your-username>/<your-repo>.git
git push -u origin main
```

`.env` and `bot.log`/`bot_stats.db` are already excluded via `.gitignore` — never
commit your real bot token.

## 2. Deploy on Railway

1. Go to Railway → **New Project** → **Deploy from GitHub repo** → select this repo.
2. Railway will detect `Procfile` and `requirements.txt` automatically (Nixpacks builder).
3. Open the service → **Variables** tab and add:
   | Variable | Value |
   |---|---|
   | `BOT_TOKEN` | your token from @BotFather |
   | `OWNER_ID` | your numeric Telegram ID from @userinfobot |
   | `TARGET_CHAT_ID` | *(optional)* specific group/channel ID, or leave blank |
   | `MIN_DELAY` / `MAX_DELAY` | *(optional)* defaults are 35 / 75 |
   | `DB_PATH` | `/data/bot_stats.db` — see step 4 below |
4. **Important — persistent storage:** Railway's default filesystem is wiped on
   every redeploy. To keep your stats across deploys/restarts:
   - In the service, go to **Settings → Volumes** → add a volume, mount it at `/data`.
   - Set `DB_PATH=/data/bot_stats.db` in Variables (already shown above).
   - Without this, `/stats`, `/linkstats`, and `/dailystats` will reset to zero
     every time Railway redeploys the service.
5. Under **Settings → Deploy**, make sure the start command matches the
   `Procfile` (`python bot.py`) — Railway usually picks this up automatically
   since there's only one process type.
6. Deploy. Check the **Deployments → Logs** tab — you should see
   `Starting polling…` and `Bot started: @yourbotname`.

## 3. Make the bot an admin

In your Telegram group/channel, add the bot as an **administrator** with:
- "Add Members" / "Invite via Link" permission (needed to approve join requests)
- Admin status is also required for the bot to receive leave events for `/dailystats`

## 4. Try it out

Message your bot `/start`, then (as the owner) try `/status`, `/stats`,
`/linkstats`, `/dailystats 7`, and `/setdelay 30 60`.

## Notes / limitations

- Telegram's Bot API only lets a bot see an invite link when someone actually
  uses it to send a join request — there's no API call to list every link
  that exists in a chat. So "distinct invite links seen" means links that have
  actually been used, not a full inventory of every link you've ever created.
- Leave tracking requires the bot to be a chat admin and receive `chat_member`
  updates (already enabled in the code).
