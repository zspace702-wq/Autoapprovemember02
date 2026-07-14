"""
Telegram Auto Join Request Approver Bot
========================================
- Approves chat join requests one by one with stealth random delays
- Async queue so 100+ simultaneous requests are handled gracefully
- Full logging, error handling, and graceful shutdown
- Single-owner admin controls (delay + stats)
- SQLite-backed stats: joins per invite link, joins/leaves per day
"""

import asyncio
import logging
import os
import random
import sqlite3
import sys
from datetime import datetime, date

from telegram import Update, ChatJoinRequest, ChatMemberUpdated
from telegram.error import (
    BadRequest,
    Forbidden,
    NetworkError,
    RetryAfter,
    TelegramError,
)
from telegram.ext import (
    Application,
    ChatJoinRequestHandler,
    ChatMemberHandler,
    CommandHandler,
    ContextTypes,
)

# ─────────────────────────────────────────────
#  CONFIGURATION  (edit these before running)
# ─────────────────────────────────────────────
BOT_TOKEN: str = os.getenv("BOT_TOKEN", "YOUR_BOT_TOKEN_HERE")

# Paste your group/channel numeric ID (e.g. -1001234567890)
# Leave empty ("") to approve join requests from ANY chat the bot manages
TARGET_CHAT_ID: str = os.getenv("TARGET_CHAT_ID", "")

# Stealth delay range in seconds between each approval
MIN_DELAY: int = int(os.getenv("MIN_DELAY", "35"))
MAX_DELAY: int = int(os.getenv("MAX_DELAY", "75"))

# Extra tiny jitter added on top of the random delay (makes timing less mechanical)
JITTER_MIN: float = float(os.getenv("JITTER_MIN", "0.5"))
JITTER_MAX: float = float(os.getenv("JITTER_MAX", "4.5"))

# Skip obvious bot accounts (usernames ending in 'bot' or 'Bot')
SKIP_BOT_ACCOUNTS: bool = os.getenv("SKIP_BOT_ACCOUNTS", "true").lower() == "true"

# ── Single owner who can control delay + view stats ──
# Set this to YOUR numeric Telegram user ID (get it from @userinfobot).
# Only this one ID can use /setdelay, /stats, /linkstats, /dailystats, /queuesize, /status.
OWNER_ID: int = int(os.getenv("OWNER_ID", "0"))

# Where the stats database lives (persists across restarts)
DB_PATH: str = os.getenv("DB_PATH", "bot_stats.db")

# ─────────────────────────────────────────────
#  LOGGING SETUP
# ─────────────────────────────────────────────

LOG_FORMAT = "%(asctime)s | %(levelname)-8s | %(message)s"
logging.basicConfig(
    level=logging.INFO,
    format=LOG_FORMAT,
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler("bot.log", encoding="utf-8"),
    ],
)
# Silence noisy telegram internals
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("telegram").setLevel(logging.WARNING)

logger = logging.getLogger("JoinApprover")

# ─────────────────────────────────────────────
#  GLOBAL STATE
# ─────────────────────────────────────────────

request_queue: asyncio.Queue = asyncio.Queue()

stats = {
    "received": 0,
    "approved": 0,
    "skipped": 0,
    "errors": 0,
    "start_time": datetime.now(),
}

# Per-chat counters for THIS RUN ONLY (resets on restart — all-time numbers
# live in the SQLite "chats" table instead). Keyed by chat_id.
# Each value: {"title": str, "received": int, "approved": int, "skipped": int}
stats_by_chat: dict = {}


def _touch_chat_stats(chat_id: int, chat_title: str, field: str) -> None:
    entry = stats_by_chat.setdefault(
        chat_id, {"title": chat_title, "received": 0, "approved": 0, "skipped": 0}
    )
    entry["title"] = chat_title  # keep title fresh in case it changed
    entry[field] += 1

# Runtime-adjustable delay (owner can change via /setdelay)
current_min_delay = MIN_DELAY
current_max_delay = MAX_DELAY

# Serializes writes to SQLite since multiple async handlers can fire concurrently
db_lock = asyncio.Lock()


# ─────────────────────────────────────────────
#  DATABASE (per-link + daily join/leave stats)
# ─────────────────────────────────────────────
#
# IMPORTANT LIMITATION (please read):
# The Telegram Bot API does NOT let a bot list every invite link that exists
# for a chat — it can only see a link when someone actually uses it to send
# a join request (the `invite_link` field on the ChatJoinRequest object).
# So "how many links are there" below means "how many distinct links have
# been used so far", not a full inventory of every link an admin has ever
# created in the Telegram app. There is no Bot API method to enumerate links
# that were created outside the bot and never used.

def db_connect() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.execute("PRAGMA journal_mode=WAL;")
    return conn


db_conn = db_connect()


def db_init() -> None:
    with db_conn:
        db_conn.execute(
            """
            CREATE TABLE IF NOT EXISTS link_stats (
                link_key    TEXT PRIMARY KEY,
                link_name   TEXT,
                invite_url  TEXT,
                chat_id     INTEGER,
                chat_title  TEXT,
                join_count  INTEGER DEFAULT 0,
                first_seen  TEXT,
                last_used   TEXT
            )
            """
        )
        db_conn.execute(
            """
            CREATE TABLE IF NOT EXISTS daily_stats (
                day    TEXT PRIMARY KEY,
                joins  INTEGER DEFAULT 0,
                leaves INTEGER DEFAULT 0
            )
            """
        )
        db_conn.execute(
            """
            CREATE TABLE IF NOT EXISTS chats (
                chat_id      INTEGER PRIMARY KEY,
                chat_title   TEXT,
                total_joins  INTEGER DEFAULT 0,
                total_leaves INTEGER DEFAULT 0,
                first_seen   TEXT,
                last_seen    TEXT
            )
            """
        )
    logger.info(f"Stats database ready at {DB_PATH}")


async def record_join(join_request: ChatJoinRequest) -> None:
    """Record an approved join against its invite link + today's date."""
    chat = join_request.chat
    link = join_request.invite_link  # ChatInviteLink or None

    if link is not None:
        link_key = link.invite_link  # full URL, unique per link
        link_name = link.name or "(unnamed link)"
        invite_url = link.invite_link
    else:
        link_key = f"direct_no_link:{chat.id}"
        link_name = "(no invite link / direct request)"
        invite_url = ""

    now = datetime.now().isoformat(timespec="seconds")
    today = date.today().isoformat()

    async with db_lock:
        with db_conn:
            db_conn.execute(
                """
                INSERT INTO link_stats (link_key, link_name, invite_url, chat_id, chat_title,
                                         join_count, first_seen, last_used)
                VALUES (?, ?, ?, ?, ?, 1, ?, ?)
                ON CONFLICT(link_key) DO UPDATE SET
                    join_count = join_count + 1,
                    last_used  = excluded.last_used,
                    link_name  = excluded.link_name
                """,
                (link_key, link_name, invite_url, chat.id, chat.title, now, now),
            )
            db_conn.execute(
                """
                INSERT INTO daily_stats (day, joins, leaves)
                VALUES (?, 1, 0)
                ON CONFLICT(day) DO UPDATE SET joins = joins + 1
                """,
                (today,),
            )
            db_conn.execute(
                """
                INSERT INTO chats (chat_id, chat_title, total_joins, total_leaves, first_seen, last_seen)
                VALUES (?, ?, 1, 0, ?, ?)
                ON CONFLICT(chat_id) DO UPDATE SET
                    total_joins = total_joins + 1,
                    chat_title  = excluded.chat_title,
                    last_seen   = excluded.last_seen
                """,
                (chat.id, chat.title, now, now),
            )


async def record_leave(chat_id: int, chat_title: str) -> None:
    """Record a member leaving/being removed, against today's date and its chat."""
    today = date.today().isoformat()
    now = datetime.now().isoformat(timespec="seconds")
    async with db_lock:
        with db_conn:
            db_conn.execute(
                """
                INSERT INTO daily_stats (day, joins, leaves)
                VALUES (?, 0, 1)
                ON CONFLICT(day) DO UPDATE SET leaves = leaves + 1
                """,
                (today,),
            )
            db_conn.execute(
                """
                INSERT INTO chats (chat_id, chat_title, total_joins, total_leaves, first_seen, last_seen)
                VALUES (?, ?, 0, 1, ?, ?)
                ON CONFLICT(chat_id) DO UPDATE SET
                    total_leaves = total_leaves + 1,
                    chat_title   = excluded.chat_title,
                    last_seen    = excluded.last_seen
                """,
                (chat_id, chat_title, now, now),
            )


def get_totals() -> dict:
    cur = db_conn.execute("SELECT COALESCE(SUM(joins),0), COALESCE(SUM(leaves),0) FROM daily_stats")
    total_joins, total_leaves = cur.fetchone()
    cur = db_conn.execute("SELECT COUNT(*) FROM link_stats")
    (distinct_links,) = cur.fetchone()
    return {
        "total_joins": total_joins,
        "total_leaves": total_leaves,
        "net_members": total_joins - total_leaves,
        "distinct_links": distinct_links,
    }


def get_chats_breakdown() -> list:
    cur = db_conn.execute(
        """
        SELECT chat_title, chat_id, total_joins, total_leaves
        FROM chats
        ORDER BY total_joins DESC
        """
    )
    return cur.fetchall()


def get_link_breakdown(limit: int = 20, chat_id: int = None) -> list:
    if chat_id is not None:
        cur = db_conn.execute(
            """
            SELECT link_name, join_count, last_used, invite_url, chat_title, chat_id
            FROM link_stats
            WHERE chat_id = ?
            ORDER BY join_count DESC
            LIMIT ?
            """,
            (chat_id, limit),
        )
    else:
        cur = db_conn.execute(
            """
            SELECT link_name, join_count, last_used, invite_url, chat_title, chat_id
            FROM link_stats
            ORDER BY join_count DESC
            LIMIT ?
            """,
            (limit,),
        )
    return cur.fetchall()


def get_links_per_chat_counts() -> list:
    """How many distinct invite links have been seen for each chat."""
    cur = db_conn.execute(
        """
        SELECT chat_title, chat_id, COUNT(*) AS link_count, SUM(join_count) AS joins
        FROM link_stats
        GROUP BY chat_id
        ORDER BY joins DESC
        """
    )
    return cur.fetchall()


def get_daily_breakdown(days: int = 7) -> list:
    cur = db_conn.execute(
        """
        SELECT day, joins, leaves
        FROM daily_stats
        ORDER BY day DESC
        LIMIT ?
        """,
        (days,),
    )
    return cur.fetchall()


# ─────────────────────────────────────────────
#  HELPERS
# ─────────────────────────────────────────────

def is_bot_account(user) -> bool:
    """Heuristic check: skip if username looks like a bot."""
    if not SKIP_BOT_ACCOUNTS:
        return False
    username = (user.username or "").lower()
    first_name = (user.first_name or "").lower()
    return username.endswith("bot") or first_name.endswith("bot")


def is_target_chat(chat_id: int) -> bool:
    """Return True if this chat should be handled."""
    if not TARGET_CHAT_ID:
        return True  # Handle all chats
    return str(chat_id) == str(TARGET_CHAT_ID)


def random_delay() -> float:
    """Return a randomised delay with jitter."""
    base = random.uniform(current_min_delay, current_max_delay)
    jitter = random.uniform(JITTER_MIN, JITTER_MAX)
    return round(base + jitter, 2)


def uptime() -> str:
    delta = datetime.now() - stats["start_time"]
    h, rem = divmod(int(delta.total_seconds()), 3600)
    m, s = divmod(rem, 60)
    return f"{h}h {m}m {s}s"


# ─────────────────────────────────────────────
#  QUEUE WORKER (runs forever in background)
# ─────────────────────────────────────────────

async def queue_worker(application: Application) -> None:
    """
    Background coroutine that drains the queue one request at a time.
    Waits a random stealth delay between each approval.
    """
    logger.info("Queue worker started — waiting for join requests…")

    while True:
        try:
            join_request: ChatJoinRequest = await request_queue.get()

            user = join_request.from_user
            chat = join_request.chat
            user_display = f"{user.full_name} (@{user.username or 'no_username'}) [ID:{user.id}]"
            chat_display = f"{chat.title} [ID:{chat.id}]"

            # ── Skip bot accounts ──
            if is_bot_account(user):
                logger.info(
                    f"SKIPPED (bot account) | {user_display} | Chat: {chat_display}"
                )
                stats["skipped"] += 1
                _touch_chat_stats(chat.id, chat.title, "skipped")
                request_queue.task_done()
                continue

            # ── Wait stealth delay BEFORE approving ──
            delay = random_delay()
            logger.info(
                f"QUEUED → will approve in {delay:.1f}s | {user_display} | "
                f"Queue size: {request_queue.qsize()}"
            )
            await asyncio.sleep(delay)

            # ── Approve the request ──
            try:
                await application.bot.approve_chat_join_request(
                    chat_id=chat.id,
                    user_id=user.id,
                )
                stats["approved"] += 1
                _touch_chat_stats(chat.id, chat.title, "approved")
                await record_join(join_request)
                logger.info(
                    f"✅ APPROVED | {user_display} | Chat: {chat_display} | "
                    f"Total approved: {stats['approved']}"
                )

            except RetryAfter as e:
                # Telegram told us to slow down — wait and re-queue
                wait = e.retry_after + random.uniform(5, 15)
                logger.warning(
                    f"⏳ RATE LIMITED by Telegram — waiting {wait:.0f}s before retrying | "
                    f"{user_display}"
                )
                await asyncio.sleep(wait)
                await request_queue.put(join_request)  # Re-queue for retry

            except Forbidden:
                logger.error(
                    f"🚫 FORBIDDEN — bot lacks permission in {chat_display}. "
                    f"Make sure bot is admin with 'Add Members' permission."
                )
                stats["errors"] += 1

            except BadRequest as e:
                if "USER_ALREADY_PARTICIPANT" in str(e) or "HIDE_REQUESTER_MISSING" in str(e):
                    logger.info(
                        f"ℹ️  Already a member or request cancelled | {user_display}"
                    )
                else:
                    logger.error(f"❌ BadRequest: {e} | {user_display}")
                    stats["errors"] += 1

            except NetworkError as e:
                logger.warning(f"🌐 Network error: {e} — re-queuing {user_display}")
                await asyncio.sleep(10)
                await request_queue.put(join_request)

            except TelegramError as e:
                logger.error(f"❌ TelegramError: {e} | {user_display}")
                stats["errors"] += 1

        except asyncio.CancelledError:
            logger.info("Queue worker shutting down…")
            break

        except Exception as e:
            logger.exception(f"Unexpected error in queue worker: {e}")
            await asyncio.sleep(5)

        finally:
            try:
                request_queue.task_done()
            except ValueError:
                pass  # task_done called more times than put — safe to ignore


# ─────────────────────────────────────────────
#  JOIN REQUEST HANDLER
# ─────────────────────────────────────────────

async def handle_join_request(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Called by PTB whenever someone sends a join request to the chat."""
    join_request: ChatJoinRequest = update.chat_join_request
    if join_request is None:
        return

    chat = join_request.chat
    user = join_request.from_user

    # Filter to target chat if configured
    if not is_target_chat(chat.id):
        logger.debug(
            f"Ignored request from non-target chat {chat.id} | user {user.id}"
        )
        return

    stats["received"] += 1
    _touch_chat_stats(chat.id, chat.title, "received")
    user_display = f"{user.full_name} (@{user.username or 'no_username'}) [ID:{user.id}]"

    logger.info(
        f"📥 REQUEST RECEIVED | {user_display} | Chat: {chat.title} [ID:{chat.id}] | "
        f"Queue size after enqueue: {request_queue.qsize() + 1}"
    )

    await request_queue.put(join_request)


# ─────────────────────────────────────────────
#  MEMBER LEFT / REMOVED HANDLER (for leave stats)
# ─────────────────────────────────────────────

async def handle_chat_member_update(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Called by PTB whenever a member's status changes in the chat (join/leave/kick)."""
    cmu: ChatMemberUpdated = update.chat_member
    if cmu is None:
        return

    if not is_target_chat(cmu.chat.id):
        return

    old_status = cmu.old_chat_member.status
    new_status = cmu.new_chat_member.status

    was_in_chat = old_status in ("member", "administrator", "creator", "restricted")
    now_gone = new_status in ("left", "kicked")

    if was_in_chat and now_gone:
        user = cmu.new_chat_member.user
        logger.info(
            f"👋 LEFT/REMOVED | {user.full_name} (@{user.username or 'no_username'}) "
            f"[ID:{user.id}] | Chat: {cmu.chat.title} [ID:{cmu.chat.id}]"
        )
        await record_leave(cmu.chat.id, cmu.chat.title)


# ─────────────────────────────────────────────
#  OWNER-ONLY COMMANDS
# ─────────────────────────────────────────────

def owner_only(func):
    """Decorator: only the single configured OWNER_ID may use this command."""
    async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE):
        user_id = update.effective_user.id if update.effective_user else None
        if OWNER_ID == 0:
            await update.message.reply_text(
                "⚠️ OWNER_ID is not set in the bot config. Set it before using admin commands."
            )
            return
        if user_id != OWNER_ID:
            await update.message.reply_text("⛔ You are not authorised to use this command.")
            return
        return await func(update, context)
    return wrapper


@owner_only
async def cmd_status(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Send bot statistics to owner, broken down per group/channel."""
    lines = [
        "📊 *Bot Status*",
        "─────────────────",
        f"🟢 Uptime: `{uptime()}`",
        f"📥 Received (this run, all chats): `{stats['received']}`",
        f"✅ Approved (this run, all chats): `{stats['approved']}`",
        f"⏭ Skipped (this run, all chats): `{stats['skipped']}`",
        f"❌ Errors (this run): `{stats['errors']}`",
        f"⏳ Queue size: `{request_queue.qsize()}`",
        f"⏱ Delay range: `{current_min_delay}–{current_max_delay}s`",
        f"🤖 Skip bots: `{SKIP_BOT_ACCOUNTS}`",
    ]

    if stats_by_chat:
        lines.append("\n*Per group/channel (this run):*")
        for chat_id, s in stats_by_chat.items():
            lines.append(
                f"• *{s['title']}* `[{chat_id}]` — 📥 {s['received']} | "
                f"✅ {s['approved']} | ⏭ {s['skipped']}"
            )
    else:
        lines.append("\n_No join requests seen yet this run._")

    lines.append("\nUse /stats for all-time totals per group/channel.")
    await update.message.reply_text("\n".join(lines), parse_mode="Markdown")


@owner_only
async def cmd_setdelay(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Change the approval delay range. Usage: /setdelay 30 60"""
    global current_min_delay, current_max_delay
    args = context.args
    if len(args) != 2 or not all(a.isdigit() for a in args):
        await update.message.reply_text(
            "Usage: `/setdelay <min_seconds> <max_seconds>`\nExample: `/setdelay 30 90`",
            parse_mode="Markdown",
        )
        return
    new_min, new_max = int(args[0]), int(args[1])
    if new_min < 5:
        await update.message.reply_text("⚠️ Minimum delay must be at least 5 seconds.")
        return
    if new_min >= new_max:
        await update.message.reply_text("⚠️ Min must be less than Max.")
        return
    current_min_delay = new_min
    current_max_delay = new_max
    logger.info(f"Delay updated by owner to {new_min}–{new_max}s")
    await update.message.reply_text(
        f"✅ Delay updated to `{new_min}–{new_max}` seconds.",
        parse_mode="Markdown",
    )


@owner_only
async def cmd_queuesize(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Show pending queue size."""
    size = request_queue.qsize()
    eta_min = size * current_min_delay
    eta_max = size * current_max_delay
    await update.message.reply_text(
        f"⏳ Pending in queue: *{size}*\n"
        f"Estimated time to clear: `{eta_min//60}m` – `{eta_max//60}m`",
        parse_mode="Markdown",
    )


@owner_only
async def cmd_stats(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """All-time totals: joins, leaves, net members, distinct invite links seen — per chat."""
    totals = get_totals()
    lines = [
        "📈 *All-Time Stats (all groups/channels combined)*",
        "─────────────────",
        f"✅ Total joins: `{totals['total_joins']}`",
        f"👋 Total left/removed: `{totals['total_leaves']}`",
        f"👥 Net members gained: `{totals['net_members']}`",
        f"🔗 Distinct invite links seen: `{totals['distinct_links']}`",
    ]

    chat_rows = get_chats_breakdown()
    if chat_rows:
        lines.append("\n*Per group/channel:*")
        for chat_title, chat_id, joins, leaves in chat_rows:
            net = joins - leaves
            lines.append(
                f"• *{chat_title}* `[{chat_id}]` — ✅ {joins} | 👋 {leaves} | 👥 net {net}"
            )

    lines.append(
        "\n_Note: only links people actually used to request joining are tracked — "
        "Telegram's API doesn't let a bot list links it never saw used._"
    )
    lines.append("\nUse /linkstats for the per-link breakdown, /dailystats for daily numbers.")
    await update.message.reply_text("\n".join(lines), parse_mode="Markdown")


@owner_only
async def cmd_linkstats(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """
    /linkstats            -> overview: how many links seen per group/channel
    /linkstats <chat_id>  -> detail: every named link + joins, for that one chat
    Get the chat_id from /stats (shown next to each group/channel name).
    """
    args = context.args

    # ── Detail mode: show every link for one specific chat ──
    if args:
        try:
            chat_id = int(args[0])
        except ValueError:
            await update.message.reply_text(
                "Usage: `/linkstats <chat_id>`\nGet the chat_id from /stats.",
                parse_mode="Markdown",
            )
            return

        rows = get_link_breakdown(limit=50, chat_id=chat_id)
        if not rows:
            await update.message.reply_text(
                f"No invite-link data recorded yet for chat `{chat_id}`.",
                parse_mode="Markdown",
            )
            return

        chat_title = rows[0][4]
        lines = [f"🔗 *Links for {chat_title}* `[{chat_id}]`", "─────────────────"]
        for link_name, join_count, last_used, invite_url, _title, _cid in rows:
            lines.append(f"• *{link_name}* — `{join_count}` joins (last: `{last_used}`)")
        lines.append("\n_Link names shown are whatever the link creator named them in Telegram._")
        await update.message.reply_text("\n".join(lines), parse_mode="Markdown")
        return

    # ── Overview mode: how many links seen per chat ──
    rows = get_links_per_chat_counts()
    if not rows:
        await update.message.reply_text("No invite-link data recorded yet.")
        return

    lines = ["🔗 *Invite Links — Overview by Group/Channel*", "─────────────────"]
    for chat_title, chat_id, link_count, joins in rows:
        lines.append(
            f"• *{chat_title}* `[{chat_id}]` — {link_count} link(s) used, {joins} joins total"
        )
    lines.append("\nRun `/linkstats <chat_id>` to see each named link for that group/channel.")
    lines.append("_Only links seen in a join request are tracked; names are as set by the link creator._")
    await update.message.reply_text("\n".join(lines), parse_mode="Markdown")


@owner_only
async def cmd_dailystats(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Usage: /dailystats [days]  (default 7, max 30)"""
    args = context.args
    days = 7
    if args and args[0].isdigit():
        days = min(int(args[0]), 30)

    rows = get_daily_breakdown(days=days)
    if not rows:
        await update.message.reply_text("No daily data recorded yet.")
        return

    lines = [f"📅 *Daily Joins/Leaves* (last {days} days)", "─────────────────"]
    for day, joins, leaves in rows:
        lines.append(f"• `{day}` — ✅ {joins} joined | 👋 {leaves} left")
    await update.message.reply_text("\n".join(lines), parse_mode="Markdown")


async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    await update.message.reply_text(
        "👋 *Join Request Approver Bot* is running!\n\n"
        "Owner commands:\n"
        "• /status — current-run status\n"
        "• /setdelay <min> <max> — change approval delay\n"
        "• /queuesize — pending approvals\n"
        "• /stats — all-time totals\n"
        "• /linkstats — link overview per group/channel\n"
        "• /linkstats <chat_id> — named links + joins for one group/channel\n"
        "• /dailystats [days] — daily join/leave breakdown",
        parse_mode="Markdown",
    )


# ─────────────────────────────────────────────
#  STARTUP / SHUTDOWN HOOKS
# ─────────────────────────────────────────────

async def post_init(application: Application) -> None:
    """Runs after the bot connects — starts the background worker."""
    application.create_task(queue_worker(application))
    bot_info = await application.bot.get_me()
    logger.info(
        f"Bot started: @{bot_info.username} | "
        f"Target chat: {TARGET_CHAT_ID or 'ALL'} | "
        f"Delay: {MIN_DELAY}–{MAX_DELAY}s | "
        f"Skip bots: {SKIP_BOT_ACCOUNTS} | "
        f"Owner ID: {OWNER_ID or 'NOT SET'}"
    )


async def post_shutdown(application: Application) -> None:
    logger.info(
        f"Bot shutting down. Final stats (this run) → "
        f"Received: {stats['received']} | "
        f"Approved: {stats['approved']} | "
        f"Errors: {stats['errors']}"
    )


# ─────────────────────────────────────────────
#  MAIN
# ─────────────────────────────────────────────

def main() -> None:
    if BOT_TOKEN == "YOUR_BOT_TOKEN_HERE":
        logger.error(
            "❌ BOT_TOKEN is not set! Set the BOT_TOKEN environment variable."
        )
        sys.exit(1)

    if OWNER_ID == 0:
        logger.warning(
            "⚠️ OWNER_ID is not set — /setdelay, /stats, /linkstats, /dailystats, "
            "/queuesize and /status will be locked until you set it."
        )

    db_init()

    logger.info("Initialising bot…")

    app = (
        Application.builder()
        .token(BOT_TOKEN)
        .post_init(post_init)
        .post_shutdown(post_shutdown)
        .build()
    )

    # Register handlers
    app.add_handler(ChatJoinRequestHandler(handle_join_request))
    app.add_handler(ChatMemberHandler(handle_chat_member_update, ChatMemberHandler.CHAT_MEMBER))
    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("status", cmd_status))
    app.add_handler(CommandHandler("setdelay", cmd_setdelay))
    app.add_handler(CommandHandler("queuesize", cmd_queuesize))
    app.add_handler(CommandHandler("stats", cmd_stats))
    app.add_handler(CommandHandler("linkstats", cmd_linkstats))
    app.add_handler(CommandHandler("dailystats", cmd_dailystats))

    logger.info("Starting polling…")
    app.run_polling(
        allowed_updates=["chat_join_request", "message", "chat_member"],
        drop_pending_updates=False,   # ignore any requests that piled up while bot was offline
    )


if __name__ == "__main__":
    main()
