import os
import re
import json
import time
import asyncio
import logging
from aiohttp import web
from telethon import TelegramClient
from telethon.errors import FloodWaitError, ChatForwardsRestrictedError
from telegram import (
    Update,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    ReplyKeyboardMarkup,
    KeyboardButton,
)
from telegram.error import RetryAfter, BadRequest
from telegram.ext import (
    ApplicationBuilder,
    CommandHandler,
    MessageHandler,
    CallbackQueryHandler,
    filters,
    ContextTypes,
)

logging.basicConfig(
    format="%(asctime)s - %(levelname)s - %(message)s",
    level=logging.INFO
)
logger = logging.getLogger(__name__)

logging.getLogger("telethon").setLevel(logging.WARNING)
logging.getLogger("httpx").setLevel(logging.WARNING)

# ================= CONFIGURATION =================
# ================= CONFIGURATION =================

API_ID = "25399723"

API_HASH = "49bf6c6103c8eb427911362c6d5d5bf3"

BOT_TOKEN = "8144313852:AAEKwlZqY_OV7lvIGMR_iZUPS44GxGrKvh8"

TARGET_CHANNELS = [
    "@twitterpanu1",
    "@twitterpanu2",
    "@twitterpanu3",
    "@twitterpanu4",
]

ALLOWED_USER_IDS = {2007860433}

DELAY_BETWEEN_CHANNELS = 1.0
DELAY_BETWEEN_VIDEOS = 3.0
TELEGRAM_UPDATE_INTERVAL = 5.0
SAVED_MSG_SYNC_INTERVAL = 10
# =================================================

WORK_DIR = os.path.dirname(os.path.abspath(__file__))
SESSION_DIR = os.path.join(WORK_DIR, "TelegramBotSession")
os.makedirs(SESSION_DIR, exist_ok=True)

USER_SESSION_PATH = os.path.join(SESSION_DIR, "oumeics_user_forwarder")
DB_HEADER = "#FORWARDER_DB"

# Bottom Persistent Keyboard Buttons
BTN_START_ALL = "▶️ Start All (1-by-1)"
BTN_STOP = "🛑 Stop Task"
BTN_CHECK_ALL = "🔍 Check All"
BTN_REFRESH = "🔄 Refresh Menu"

MAIN_KEYBOARD = ReplyKeyboardMarkup(
    [
        [KeyboardButton(BTN_START_ALL), KeyboardButton(BTN_STOP)],
        [KeyboardButton(BTN_CHECK_ALL), KeyboardButton(BTN_REFRESH)],
    ],
    resize_keyboard=True,
    is_persistent=True
)

user_client = TelegramClient(
    USER_SESSION_PATH,
    API_ID,
    API_HASH,
    use_ipv6=False,
    connection_retries=10,
    retry_delay=2,
    timeout=30,
    flood_sleep_threshold=5
)

target_entities = {}
source_entity_cache = {}
channels_db: dict[str, dict] = {}
saved_record_msg_id: int | None = None

is_running = False
stop_requested = False
active_channel_key: str | None = None
tg_flood_until = 0.0
db_lock = asyncio.Lock()
web_runner = None


# ================= RENDER HEALTH-CHECK SERVER =================
async def health_check(request):
    return web.Response(text="OK - Forwarder Bot Running")


async def start_health_server():
    global web_runner
    app = web.Application()
    app.router.add_get("/", health_check)
    app.router.add_get("/health", health_check)
    web_runner = web.AppRunner(app)
    await web_runner.setup()
    port = int(os.environ.get("PORT", 10000))
    site = web.TCPSite(web_runner, "0.0.0.0", port)
    await site.start()
    logger.info(f"Health-check web server bound to 0.0.0.0:{port}")
# ==============================================================


def normalize_channel_ref(raw: str) -> tuple[str, str] | None:
    text = raw.strip()
    m = re.search(
        r"(?:https?://)?(?:www\.)?(?:t\.me|telegram\.me)/(\+[A-Za-z0-9_-]+|joinchat/[A-Za-z0-9_-]+|[A-Za-z0-9_]{4,})(?:/\d+)?",
        text
    )
    if m:
        slug = m.group(1)
        if slug.startswith("+") or slug.startswith("joinchat/"):
            ref = f"https://t.me/{slug}"
            key = slug.replace("joinchat/", "+")
            return key.lower(), ref
        ref = f"@{slug}"
        return slug.lower(), ref

    if text.startswith("@") and re.fullmatch(r"@[A-Za-z0-9_]{4,}", text):
        return text[1:].lower(), text

    return None


def format_saved_record() -> str:
    lines = [
        f"{DB_HEADER} (Do not delete — auto-updated by Forwarder Bot)",
        "📊 Channel Forwarding Checkpoints:"
    ]
    if not channels_db:
        lines.append("• No channels added yet.")
    else:
        for idx, (_, info) in enumerate(channels_db.items(), start=1):
            lines.append(f"{idx}. {info['ref']} ({info['title']}) → Last Post ID: {info['last_id']}")

    payload = json.dumps(channels_db, ensure_ascii=False, indent=2)
    lines.append(f"\n```json\n{payload}\n```")
    return "\n".join(lines)


async def load_db_from_saved_messages():
    global channels_db, saved_record_msg_id
    async with db_lock:
        async for msg in user_client.iter_messages("me", search=DB_HEADER, limit=10):
            if msg and msg.text and DB_HEADER in msg.text:
                saved_record_msg_id = msg.id
                m = re.search(r"```json\s*(\{.*?\})\s*```", msg.text, re.DOTALL)
                if m:
                    try:
                        channels_db = json.loads(m.group(1))
                        logger.info(f"Loaded {len(channels_db)} channels from Saved Messages (Msg ID {msg.id}).")
                        return
                    except json.JSONDecodeError as e:
                        logger.warning(f"Corrupted JSON in Saved Messages record: {e}")
                break

        sent = await user_client.send_message("me", format_saved_record())
        saved_record_msg_id = sent.id
        try:
            await user_client.pin_message("me", sent.id, notify=False)
        except Exception:
            pass
        logger.info(f"Created new Saved Messages record (Msg ID {sent.id}).")


async def sync_db_to_saved_messages():
    global saved_record_msg_id
    async with db_lock:
        text = format_saved_record()
        try:
            if saved_record_msg_id:
                await user_client.edit_message("me", saved_record_msg_id, text)
                return
        except Exception as e:
            logger.warning(f"Could not edit existing Saved Messages record, creating new: {e}")

        sent = await user_client.send_message("me", text)
        saved_record_msg_id = sent.id
        try:
            await user_client.pin_message("me", sent.id, notify=False)
        except Exception:
            pass


def build_channel_inline_keyboard() -> InlineKeyboardMarkup | None:
    """Only individual channel buttons remain inline; batch controls are in MAIN_KEYBOARD."""
    if not channels_db:
        return None

    rows = []
    row = []
    for key, info in channels_db.items():
        status_icon = "⏳" if (is_running and active_channel_key == key) else "📺"
        btn_label = f"{status_icon} {info['ref']} [ID:{info['last_id']}]"
        row.append(InlineKeyboardButton(btn_label, callback_data=f"run:{key}"))
        if len(row) == 2:
            rows.append(row)
            row = []
    if row:
        rows.append(row)

    return InlineKeyboardMarkup(rows)


def render_dashboard_text() -> str:
    if not channels_db:
        return (
            "📭 **No source channels added yet.**\n\n"
            "Send any public or private Telegram channel link (e.g., `https://t.me/channelname` or `@channelname`) "
            "and I will add it as an inline button and track its progress in your **Saved Messages**."
        )

    lines = [
        "🎛 **Channel Video Forwarder**",
        "Send a new channel link anytime to add it to the list.\n",
        "**Saved Checkpoints:**"
    ]
    for key, info in channels_db.items():
        running_tag = " *(Running...)*" if (is_running and active_channel_key == key) else ""
        lines.append(f"• `{info['ref']}` — Last Post ID: `{info['last_id']}`{running_tag}")

    return "\n".join(lines)


async def safe_reply(update: Update, text: str, reply_markup=None):
    for attempt in range(3):
        try:
            return await update.effective_message.reply_text(
                text,
                parse_mode="Markdown",
                reply_markup=reply_markup,
                read_timeout=25,
                write_timeout=25,
                connect_timeout=25
            )
        except RetryAfter as ra:
            await asyncio.sleep(ra.retry_after + 1)
        except Exception as e:
            logger.warning(f"[Reply retry {attempt + 1}/3] {e}")
            await asyncio.sleep(2)
    return None


async def safe_edit(status_msg, text: str, reply_markup=None):
    global tg_flood_until
    if status_msg is None or time.time() < tg_flood_until:
        return
    try:
        await status_msg.edit_text(
            text,
            parse_mode="Markdown",
            reply_markup=reply_markup,
            read_timeout=15,
            write_timeout=15,
            connect_timeout=15
        )
    except RetryAfter as ra:
        tg_flood_until = time.time() + ra.retry_after + 2
    except (BadRequest, Exception):
        pass


async def safe_delete(msg):
    if msg is None:
        return
    try:
        await msg.delete()
    except Exception:
        pass


async def resolve_target_entities():
    if not user_client.is_connected():
        await user_client.connect()
    for ch in TARGET_CHANNELS:
        if ch not in target_entities:
            target_entities[ch] = await user_client.get_entity(ch)
            logger.info(f"Resolved target channel: {ch}")


async def get_source_entity(key: str, ref: str):
    if key in source_entity_cache:
        return source_entity_cache[key]
    ent = await user_client.get_entity(ref)
    source_entity_cache[key] = ent
    return ent


async def scan_channel_new_posts(key: str) -> tuple[int, int, float]:
    info = channels_db[key]
    ent = await get_source_entity(key, info["ref"])
    last_id = int(info.get("last_id", 0))

    total_videos = 0
    new_videos = 0
    async for msg in user_client.iter_messages(ent):
        if msg and msg.video:
            total_videos += 1
            if msg.id > last_id:
                new_videos += 1

    pct = (new_videos / total_videos * 100.0) if total_videos > 0 else 0.0
    return new_videos, total_videos, pct


async def send_video_without_tag(target_entity, channel_name: str, msg) -> bool:
    for attempt in range(3):
        try:
            await asyncio.wait_for(
                user_client.send_file(
                    entity=target_entity,
                    file=msg.media,
                    caption="",
                    supports_streaming=True,
                    force_document=False
                ),
                timeout=45.0
            )
            return True
        except ChatForwardsRestrictedError:
            raise
        except FloodWaitError as fw:
            wait_time = fw.seconds + 5
            logger.warning(f"[FloodWait on {channel_name}] Sleeping {wait_time}s...")
            await asyncio.sleep(wait_time)
        except (asyncio.TimeoutError, TimeoutError, ConnectionError) as net_err:
            logger.warning(f"[Retry {attempt + 1}/3 for {channel_name}] {net_err}")
            await asyncio.sleep(2)
        except Exception as err:
            logger.error(f"[Failed sending to {channel_name}] Msg ID {msg.id}: {err}")
            return False
    return False


async def process_single_channel(chat_id: int, bot, key: str, status_msg) -> bool:
    global active_channel_key
    active_channel_key = key
    info = channels_db[key]
    ref = info["ref"]
    last_id = int(info.get("last_id", 0))

    try:
        await resolve_target_entities()
        src_ent = await get_source_entity(key, ref)

        await safe_edit(
            status_msg,
            f"🔍 **Scanning** `{ref}` for new video posts after Post ID `{last_id}`..."
        )

        new_videos, total_videos, new_pct = await scan_channel_new_posts(key)

        if new_videos == 0:
            await bot.send_message(
                chat_id=chat_id,
                text=f"✅ `{ref}` is already up to date (`0` new posts, `0.0%`). Last Post ID: `{last_id}`.",
                parse_mode="Markdown",
                reply_markup=MAIN_KEYBOARD
            )
            return True

        await bot.send_message(
            chat_id=chat_id,
            text=(
                f"📢 **New Posts Found in `{ref}`!**\n"
                f"• **New Video Posts:** `{new_videos}` / `{total_videos}` (**{new_pct:.1f}%** new)\n"
                f"• **Starting From Post ID:** `{last_id}`\n"
                f"▶️ Started copying them now..."
            ),
            parse_mode="Markdown",
            reply_markup=MAIN_KEYBOARD
        )

        processed = 0
        failed_sends = 0
        last_ui_update = 0.0

        async for msg in user_client.iter_messages(src_ent, min_id=last_id, reverse=True):
            if stop_requested:
                await sync_db_to_saved_messages()
                return False

            if not msg or not msg.video:
                continue

            processed += 1
            all_ok = True

            for ch_name in TARGET_CHANNELS:
                if stop_requested:
                    all_ok = False
                    break

                try:
                    ok = await send_video_without_tag(target_entities[ch_name], ch_name, msg)
                    if not ok:
                        failed_sends += 1
                        all_ok = False
                except ChatForwardsRestrictedError:
                    await bot.send_message(
                        chat_id=chat_id,
                        text=f"❌ **Aborted `{ref}`:** 'Restrict Saving Content' is enabled on this channel.",
                        parse_mode="Markdown",
                        reply_markup=MAIN_KEYBOARD
                    )
                    return False

                await asyncio.sleep(DELAY_BETWEEN_CHANNELS)

            if all_ok and not stop_requested:
                channels_db[key]["last_id"] = msg.id
                if processed % SAVED_MSG_SYNC_INTERVAL == 0:
                    await sync_db_to_saved_messages()

            now = time.time()
            if now - last_ui_update >= TELEGRAM_UPDATE_INTERVAL:
                last_ui_update = now
                pct_done = (processed / new_videos) * 100.0
                await safe_edit(
                    status_msg,
                    f"📤 **Copying from `{ref}`**\n\n"
                    f"• **Progress:** `{processed} / {new_videos}` ({pct_done:.1f}%)\n"
                    f"• **Current Post ID:** `{msg.id}`\n"
                    f"• **Failed Posts:** `{failed_sends}`"
                )

            await asyncio.sleep(DELAY_BETWEEN_VIDEOS)

        await sync_db_to_saved_messages()

        final_id = channels_db[key]["last_id"]
        await bot.send_message(
            chat_id=chat_id,
            text=(
                f"🎉 **Chat `{ref}` has been done!**\n"
                f"• **Copied:** `{processed} / {new_videos}` videos\n"
                f"• **Updated Saved Messages Record:** Last Post ID `{final_id}`"
            ),
            parse_mode="Markdown",
            reply_markup=MAIN_KEYBOARD
        )
        return True

    except Exception as err:
        logger.error(f"Error processing {ref}: {err}")
        await sync_db_to_saved_messages()
        await bot.send_message(
            chat_id=chat_id,
            text=f"❌ **Error on `{ref}`:** `{err}`",
            parse_mode="Markdown",
            reply_markup=MAIN_KEYBOARD
        )
        return False
    finally:
        active_channel_key = None


async def run_channels_queue(chat_id: int, bot, keys_to_run: list[str]):
    global is_running, stop_requested
    status_msg = await bot.send_message(
        chat_id=chat_id,
        text="⏳ Initializing forwarding task...",
        parse_mode="Markdown"
    )

    try:
        for idx, key in enumerate(keys_to_run):
            if stop_requested:
                break
            if key not in channels_db:
                continue

            if len(keys_to_run) > 1:
                await safe_edit(
                    status_msg,
                    f"📋 **Queue ({idx + 1}/{len(keys_to_run)}):** Preparing `{channels_db[key]['ref']}`..."
                )

            await process_single_channel(chat_id, bot, key, status_msg)

        await safe_delete(status_msg)

        if stop_requested:
            await bot.send_message(
                chat_id=chat_id,
                text="🛑 **Task stopped.** Saved Messages record has been updated.",
                parse_mode="Markdown",
                reply_markup=MAIN_KEYBOARD
            )

        await bot.send_message(
            chat_id=chat_id,
            text=render_dashboard_text(),
            parse_mode="Markdown",
            reply_markup=build_channel_inline_keyboard()
        )
    finally:
        is_running = False
        stop_requested = False


async def run_check_all_task(chat_id: int, bot):
    status_msg = await bot.send_message(
        chat_id=chat_id,
        text="🔍 **Checking all saved channels for new posts...**",
        parse_mode="Markdown"
    )

    report_lines = ["📊 **Channel Scan Report (% New Posts)**\n"]
    keys_snapshot = list(channels_db.keys())

    for key in keys_snapshot:
        info = channels_db.get(key)
        if not info:
            continue
        try:
            new_v, total_v, new_pct = await scan_channel_new_posts(key)
            report_lines.append(
                f"• `{info['ref']}`: **{new_pct:.1f}% new** (`{new_v}` new / `{total_v}` total) — Saved ID: `{info['last_id']}`"
            )
        except Exception as e:
            report_lines.append(f"• `{info['ref']}`: ⚠️ Error checking (`{e}`)")

    await safe_edit(
        status_msg,
        "\n".join(report_lines),
        reply_markup=build_channel_inline_keyboard()
    )


async def send_dashboard_with_keyboard(update: Update, intro_text: str | None = None):
    """Ensures the bottom reply keyboard is attached and sends the inline channel dashboard."""
    if intro_text:
        await safe_reply(update, intro_text, reply_markup=MAIN_KEYBOARD)
    else:
        await safe_reply(update, "⌨️ Controls ready.", reply_markup=MAIN_KEYBOARD)

    await safe_reply(
        update,
        render_dashboard_text(),
        reply_markup=build_channel_inline_keyboard()
    )


async def handle_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    if user_id not in ALLOWED_USER_IDS:
        await safe_reply(update, f"Unauthorized user.\nYour Telegram ID is: `{user_id}`")
        return

    await load_db_from_saved_messages()
    await send_dashboard_with_keyboard(update)


async def handle_start_all_btn(update: Update, context: ContextTypes.DEFAULT_TYPE):
    global is_running, stop_requested
    if update.effective_user.id not in ALLOWED_USER_IDS:
        return

    await safe_delete(update.message)
    if is_running:
        await safe_reply(update, "⏳ A forwarding task is already running! Tap **🛑 Stop Task** first.", reply_markup=MAIN_KEYBOARD)
        return
    if not channels_db:
        await safe_reply(update, "📭 No channels added yet. Send a channel link first.", reply_markup=MAIN_KEYBOARD)
        return

    is_running = True
    stop_requested = False
    keys = list(channels_db.keys())
    asyncio.create_task(run_channels_queue(update.effective_chat.id, context.bot, keys))


async def handle_stop_btn(update: Update, context: ContextTypes.DEFAULT_TYPE):
    global stop_requested
    if update.effective_user.id not in ALLOWED_USER_IDS:
        return

    await safe_delete(update.message)
    if is_running:
        stop_requested = True
        await safe_reply(update, "🛑 Stopping safely after the current video finishes...", reply_markup=MAIN_KEYBOARD)
    else:
        await safe_reply(update, "Idle — no active forwarding task.", reply_markup=MAIN_KEYBOARD)


async def handle_check_all_btn(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in ALLOWED_USER_IDS:
        return

    await safe_delete(update.message)
    if not channels_db:
        await safe_reply(update, "📭 No channels added yet. Send a channel link first.", reply_markup=MAIN_KEYBOARD)
        return

    asyncio.create_task(run_check_all_task(update.effective_chat.id, context.bot))


async def handle_refresh_btn(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in ALLOWED_USER_IDS:
        return

    await safe_delete(update.message)
    await load_db_from_saved_messages()
    await send_dashboard_with_keyboard(update, "🔄 Menu refreshed from Saved Messages.")


async def handle_channel_link_input(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    if user_id not in ALLOWED_USER_IDS:
        return

    parsed = normalize_channel_ref(update.message.text)
    if not parsed:
        await safe_reply(
            update,
            "⚠️ Please send a valid channel link (e.g., `https://t.me/channelname`) or `@username`.",
            reply_markup=MAIN_KEYBOARD
        )
        return

    key, clean_ref = parsed

    if key in channels_db:
        await safe_reply(
            update,
            f"ℹ️ `{clean_ref}` is already in your list (Last Post ID: `{channels_db[key]['last_id']}`).",
            reply_markup=MAIN_KEYBOARD
        )
        return

    try:
        ent = await get_source_entity(key, clean_ref)
        title = getattr(ent, "title", clean_ref)
        username = getattr(ent, "username", None)
        display_ref = f"@{username}" if username else clean_ref

        channels_db[key] = {
            "ref": display_ref,
            "title": title,
            "last_id": 0
        }
        await sync_db_to_saved_messages()

        await safe_reply(
            update,
            f"✅ **Added `{display_ref}` ({title})** to Saved Messages.",
            reply_markup=MAIN_KEYBOARD
        )
        await safe_reply(
            update,
            render_dashboard_text(),
            reply_markup=build_channel_inline_keyboard()
        )
    except Exception as e:
        await safe_reply(
            update,
            f"❌ Could not access `{clean_ref}`. Make sure your user account has joined this channel.\n`{e}`",
            reply_markup=MAIN_KEYBOARD
        )


async def handle_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    global is_running, stop_requested
    query = update.callback_query
    user_id = query.from_user.id

    if user_id not in ALLOWED_USER_IDS:
        await query.answer("Unauthorized", show_alert=True)
        return

    data = query.data
    chat_id = query.message.chat_id

    if data.startswith("run:"):
        key = data.split(":", 1)[1]
        if key not in channels_db:
            await query.answer("Channel not found. Send Refresh Menu.", show_alert=True)
            return

        if is_running:
            await query.answer("A forwarding task is already running! Stop it first.", show_alert=True)
            return

        is_running = True
        stop_requested = False
        await query.answer(f"Starting {channels_db[key]['ref']}...")
        await safe_edit(
            query.message,
            render_dashboard_text(),
            reply_markup=build_channel_inline_keyboard()
        )
        asyncio.create_task(run_channels_queue(chat_id, context.bot, [key]))


async def post_init(application):
    await start_health_server()
    await user_client.connect()
    if not await user_client.is_user_authorized():
        raise RuntimeError(
            "Telethon session is not authorized! Upload your pre-logged-in "
            "'TelegramBotSession/oumeics_user_forwarder.session' file to the repo."
        )

    await resolve_target_entities()
    await load_db_from_saved_messages()
    print(f"User client ready! Loaded {len(channels_db)} channels from Saved Messages.")


async def post_shutdown(application):
    if user_client.is_connected():
        await user_client.disconnect()
    if web_runner:
        await web_runner.cleanup()


def main():
    print("Initializing Dynamic User + Bot Controller...")
    app = (
        ApplicationBuilder()
        .token(BOT_TOKEN)
        .connect_timeout(30.0)
        .read_timeout(30.0)
        .write_timeout(30.0)
        .pool_timeout(30.0)
        .post_init(post_init)
        .post_shutdown(post_shutdown)
        .build()
    )
    app.add_handler(CommandHandler("start", handle_start))
    app.add_handler(MessageHandler(filters.TEXT & filters.Regex(f"^{re.escape(BTN_START_ALL)}$"), handle_start_all_btn))
    app.add_handler(MessageHandler(filters.TEXT & filters.Regex(f"^{re.escape(BTN_STOP)}$"), handle_stop_btn))
    app.add_handler(MessageHandler(filters.TEXT & filters.Regex(f"^{re.escape(BTN_CHECK_ALL)}$"), handle_check_all_btn))
    app.add_handler(MessageHandler(filters.TEXT & filters.Regex(f"^{re.escape(BTN_REFRESH)}$"), handle_refresh_btn))
    app.add_handler(CallbackQueryHandler(handle_callback))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_channel_link_input))
    app.run_polling()


if __name__ == "__main__":
    main()
