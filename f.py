import os
import time
import asyncio
import logging
from telethon import TelegramClient
from telethon.errors import FloodWaitError, ChatForwardsRestrictedError
from telegram import Update, ReplyKeyboardMarkup, KeyboardButton
from telegram.error import RetryAfter, BadRequest
from telegram.ext import (
    ApplicationBuilder,
    CommandHandler,
    MessageHandler,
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
API_ID = 25399723
API_HASH = "49bf6c6103c8eb427911362c6d5d5bf3"
BOT_TOKEN = "8144313852:AAEKwlZqY_OV7lvIGMR_iZUPS44GxGrKvh8"

SOURCE_CHANNEL = "https://t.me/oumeics"
TARGET_CHANNELS = [
    "@twitterpanu1",
    "@twitterpanu2",
    "@twitterpanu3",
    "@twitterpanu4",
]

ALLOWED_USER_IDS = {2007860433}

# Delay settings to minimize FloodWait on your user account
DELAY_BETWEEN_CHANNELS = 1.0     # Seconds between posting to each of the 4 channels
DELAY_BETWEEN_VIDEOS = 3.0       # Seconds after finishing all 4 channels for one video
TELEGRAM_UPDATE_INTERVAL = 5.0   # Live progress card edit interval in seconds
# =================================================

WORK_DIR = os.path.dirname(os.path.abspath(__file__))
SESSION_DIR = os.path.join(os.environ.get("LOCALAPPDATA", WORK_DIR), "TelegramBotSession")
os.makedirs(SESSION_DIR, exist_ok=True)

USER_SESSION_PATH = os.path.join(SESSION_DIR, "oumeics_user_forwarder")
CHECKPOINT_FILE = os.path.join(WORK_DIR, "last_forwarded_id.txt")

START_BTN_TEXT = "🚀 Start / Resume"
STOP_BTN_TEXT = "🛑 Stop"
RESET_BTN_TEXT = "🔄 Reset Progress"

MAIN_KEYBOARD = ReplyKeyboardMarkup(
    [
        [KeyboardButton(START_BTN_TEXT), KeyboardButton(STOP_BTN_TEXT)],
        [KeyboardButton(RESET_BTN_TEXT)]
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

source_entity = None
target_entities = {}

is_running = False
stop_requested = False
tg_flood_until = 0.0


def load_last_id() -> int:
    if os.path.exists(CHECKPOINT_FILE):
        try:
            with open(CHECKPOINT_FILE, "r", encoding="utf-8") as f:
                val = f.read().strip()
                if val.isdigit():
                    return int(val)
        except Exception as e:
            logger.warning(f"Could not read checkpoint file: {e}")
    return 0


def save_last_id(msg_id: int):
    try:
        with open(CHECKPOINT_FILE, "w", encoding="utf-8") as f:
            f.write(str(msg_id))
    except Exception as e:
        logger.warning(f"Could not write checkpoint file: {e}")


async def safe_reply(update: Update, text: str):
    for attempt in range(3):
        try:
            return await update.message.reply_text(
                text,
                parse_mode="Markdown",
                reply_markup=MAIN_KEYBOARD,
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


async def safe_edit(status_msg, text: str):
    global tg_flood_until
    if status_msg is None or time.time() < tg_flood_until:
        return
    try:
        await status_msg.edit_text(
            text,
            parse_mode="Markdown",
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


async def resolve_all_entities():
    global source_entity, target_entities
    if not user_client.is_connected():
        await user_client.start()

    if source_entity is None:
        source_entity = await user_client.get_entity(SOURCE_CHANNEL)
        logger.info(f"Resolved source channel: {SOURCE_CHANNEL}")

    for ch in TARGET_CHANNELS:
        if ch not in target_entities:
            target_entities[ch] = await user_client.get_entity(ch)
            logger.info(f"Resolved target channel: {ch}")


async def send_video_without_tag(target_entity, channel_name: str, msg) -> bool:
    """Sends a server-side copy of the video without the 'Forwarded from' header or caption."""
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
            print(f"  [FloodWait on {channel_name}] Sleeping {wait_time}s...")
            await asyncio.sleep(wait_time)
        except (asyncio.TimeoutError, TimeoutError, ConnectionError) as net_err:
            logger.warning(f"[Retry {attempt + 1}/3 for {channel_name}] {net_err}")
            await asyncio.sleep(2)
        except Exception as err:
            logger.error(f"[Failed sending to {channel_name}] Msg ID {msg.id}: {err}")
            return False
    return False


async def forward_videos_task(update: Update):
    global is_running, stop_requested
    status_msg = None
    last_ui_update = 0.0
    processed_videos = 0
    failed_sends = 0

    try:
        await resolve_all_entities()
        last_id = load_last_id()

        resume_note = f" after Msg ID `{last_id}`" if last_id > 0 else " from the beginning"
        status_msg = await safe_reply(
            update,
            f"🔍 **Scanning** `{SOURCE_CHANNEL}` for videos{resume_note}..."
        )

        # Count remaining videos from checkpoint onward
        total_videos = 0
        async for msg in user_client.iter_messages(source_entity, min_id=last_id):
            if msg and msg.video:
                total_videos += 1

        if total_videos == 0:
            await safe_edit(
                status_msg,
                f"✅ **Up to date!** No new videos found in `{SOURCE_CHANNEL}` after Msg ID `{last_id}`."
            )
            return

        print(f"\nFound {total_videos} videos to process (min_id={last_id}). Starting tag-free & caption-free copy...")

        # Iterate oldest-to-newest starting after last_id
        async for msg in user_client.iter_messages(source_entity, min_id=last_id, reverse=True):
            if stop_requested:
                print("\n[Stopped by user]")
                break

            if not msg or not msg.video:
                continue

            processed_videos += 1
            print(f"[{processed_videos}/{total_videos}] Copying Video Msg ID: {msg.id}")

            all_ok = True
            for ch_name in TARGET_CHANNELS:
                if stop_requested:
                    all_ok = False
                    break

                target_ent = target_entities[ch_name]
                try:
                    ok = await send_video_without_tag(target_ent, ch_name, msg)
                    if ok:
                        print(f"  -> Sent cleanly to {ch_name}")
                    else:
                        failed_sends += 1
                        all_ok = False
                except ChatForwardsRestrictedError:
                    await safe_edit(
                        status_msg,
                        f"❌ **Aborted:** `{SOURCE_CHANNEL}` has 'Restrict Saving Content' enabled. Telegram blocks copying media from this channel."
                    )
                    return

                await asyncio.sleep(DELAY_BETWEEN_CHANNELS)

            # Save checkpoint once all 4 channels receive the video
            if all_ok and not stop_requested:
                save_last_id(msg.id)

            now = time.time()
            if now - last_ui_update >= TELEGRAM_UPDATE_INTERVAL:
                last_ui_update = now
                pct = (processed_videos / total_videos) * 100
                await safe_edit(
                    status_msg,
                    f"📤 **Copying Videos (No Tag / No Caption)**\n\n"
                    f"• **Source:** `{SOURCE_CHANNEL}`\n"
                    f"• **Progress:** `{processed_videos} / {total_videos}` ({pct:.1f}%)\n"
                    f"• **Saved Checkpoint ID:** `{msg.id}`\n"
                    f"• **Failed Posts:** `{failed_sends}`"
                )

            await asyncio.sleep(DELAY_BETWEEN_VIDEOS)

        await safe_delete(status_msg)
        state_label = "Stopped" if stop_requested else "Completed"
        saved_checkpoint = load_last_id()
        await safe_reply(
            update,
            f"✅ **{state_label}!**\n"
            f"• **Processed:** `{processed_videos} / {total_videos}` videos\n"
            f"• **Last Checkpoint ID:** `{saved_checkpoint}`"
        )

    except Exception as err:
        logger.error(f"Task error: {err}")
        await safe_delete(status_msg)
        await safe_reply(update, f"❌ **Error:** `{err}`")
    finally:
        is_running = False
        stop_requested = False


async def handle_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    global is_running, stop_requested
    user_id = update.effective_user.id

    if user_id not in ALLOWED_USER_IDS:
        await safe_reply(update, f"Unauthorized user.\nYour Telegram ID is: `{user_id}`")
        return

    await safe_delete(update.message)

    if is_running:
        await safe_reply(update, "⏳ Task is already running. Press **🛑 Stop** to pause.")
        return

    is_running = True
    stop_requested = False
    asyncio.create_task(forward_videos_task(update))


async def handle_stop(update: Update, context: ContextTypes.DEFAULT_TYPE):
    global stop_requested
    if update.effective_user.id not in ALLOWED_USER_IDS:
        return

    await safe_delete(update.message)
    if is_running:
        stop_requested = True
        await safe_reply(update, "🛑 Stopping safely after the current video finishes...")
    else:
        await safe_reply(update, "Idle — no active forwarding task.")


async def handle_reset(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in ALLOWED_USER_IDS:
        return

    await safe_delete(update.message)
    if is_running:
        await safe_reply(update, "⚠️ Stop the active task first before resetting progress.")
        return

    save_last_id(0)
    await safe_reply(update, "🔄 Checkpoint reset to `0`. Next run will start from the oldest video.")


async def post_init(application):
    await user_client.start()
    await resolve_all_entities()
    print(f"User client ready! Resolved {SOURCE_CHANNEL} -> {TARGET_CHANNELS}")


async def post_shutdown(application):
    if user_client.is_connected():
        await user_client.disconnect()


def main():
    print("Initializing User + Bot Controller...")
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
    app.add_handler(MessageHandler(filters.TEXT & filters.Regex(f"^{START_BTN_TEXT}$"), handle_start))
    app.add_handler(MessageHandler(filters.TEXT & filters.Regex(f"^{STOP_BTN_TEXT}$"), handle_stop))
    app.add_handler(MessageHandler(filters.TEXT & filters.Regex(f"^{RESET_BTN_TEXT}$"), handle_reset))
    app.run_polling()


if __name__ == "__main__":
    main()