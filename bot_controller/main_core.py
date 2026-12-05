import asyncio
import hashlib
import html
import json
import logging
import os
import random
import re
import secrets
import uuid
from contextlib import suppress
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from typing import Optional

import asyncpg
from aiogram import BaseMiddleware, Bot, Dispatcher, F
from aiogram.dispatcher.event.bases import SkipHandler
from aiogram.enums import ContentType
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter
from aiogram.filters import Command, CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.base import DefaultKeyBuilder, StorageKey
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import (
    BotCommandScopeChat,
    BotCommandScopeDefault,
    CallbackQuery,
    ChatMemberUpdated,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    KeyboardButton,
    Message,
    MessageEntity,
    ReplyKeyboardMarkup,
    WebAppInfo,
)
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from zoneinfo import ZoneInfo

try:
    from bot_controller.userbot_tasks_queue import create_userbot_task as insert_userbot_task
    from bot_controller.userbot_tasks_queue import invalidate_column_cache
    from bot_controller.tenant_mirror_handlers import build_tenant_mirror_dispatcher
except ImportError:  # noqa: WPS433 — fallback if not run as package
    from userbot_tasks_queue import create_userbot_task as insert_userbot_task
    from userbot_tasks_queue import invalidate_column_cache
    from tenant_mirror_handlers import build_tenant_mirror_dispatcher


def _get_env_str(name: str, default: str = "") -> str:
    return (os.getenv(name, default) or "").strip()


def _get_env_int(name: str, default: int = 0) -> int:
    raw = _get_env_str(name, str(default))
    try:
        return int(raw)
    except ValueError:
        return default


def parse_int_env(name: str, default: int | None = None) -> int | None:
    v = os.getenv(name)
    if v is None or v.strip() == "":
        return default
    try:
        return int(v)
    except ValueError:
        return default


def _get_on_off(name: str, default: str = "off") -> bool:
    return _get_env_str(name, default).lower() == "on"


BOT_TOKEN = _get_env_str("BOT_TOKEN")
DATABASE_URL = _get_env_str("DATABASE_URL")
DELIVERY_MODE = _get_env_str("DELIVERY_MODE", "bot").lower() or "bot"
STORAGE_CHAT_ID = parse_int_env("STORAGE_CHAT_ID")
TZ_NAME = _get_env_str("TZ", "Europe/Berlin")
ADMIN_NOTIFICATIONS = _get_env_str("ADMIN_NOTIFICATIONS", "errors").lower() or "errors"
STORAGE_CHAT_META_KEY = "storage_chat_id"
LAST_STORAGE_MESSAGE_ID_META_KEY = "last_storage_message_id"
LAST_STORAGE_MESSAGE_IDS_META_KEY = "last_storage_message_ids"
LAST_STORAGE_CHAT_ID_META_KEY = "last_storage_chat_id"
LAST_STORAGE_ADMIN_MESSAGE_IDS_META_KEY = "last_storage_admin_message_ids"
LAST_STORAGE_ADMIN_CHAT_ID_META_KEY = "last_storage_admin_chat_id"
STORAGE_PANEL_MESSAGE_ID_META_KEY = "storage_panel_message_id"
STORAGE_PANEL_CHAT_ID_META_KEY = "storage_panel_chat_id"
MEDIA_GROUP_BUFFER_TIMEOUT_SECONDS = max(0.5, float(_get_env_str("MEDIA_GROUP_BUFFER_TIMEOUT_SECONDS", "1.5")))
STORAGE_KEEP_LAST_POSTS = max(1, _get_env_int("STORAGE_KEEP_LAST_POSTS", 1))
STORAGE_CLEANUP_EVERY_SECONDS = max(60, _get_env_int("STORAGE_CLEANUP_EVERY_SECONDS", 600))
STORAGE_CAPTION_SAFE_LIMIT = max(1, _get_env_int("STORAGE_CAPTION_SAFE_LIMIT", 930))


def _normalize_username(value: str) -> str:
    return value.strip().lstrip("@")


SELLER_USERNAME = _normalize_username(_get_env_str("SELLER_USERNAME", ""))
CONFIGURED_BOT_USERNAME = _normalize_username(_get_env_str("BOT_USERNAME", ""))
SUPPORT_PAYLOAD = "support"
CONTACT_PAYLOAD_PREFIX = "contact_"
CONTACT_CTA_TEXT = "✉️ Написать продавцу"
BUYER_CONTACT_BUTTON_TEXT = "✉️ Связаться с продавцом"
BUYER_CONTEST_BUTTON_TEXT = "🏆 Конкурс талантов"
CONTEST_SUBMIT_BUTTON_TEXT = "🎨 Предложить рисунок"
CONTEST_VOTE_BUTTON_TEXT = "🗳 Голосовать за рисунок"
CONTEST_RULES_BUTTON_TEXT = "📜 Правила"
CONTEST_BACK_BUTTON_TEXT = "⬅️ Назад"
CONTEST_ADMIN_MAIN_MENU_BUTTON_TEXT = "🏠 Главное меню"
CONTEST_ADMIN_TEST_WEBAPP_BUTTON_TEXT = "🧪 Тест Mini App"
CONTEST_REPLACE_BUTTON_TEXT = "🔁 Заменить рисунок"
CONTEST_CANCEL_BUTTON_TEXT = "❌ Отмена"
CONTEST_WEBAPP_URL = os.getenv("CONTEST_WEBAPP_URL", "").strip()
CONTEST_CHANNEL_ID = _get_env_str("CONTEST_CHANNEL_ID") or _get_env_str("CONTEST_VOTING_CHAT_ID")
CONTEST_ADMIN_BUTTON_TEXTS = {
    "📣 Текст объявления",
    "🚀 Запустить конкурс",
    "🖼 Заявки конкурса",
    CONTEST_ADMIN_TEST_WEBAPP_BUTTON_TEXT,
    "📊 Статус конкурса",
    CONTEST_ADMIN_MAIN_MENU_BUTTON_TEXT,
}
CONTEST_SYSTEM_BUTTON_TEXTS = frozenset({*CONTEST_ADMIN_BUTTON_TEXTS, CONTEST_BACK_BUTTON_TEXT})
BUYER_CONTACT_COOLDOWN_SECONDS = _get_env_int("BUYER_CONTACT_COOLDOWN_SECONDS", 60)
CONTACT_CTA_MODE = "off"
DEFAULT_BUYER_REPLY_PRE_TEXT = "Здравствуйте!"
DEFAULT_BUYER_REPLY_POST_TEXT = "Спасибо! Ваше сообщение отправлено продавцу ✅"
WORKER_CONTACT_LINK_TEXT = "Написать продавцу"
DEFAULT_WORKER_CONTACT_BOT_USERNAME = "CoS_Spam_bot"
INVITE_CODE_SECRET = _get_env_str("INVITE_CODE_SECRET") or BOT_TOKEN
INVITE_CODE_TTL_MINUTES = max(5, _get_env_int("INVITE_CODE_TTL_MINUTES", 30))
TENANT_WORKSPACE_PREFIX = "tenant"

def parse_user_ids_csv(raw: str) -> list[int]:
    raw = (raw or "").strip()
    if not raw or raw == "0":
        return []
    result: list[int] = []
    for part in raw.split(","):
        part = part.strip()
        if not part:
            continue
        try:
            user_id = int(part)
        except ValueError:
            continue
        if user_id <= 0:
            continue
        result.append(user_id)
    return result


_admin_ids = parse_user_ids_csv(os.getenv("ADMIN_IDS", ""))

if not _admin_ids:
    legacy_admin_id = int(os.getenv("ADMIN_ID", "0") or "0")
    if legacy_admin_id > 0:
        _admin_ids = [legacy_admin_id]

ADMIN_IDS_LIST = _admin_ids
ADMIN_IDS = ADMIN_IDS_LIST
ADMIN_ID = ADMIN_IDS_LIST[0] if ADMIN_IDS_LIST else 0

CONTEST_TESTER_IDS_RAW = _get_env_str("CONTEST_TESTER_IDS", "")
CONTEST_TESTER_IDS_LIST = parse_user_ids_csv(CONTEST_TESTER_IDS_RAW)


if not BOT_TOKEN or ":" not in BOT_TOKEN:
    raise RuntimeError("BOT_TOKEN не задан или имеет неверный формат.")
if not ADMIN_IDS_LIST:
    raise RuntimeError("ADMIN_IDS/ADMIN_ID не задан(ы) или имеют неверное значение.")
if not DATABASE_URL:
    raise RuntimeError("DATABASE_URL не задан. Для Railway используйте PostgreSQL plugin.")
if not STORAGE_CHAT_ID:
    raise RuntimeError("STORAGE_CHAT_ID не задан или имеет неверное значение.")

TZ = ZoneInfo(TZ_NAME)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)
logger.info("Loaded %s admin ids: %s", len(ADMIN_IDS_LIST), ADMIN_IDS_LIST)
logger.info("STORAGE_CHAT_ID=%s", STORAGE_CHAT_ID)

class UpdateLoggingMiddleware(BaseMiddleware):
    async def __call__(self, handler, event, data):
        if isinstance(event, Message):
            fsm_ctx = data.get("state")
            fsm_state = await fsm_ctx.get_state() if isinstance(fsm_ctx, FSMContext) else None
            logger.info(
                "update message chat_id=%s from_user_id=%s text=%r message_thread_id=%s message_id=%s media_group_id=%s content_type=%s fsm_state=%s",
                event.chat.id,
                event.from_user.id if event.from_user else None,
                event.text,
                event.message_thread_id,
                event.message_id,
                event.media_group_id,
                event.content_type,
                fsm_state,
            )
        return await handler(event, data)


bot = Bot(BOT_TOKEN)


class ThreadAgnosticMemoryStorage(MemoryStorage):
    def __init__(self, *, key_builder: DefaultKeyBuilder | None = None) -> None:
        super().__init__()
        self.key_builder = key_builder or DefaultKeyBuilder()

    @staticmethod
    def _without_thread(key: StorageKey) -> StorageKey:
        if key.thread_id is None:
            return key
        return replace(key, thread_id=None)

    async def set_state(self, key: StorageKey, state: State | str | None = None) -> None:
        await super().set_state(self._without_thread(key), state)

    async def get_state(self, key: StorageKey) -> str | None:
        return await super().get_state(self._without_thread(key))

    async def set_data(self, key: StorageKey, data: dict) -> None:
        await super().set_data(self._without_thread(key), data)

    async def get_data(self, key: StorageKey) -> dict:
        return await super().get_data(self._without_thread(key))

    async def get_value(self, storage_key: StorageKey, dict_key: str, default=None):
        return await super().get_value(self._without_thread(storage_key), dict_key, default)


fsm_key_builder = DefaultKeyBuilder()
storage = ThreadAgnosticMemoryStorage(key_builder=fsm_key_builder)
dp = Dispatcher(storage=storage)
dp.message.middleware(UpdateLoggingMiddleware())
scheduler = AsyncIOScheduler(timezone=TZ)
BOT_USERNAME = ""
BOT_ID = 0
db_pool: Optional[asyncpg.Pool] = None
media_group_buffers: dict[str, dict] = {}
storage_admin_media_group_buffers: dict[str, dict] = {}
worker_template_media_group_buffers: dict[str, dict] = {}
userbot_tasks_schema_ready = False
userbot_tasks_schema_lock = asyncio.Lock()
userbot_tasks_columns_cache: Optional[set[str]] = None
broadcast_now_lock = asyncio.Lock()


GLOBAL_BROADCAST_COOLDOWN_SECONDS = _get_env_int("GLOBAL_BROADCAST_COOLDOWN_SECONDS", 600)
MIN_USER_MESSAGES_BETWEEN_POSTS = _get_env_int("MIN_USER_MESSAGES_BETWEEN_POSTS", 5)
BROADCAST_MAX_PER_DAY = _get_env_int("BROADCAST_MAX_PER_DAY", 20)
MIN_SECONDS_BETWEEN_CHATS = max(0.0, float(_get_env_str("MIN_SECONDS_BETWEEN_CHATS", "0.3")))
MAX_SECONDS_BETWEEN_CHATS = max(MIN_SECONDS_BETWEEN_CHATS, float(_get_env_str("MAX_SECONDS_BETWEEN_CHATS", "0.7")))


def _get_env_int_list(name: str) -> list[int]:
    raw = _get_env_str(name, "")
    if not raw:
        return []
    values: list[int] = []
    for part in raw.split(","):
        item = part.strip()
        if not item:
            continue
        values.append(int(item))
    return values


TARGET_CHAT_IDS = _get_env_int_list("TARGET_CHAT_IDS")
ANTI_DUPLICATE_HOURS = _get_env_int("ANTI_DUPLICATE_HOURS", 6)
QUIET_HOURS_START = _get_env_str("QUIET_HOURS_START", "")
QUIET_HOURS_END = _get_env_str("QUIET_HOURS_END", "")
MANUAL_CONFIRM_FIRST_BROADCAST = _get_env_str("MANUAL_CONFIRM_FIRST_BROADCAST", "false").lower() in {
    "1",
    "true",
    "yes",
    "on",
}
REPORT_ONLY_ON_ERRORS = _get_env_str("REPORT_ONLY_ON_ERRORS", "0").lower() in {
    "1",
    "true",
    "yes",
    "on",
}
QUIET_MODE = _get_env_str("QUIET_MODE", "0").lower() in {
    "1",
    "true",
    "yes",
    "on",
}
CREATE_POST_AUTO_QUEUE_USERBOT = _get_env_str("CREATE_POST_AUTO_QUEUE_USERBOT", "off").lower() in {
    "1",
    "true",
    "yes",
    "on",
}

if DELIVERY_MODE not in {"bot", "userbot"}:
    raise RuntimeError("DELIVERY_MODE должен быть 'bot' или 'userbot'.")


class AdminStates(StatesGroup):
    waiting_daily_time = State()
    waiting_weekly_time = State()
    waiting_edit_time = State()
    choosing_buyer_reply_variant = State()
    waiting_buyer_reply_pre_text = State()
    waiting_buyer_reply_post_text = State()
    waiting_autoreply_text = State()
    waiting_autoreply_offline_threshold = State()
    waiting_autoreply_cooldown = State()
    waiting_storage_post = State()
    waiting_contest_announcement = State()
    waiting_contest_rules = State()
    waiting_contest_reject_reason = State()


class SupportStates(StatesGroup):
    waiting_message = State()


class ContactStates(StatesGroup):
    waiting_message = State()


class ContestStates(StatesGroup):
    waiting_submission_media = State()
    waiting_replace_confirmation = State()


class TenantOnboardingStates(StatesGroup):
    waiting_worker_bot_token = State()
    waiting_telegram_api_hash = State()
    waiting_telegram_api_id = State()
    waiting_telethon_session = State()
    waiting_storage_chat_id = State()


def buyer_contact_keyboard() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(
        keyboard=[
            [KeyboardButton(text=BUYER_CONTACT_BUTTON_TEXT)],
            [KeyboardButton(text=BUYER_CONTEST_BUTTON_TEXT)],
        ],
        resize_keyboard=True,
    )


def contest_user_keyboard() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(
        keyboard=[
            [KeyboardButton(text=CONTEST_SUBMIT_BUTTON_TEXT)],
            [KeyboardButton(text=CONTEST_VOTE_BUTTON_TEXT)],
            [KeyboardButton(text=CONTEST_RULES_BUTTON_TEXT)],
            [KeyboardButton(text=CONTEST_BACK_BUTTON_TEXT)],
        ],
        resize_keyboard=True,
    )


def contest_replace_keyboard() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(
        keyboard=[
            [KeyboardButton(text=CONTEST_REPLACE_BUTTON_TEXT), KeyboardButton(text=CONTEST_CANCEL_BUTTON_TEXT)],
        ],
        resize_keyboard=True,
    )


def contest_admin_entry_keyboard(entry_id: int, owner_user_id: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="✅ Принять рисунок", callback_data=f"contest:approve:{entry_id}")],
            [InlineKeyboardButton(text="❌ Отклонить", callback_data=f"contest:reject:{entry_id}")],
            [InlineKeyboardButton(text="🗑 Удалить рисунок", callback_data=f"contest:delete:{entry_id}")],
            [InlineKeyboardButton(text="💬 Связаться с участником", url=f"tg://user?id={owner_user_id}")],
        ]
    )


def contest_admin_overview_keyboard(*, status: str, page: int, pages: int, entry_id: int | None, owner_user_id: int | None) -> InlineKeyboardMarkup:
    safe_page = max(1, page)
    safe_pages = max(1, pages)
    prev_page = safe_pages if safe_page <= 1 else safe_page - 1
    next_page = 1 if safe_page >= safe_pages else safe_page + 1

    rows: list[list[InlineKeyboardButton]] = [
        [
            InlineKeyboardButton(text="⏳ На модерации", callback_data="contest:ov:pending:1"),
            InlineKeyboardButton(text="✅ Одобренные", callback_data="contest:ov:approved:1"),
            InlineKeyboardButton(text="❌ Отклонённые", callback_data="contest:ov:rejected:1"),
        ],
        [
            InlineKeyboardButton(text="◀️", callback_data=f"contest:ov:{status}:{prev_page}"),
            InlineKeyboardButton(text=f"{safe_page} / {safe_pages}", callback_data="contest:ov:noop"),
            InlineKeyboardButton(text="▶️", callback_data=f"contest:ov:{status}:{next_page}"),
        ],
    ]

    if entry_id is not None and owner_user_id is not None:
        if status == "pending":
            rows.append(
                [
                    InlineKeyboardButton(text="✅ Принять", callback_data=f"contest:approve:{entry_id}"),
                    InlineKeyboardButton(text="❌ Отклонить", callback_data=f"contest:reject:{entry_id}"),
                ]
            )
        rows.append(
            [
                InlineKeyboardButton(text="💬 Связаться", url=f"tg://user?id={owner_user_id}"),
                InlineKeyboardButton(text="🗑 Удалить", callback_data=f"contest:delete:{entry_id}"),
            ]
        )

    rows.append([InlineKeyboardButton(text="🏠 Назад в конкурс", callback_data="contest:ov:back")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def buyer_contact_inline_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text=BUYER_CONTACT_BUTTON_TEXT, callback_data="contact:open")]
        ]
    )


def buyer_reply_variant_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="✍️ Изменить ДО", callback_data="buyer_reply:edit_pre")],
            [InlineKeyboardButton(text="✅ Изменить ПОСЛЕ", callback_data="buyer_reply:edit_post")],
        ]
    )


def is_buyer_contact_text(text: str | None) -> bool:
    normalized = (text or "").strip()
    if not normalized:
        return False
    if normalized == BUYER_CONTACT_BUTTON_TEXT:
        return True
    return normalized.startswith("✉️") and "Связаться" in normalized


CREATE_TABLES_SQL = [
    """
    CREATE TABLE IF NOT EXISTS chats (
        chat_id BIGINT PRIMARY KEY,
        disabled INTEGER NOT NULL DEFAULT 0,
        last_bot_post_msg_id BIGINT,
        user_messages_since_last_post INTEGER NOT NULL DEFAULT 0,
        last_error TEXT,
        last_success_post_at TEXT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS post (
        id INTEGER PRIMARY KEY,
        source_chat_id BIGINT,
        source_message_id BIGINT,
        storage_chat_id BIGINT,
        storage_message_ids BIGINT[] NOT NULL DEFAULT '{}',
        has_media INTEGER NOT NULL DEFAULT 0,
        media_group_id TEXT,
        contact_token TEXT UNIQUE,
        CONSTRAINT post_single_row CHECK (id = 1)
    )
    """,
    """
    INSERT INTO post (id, source_chat_id, source_message_id, storage_chat_id, storage_message_ids, has_media, media_group_id, contact_token)
    VALUES (1, NULL, NULL, NULL, '{}', 0, NULL, NULL)
    ON CONFLICT (id) DO NOTHING
    """,
    """
    CREATE TABLE IF NOT EXISTS meta (
        key TEXT PRIMARY KEY,
        value TEXT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS schedules (
        id BIGSERIAL PRIMARY KEY,
        schedule_type TEXT NOT NULL CHECK (schedule_type IN ('daily', 'hourly', 'weekly')),
        time_text TEXT,
        weekday INTEGER,
        enabled BOOLEAN NOT NULL DEFAULT TRUE,
        created_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS bot_settings (
        id INTEGER PRIMARY KEY,
        buyer_reply_storage_chat_id BIGINT,
        buyer_reply_message_id BIGINT,
        buyer_reply_pre_text TEXT,
        buyer_reply_post_text TEXT
    )
    """,
    """
    ALTER TABLE bot_settings
    ADD COLUMN IF NOT EXISTS buyer_reply_pre_text TEXT
    """,
    """
    ALTER TABLE bot_settings
    ADD COLUMN IF NOT EXISTS buyer_reply_post_text TEXT
    """,
    """
    ALTER TABLE bot_settings
    ADD COLUMN IF NOT EXISTS buyer_pre_source_chat_id BIGINT
    """,
    """
    ALTER TABLE bot_settings
    ADD COLUMN IF NOT EXISTS buyer_pre_source_message_id BIGINT
    """,
    """
    ALTER TABLE bot_settings
    ADD COLUMN IF NOT EXISTS buyer_post_source_chat_id BIGINT
    """,
    """
    ALTER TABLE bot_settings
    ADD COLUMN IF NOT EXISTS buyer_post_source_message_id BIGINT
    """,
    """
    INSERT INTO bot_settings (id)
    VALUES (1)
    ON CONFLICT (id) DO NOTHING
    """,
    """
    UPDATE bot_settings
    SET buyer_reply_pre_text = 'Здравствуйте!'
    WHERE buyer_reply_pre_text IS NULL OR btrim(buyer_reply_pre_text) = ''
    """,
    """
    UPDATE bot_settings
    SET buyer_reply_post_text = 'Спасибо! Ваше сообщение отправлено продавцу ✅'
    WHERE buyer_reply_post_text IS NULL
      AND buyer_reply_message_id IS NOT NULL
    """,
    """
    CREATE UNIQUE INDEX IF NOT EXISTS idx_schedules_unique
    ON schedules(schedule_type, COALESCE(time_text, ''), COALESCE(weekday, -1))
    """,
    """
    CREATE TABLE IF NOT EXISTS broadcast_attempts (
        id BIGSERIAL PRIMARY KEY,
        created_at TEXT NOT NULL,
        chat_id BIGINT,
        status TEXT NOT NULL,
        reason TEXT,
        error_text TEXT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS userbot_tasks (
      id BIGSERIAL PRIMARY KEY,
      created_at TIMESTAMP NOT NULL DEFAULT NOW(),
      run_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      status TEXT NOT NULL DEFAULT 'pending',
      attempts INT NOT NULL DEFAULT 0,
      last_error TEXT,
      storage_chat_id BIGINT NOT NULL,
      storage_message_id BIGINT,
      dedupe_key TEXT,
      storage_message_ids BIGINT[] NOT NULL DEFAULT '{}',
      target_chat_ids BIGINT[] NOT NULL DEFAULT '{}',
      sent_count INT NOT NULL DEFAULT 0,
      error_count INT NOT NULL DEFAULT 0,
      skipped_breakdown JSONB
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_userbot_tasks_pending
    ON userbot_tasks(status, run_at)
    """,
    """
    CREATE UNIQUE INDEX IF NOT EXISTS idx_userbot_tasks_dedupe_active
    ON userbot_tasks(dedupe_key)
    WHERE dedupe_key IS NOT NULL AND status IN ('pending', 'processing')
    """,
    """
    CREATE TABLE IF NOT EXISTS buyer_contact_cooldown (
        user_id BIGINT PRIMARY KEY,
        next_allowed_at TIMESTAMPTZ NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS buyer_state (
        user_id BIGINT PRIMARY KEY,
        awaiting_contact_button BOOLEAN NOT NULL DEFAULT FALSE,
        last_button_nudge_at TIMESTAMPTZ
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS worker_autoreply_settings (
        id INTEGER PRIMARY KEY DEFAULT 1,
        enabled BOOLEAN NOT NULL DEFAULT TRUE,
        reply_text TEXT NOT NULL DEFAULT 'Здравствуйте! Я технический аккаунт рассылки. Ответим вам позже.',
        template_source TEXT NOT NULL DEFAULT 'text',
        template_storage_chat_id BIGINT,
        template_storage_message_ids BIGINT[] DEFAULT '{}',
        trigger_mode TEXT NOT NULL DEFAULT 'both',
        offline_threshold_minutes INTEGER NOT NULL DEFAULT 60,
        cooldown_seconds INTEGER NOT NULL DEFAULT 3600,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        CONSTRAINT worker_autoreply_settings_single_row CHECK (id = 1)
    )
    """,
    """
    INSERT INTO worker_autoreply_settings (id)
    VALUES (1)
    ON CONFLICT (id) DO NOTHING
    """,
    """
    ALTER TABLE worker_autoreply_settings
    ADD COLUMN IF NOT EXISTS template_source TEXT NOT NULL DEFAULT 'text'
    """,
    """
    ALTER TABLE worker_autoreply_settings
    ADD COLUMN IF NOT EXISTS template_storage_chat_id BIGINT
    """,
    """
    ALTER TABLE worker_autoreply_settings
    ADD COLUMN IF NOT EXISTS template_storage_message_ids BIGINT[]
    """,
    """
    UPDATE worker_autoreply_settings
    SET template_storage_message_ids = '{}'
    WHERE template_storage_message_ids IS NULL
    """,
    """
    ALTER TABLE worker_autoreply_settings
    ALTER COLUMN template_storage_message_ids SET DEFAULT '{}'
    """,
    """
    ALTER TABLE worker_autoreply_settings
    ADD COLUMN IF NOT EXISTS template_updated_at TIMESTAMPTZ
    """,
    """
    CREATE TABLE IF NOT EXISTS worker_autoreply_contacts (
        user_id BIGINT PRIMARY KEY,
        first_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        last_replied_at TIMESTAMPTZ
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS worker_state (
        id INTEGER PRIMARY KEY DEFAULT 1,
        last_outgoing_at TIMESTAMPTZ
    )
    """,
    """
    INSERT INTO worker_state (id, last_outgoing_at)
    VALUES (1, NULL)
    ON CONFLICT (id) DO NOTHING
    """,
    """
    CREATE TABLE IF NOT EXISTS invite_codes (
        id BIGSERIAL PRIMARY KEY,
        code_hash TEXT NOT NULL UNIQUE,
        created_by_admin_id BIGINT NOT NULL,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        expires_at TIMESTAMPTZ NOT NULL,
        used_by_user_id BIGINT,
        used_at TIMESTAMPTZ
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_invite_codes_active
    ON invite_codes(expires_at)
    WHERE used_at IS NULL
    """,
    """
    CREATE TABLE IF NOT EXISTS tenant_profiles (
        id BIGSERIAL PRIMARY KEY,
        owner_user_id BIGINT NOT NULL UNIQUE,
        workspace_key TEXT NOT NULL UNIQUE,
        worker_bot_token TEXT NOT NULL,
        telegram_api_hash TEXT NOT NULL,
        telegram_api_id BIGINT NOT NULL,
        telethon_session TEXT NOT NULL,
        storage_chat_id BIGINT NOT NULL,
        tz_name TEXT NOT NULL DEFAULT 'Europe/Berlin',
        enabled BOOLEAN NOT NULL DEFAULT TRUE,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    ALTER TABLE tenant_profiles
    ADD COLUMN IF NOT EXISTS singleton_lock_key BIGINT
    """,
    """
    CREATE UNIQUE INDEX IF NOT EXISTS ux_tenant_profiles_singleton_lock_key
    ON tenant_profiles(singleton_lock_key)
    WHERE singleton_lock_key IS NOT NULL
    """,
    """
    ALTER TABLE userbot_tasks
    ADD COLUMN IF NOT EXISTS workspace_key TEXT NOT NULL DEFAULT 'main'
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_userbot_tasks_workspace_pending
    ON userbot_tasks(workspace_key, status, run_at)
    """,
    """
    ALTER TABLE tenant_profiles
    ADD COLUMN IF NOT EXISTS mirror_status TEXT NOT NULL DEFAULT 'pending'
    """,
    """
    ALTER TABLE tenant_profiles
    ADD COLUMN IF NOT EXISTS mirror_status_at TIMESTAMPTZ
    """,
    """
    ALTER TABLE tenant_profiles
    ADD COLUMN IF NOT EXISTS mirror_last_error TEXT
    """,
]

CONTEST_TABLES_SQL = [
    """
    CREATE TABLE IF NOT EXISTS contest_settings (
        id SMALLINT PRIMARY KEY DEFAULT 1,
        enabled BOOLEAN NOT NULL DEFAULT FALSE,
        visibility_mode TEXT NOT NULL DEFAULT 'participants',
        announcement_text TEXT,
        announcement_entities_json JSONB,
        rules_text TEXT,
        rules_entities_json JSONB,
        submission_open BOOLEAN NOT NULL DEFAULT FALSE,
        voting_open BOOLEAN NOT NULL DEFAULT FALSE,
        started_at TIMESTAMPTZ,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        CONSTRAINT contest_settings_single_row CHECK (id = 1),
        CONSTRAINT contest_settings_visibility_mode_check CHECK (visibility_mode IN ('admin_only', 'participants'))
    )
    """,
    """
    INSERT INTO contest_settings (id)
    VALUES (1)
    ON CONFLICT (id)
    DO UPDATE SET updated_at = contest_settings.updated_at
    """,
    """
    CREATE TABLE IF NOT EXISTS contest_users (
        user_id BIGINT PRIMARY KEY,
        username TEXT,
        username_last_seen TEXT,
        first_name TEXT,
        first_name_last_seen TEXT,
        last_name TEXT,
        last_name_last_seen TEXT,
        last_seen_at TIMESTAMPTZ,
        last_seen_chat_id BIGINT,
        last_seen_message_id BIGINT,
        started_bot BOOLEAN NOT NULL DEFAULT FALSE,
        is_admin BOOLEAN NOT NULL DEFAULT FALSE,
        started_at TIMESTAMPTZ,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS contest_entries (
        id BIGSERIAL PRIMARY KEY,
        owner_user_id BIGINT NOT NULL,
        owner_username_last_seen TEXT,
        owner_first_name_last_seen TEXT,
        owner_last_name_last_seen TEXT,
        telegram_file_id TEXT,
        caption TEXT,
        status TEXT NOT NULL DEFAULT 'pending',
        storage_chat_id BIGINT,
        storage_message_id BIGINT,
        storage_message_ids BIGINT[] NOT NULL DEFAULT '{}',
        reviewed_by_admin_id BIGINT,
        is_deleted BOOLEAN NOT NULL DEFAULT FALSE,
        deleted_at TIMESTAMPTZ,
        deleted_by_admin_id BIGINT,
        reject_reason TEXT,
        reviewed_at TIMESTAMPTZ,
        version INTEGER NOT NULL DEFAULT 1,
        is_replacement BOOLEAN NOT NULL DEFAULT FALSE,
        submitted_at TIMESTAMPTZ,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        CONSTRAINT contest_entries_status_check CHECK (
            status IN ('draft', 'pending', 'submitted', 'approved', 'rejected', 'published', 'archived')
        )
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_contest_entries_status_submitted_at
    ON contest_entries(status, submitted_at)
    """,
    """
    CREATE UNIQUE INDEX IF NOT EXISTS idx_contest_entries_owner_pending_unique
    ON contest_entries(owner_user_id)
    WHERE status = 'pending' AND COALESCE(is_deleted, FALSE) = FALSE
    """,
    """
    CREATE TABLE IF NOT EXISTS contest_votes (
        id BIGSERIAL PRIMARY KEY,
        voter_user_id BIGINT NOT NULL,
        entry_id BIGINT NOT NULL REFERENCES contest_entries(id) ON DELETE CASCADE,
        ip_hash TEXT,
        user_agent_hash TEXT,
        is_suspicious BOOLEAN NOT NULL DEFAULT FALSE,
        suspicion_reason TEXT,
        status TEXT NOT NULL DEFAULT 'active',
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        CONSTRAINT contest_votes_status_check CHECK (status IN ('active', 'invalidated_by_disqualification')),
        UNIQUE(voter_user_id, entry_id)
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_contest_votes_voter_user_id
    ON contest_votes(voter_user_id)
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_contest_votes_voter_status
    ON contest_votes(voter_user_id, status)
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_contest_votes_entry_id
    ON contest_votes(entry_id)
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_contest_votes_entry_status
    ON contest_votes(entry_id, status)
    """,
]

CONTEST_MIGRATIONS_SQL = [
    """
    ALTER TABLE contest_settings
    ALTER COLUMN id TYPE SMALLINT
    """,
    """
    ALTER TABLE contest_settings
    ALTER COLUMN id SET DEFAULT 1
    """,
    """
    ALTER TABLE contest_settings
    ALTER COLUMN visibility_mode SET DEFAULT 'participants'
    """,
    """
    UPDATE contest_settings
    SET visibility_mode = CASE
        WHEN LOWER(COALESCE(visibility_mode, '')) IN ('admin', 'admin_only') THEN 'admin_only'
        ELSE 'participants'
    END
    """,
    """
    ALTER TABLE contest_settings
    DROP CONSTRAINT IF EXISTS contest_settings_visibility_mode_check
    """,
    """
    ALTER TABLE contest_settings
    ADD CONSTRAINT contest_settings_visibility_mode_check CHECK (visibility_mode IN ('admin_only', 'participants'))
    """,
    """
    ALTER TABLE contest_settings
    ALTER COLUMN announcement_entities_json TYPE JSONB USING COALESCE(NULLIF(announcement_entities_json::TEXT, ''), 'null')::JSONB
    """,
    """
    ALTER TABLE contest_settings
    ALTER COLUMN rules_entities_json TYPE JSONB USING COALESCE(NULLIF(rules_entities_json::TEXT, ''), 'null')::JSONB
    """,
    """
    ALTER TABLE contest_entries
    ADD COLUMN IF NOT EXISTS owner_user_id BIGINT
    """,
    """
    ALTER TABLE contest_entries
    ADD COLUMN IF NOT EXISTS owner_username_last_seen TEXT
    """,
    """
    ALTER TABLE contest_entries
    ADD COLUMN IF NOT EXISTS owner_first_name_last_seen TEXT
    """,
    """
    ALTER TABLE contest_entries
    ADD COLUMN IF NOT EXISTS owner_last_name_last_seen TEXT
    """,
    """
    ALTER TABLE contest_entries
    ADD COLUMN IF NOT EXISTS telegram_file_id TEXT
    """,
    """
    ALTER TABLE contest_entries
    ADD COLUMN IF NOT EXISTS caption TEXT
    """,
    """
    DO $$
    BEGIN
        IF EXISTS (
            SELECT 1
            FROM information_schema.columns
            WHERE table_name = 'contest_entries' AND column_name = 'user_id'
        ) THEN
            UPDATE contest_entries
            SET owner_user_id = COALESCE(owner_user_id, user_id)
            WHERE owner_user_id IS NULL;
        END IF;
    END
    $$
    """,
    """
    DO $$
    BEGIN
        IF EXISTS (
            SELECT 1
            FROM information_schema.columns
            WHERE table_name = 'contest_entries' AND column_name = 'user_id'
        ) THEN
            UPDATE contest_entries e
            SET owner_username_last_seen = COALESCE(e.owner_username_last_seen, u.username_last_seen, u.username),
                owner_first_name_last_seen = COALESCE(e.owner_first_name_last_seen, u.first_name_last_seen, u.first_name),
                owner_last_name_last_seen = COALESCE(e.owner_last_name_last_seen, u.last_name_last_seen, u.last_name)
            FROM contest_users u
            WHERE u.user_id = COALESCE(e.owner_user_id, e.user_id);
        ELSE
            UPDATE contest_entries e
            SET owner_username_last_seen = COALESCE(e.owner_username_last_seen, u.username_last_seen, u.username),
                owner_first_name_last_seen = COALESCE(e.owner_first_name_last_seen, u.first_name_last_seen, u.first_name),
                owner_last_name_last_seen = COALESCE(e.owner_last_name_last_seen, u.last_name_last_seen, u.last_name)
            FROM contest_users u
            WHERE u.user_id = e.owner_user_id;
        END IF;
    END
    $$
    """,
    """
    DO $$
    BEGIN
        IF NOT EXISTS (
            SELECT 1
            FROM contest_entries
            WHERE owner_user_id IS NULL
        ) THEN
            ALTER TABLE contest_entries
            ALTER COLUMN owner_user_id SET NOT NULL;
        END IF;
    END
    $$
    """,
    """
    ALTER TABLE contest_entries
    DROP COLUMN IF EXISTS reviewer_user_id
    """,
    """
    ALTER TABLE contest_entries
    DROP COLUMN IF EXISTS reviewer_comment
    """,
    """
    DROP INDEX IF EXISTS idx_contest_entries_owner_pending_unique
    """,
    """
    CREATE UNIQUE INDEX IF NOT EXISTS idx_contest_entries_owner_pending_unique
    ON contest_entries(owner_user_id)
    WHERE status = 'pending' AND COALESCE(is_deleted, FALSE) = FALSE
    """,
    """
    ALTER TABLE contest_entries
    ADD COLUMN IF NOT EXISTS is_deleted BOOLEAN NOT NULL DEFAULT FALSE
    """,
    """
    ALTER TABLE contest_entries
    ADD COLUMN IF NOT EXISTS deleted_at TIMESTAMPTZ
    """,
    """
    ALTER TABLE contest_entries
    ADD COLUMN IF NOT EXISTS deleted_by_admin_id BIGINT
    """,
    """
    DROP INDEX IF EXISTS idx_contest_entries_user_pending_unique
    """,
    """
    ALTER TABLE contest_votes
    ADD COLUMN IF NOT EXISTS ip_hash TEXT
    """,
    """
    ALTER TABLE contest_votes
    ADD COLUMN IF NOT EXISTS user_agent_hash TEXT
    """,
    """
    ALTER TABLE contest_votes
    ADD COLUMN IF NOT EXISTS is_suspicious BOOLEAN NOT NULL DEFAULT FALSE
    """,
    """
    ALTER TABLE contest_votes
    ADD COLUMN IF NOT EXISTS suspicion_reason TEXT
    """,
    """
    ALTER TABLE contest_votes
    ADD COLUMN IF NOT EXISTS status TEXT NOT NULL DEFAULT 'active'
    """,
    """
    ALTER TABLE contest_votes
    DROP CONSTRAINT IF EXISTS contest_votes_status_check
    """,
    """
    ALTER TABLE contest_votes
    ADD CONSTRAINT contest_votes_status_check CHECK (status IN ('active', 'invalidated_by_disqualification'))
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_contest_votes_voter_status
    ON contest_votes(voter_user_id, status)
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_contest_votes_entry_status
    ON contest_votes(entry_id, status)
    """,
    """
    ALTER TABLE contest_votes
    DROP COLUMN IF EXISTS voter_fingerprint
    """,
    """
    ALTER TABLE contest_votes
    DROP COLUMN IF EXISTS voter_hash
    """,
    """
    CREATE UNIQUE INDEX IF NOT EXISTS idx_contest_votes_unique_voter_entry
    ON contest_votes(voter_user_id, entry_id)
    """,
]

BUYER_STATE_MIGRATIONS_SQL = [
    """
    ALTER TABLE buyer_state
    ADD COLUMN IF NOT EXISTS awaiting_contact_button BOOLEAN NOT NULL DEFAULT FALSE
    """,
    """
    ALTER TABLE buyer_state
    ADD COLUMN IF NOT EXISTS last_button_nudge_at TIMESTAMPTZ
    """,
]

USERBOT_TASKS_MIGRATIONS_SQL = [
    """
    ALTER TABLE userbot_tasks
    ADD COLUMN IF NOT EXISTS storage_chat_id BIGINT
    """,
    """
    ALTER TABLE userbot_tasks
    ADD COLUMN IF NOT EXISTS storage_message_id BIGINT
    """,
    """
    ALTER TABLE userbot_tasks
    ADD COLUMN IF NOT EXISTS storage_message_ids BIGINT[]
    """,
    """
    ALTER TABLE userbot_tasks
    ADD COLUMN IF NOT EXISTS dedupe_key TEXT
    """,
    """
    ALTER TABLE userbot_tasks
    ADD COLUMN IF NOT EXISTS skipped_breakdown JSONB
    """,
    """
    DO $$
    BEGIN
        IF EXISTS (
            SELECT 1
            FROM information_schema.columns
            WHERE table_name = 'userbot_tasks' AND column_name = 'source_chat_id'
        ) THEN
            UPDATE userbot_tasks
            SET storage_chat_id = source_chat_id
            WHERE storage_chat_id IS NULL;
        END IF;

        IF EXISTS (
            SELECT 1
            FROM information_schema.columns
            WHERE table_name = 'userbot_tasks' AND column_name = 'source_message_id'
        ) THEN
            UPDATE userbot_tasks
            SET storage_message_id = source_message_id
            WHERE storage_message_id IS NULL;
        END IF;
    END
    $$;
    """,
    """
    ALTER TABLE userbot_tasks
    ALTER COLUMN storage_chat_id SET NOT NULL
    """,
    """
    UPDATE userbot_tasks
    SET storage_message_ids = ARRAY[storage_message_id]
    WHERE (storage_message_ids IS NULL OR array_length(storage_message_ids, 1) IS NULL)
      AND storage_message_id IS NOT NULL
    """,
    """
    UPDATE userbot_tasks
    SET storage_message_ids = '{}'
    WHERE storage_message_ids IS NULL
    """,
    """
    ALTER TABLE userbot_tasks
    ALTER COLUMN storage_message_ids SET NOT NULL
    """,
    """
    ALTER TABLE userbot_tasks
    ALTER COLUMN storage_message_id DROP NOT NULL
    """,
    """
    UPDATE userbot_tasks
    SET target_chat_ids = '{}'
    WHERE target_chat_ids IS NULL
    """,
    """
    ALTER TABLE userbot_tasks
    ALTER COLUMN target_chat_ids SET NOT NULL
    """,
    """
    ALTER TABLE userbot_tasks
    ALTER COLUMN target_chat_ids SET DEFAULT '{}'
    """,
    """
    ALTER TABLE userbot_tasks
    DROP COLUMN IF EXISTS source_chat_id
    """,
    """
    ALTER TABLE userbot_tasks
    DROP COLUMN IF EXISTS source_message_id
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_userbot_tasks_pending
    ON userbot_tasks(status, run_at)
    """,
    """
    ALTER TABLE userbot_tasks
    ALTER COLUMN run_at TYPE TIMESTAMPTZ
    USING run_at AT TIME ZONE 'UTC'
    """,
    """
    UPDATE userbot_tasks
    SET status = CASE status
        WHEN 'running' THEN 'processing'
        WHEN 'failed' THEN 'error'
        ELSE status
    END
    """,
    """
    DROP INDEX IF EXISTS idx_userbot_tasks_dedupe_active
    """,
    """
    CREATE UNIQUE INDEX IF NOT EXISTS idx_userbot_tasks_dedupe_active
    ON userbot_tasks(dedupe_key)
    WHERE dedupe_key IS NOT NULL AND status IN ('pending', 'processing')
    """,
]

USERBOT_TASKS_BASE_SQL = [
    """
    CREATE TABLE IF NOT EXISTS userbot_tasks (
      id BIGSERIAL PRIMARY KEY,
      created_at TIMESTAMP NOT NULL DEFAULT NOW(),
      run_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      status TEXT NOT NULL DEFAULT 'pending',
      attempts INT NOT NULL DEFAULT 0,
      last_error TEXT,
      storage_chat_id BIGINT NOT NULL,
      storage_message_id BIGINT,
      dedupe_key TEXT,
      storage_message_ids BIGINT[] NOT NULL DEFAULT '{}',
      target_chat_ids BIGINT[] NOT NULL DEFAULT '{}',
      sent_count INT NOT NULL DEFAULT 0,
      error_count INT NOT NULL DEFAULT 0,
      skipped_breakdown JSONB
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_userbot_tasks_pending
    ON userbot_tasks(status, run_at)
    """,
    """
    CREATE UNIQUE INDEX IF NOT EXISTS idx_userbot_tasks_dedupe_active
    ON userbot_tasks(dedupe_key)
    WHERE dedupe_key IS NOT NULL AND status IN ('pending', 'processing')
    """,
]

POST_MIGRATIONS_SQL = [
    """
    ALTER TABLE post
    ADD COLUMN IF NOT EXISTS storage_message_ids BIGINT[]
    """,
    """
    UPDATE post
    SET storage_message_ids = ARRAY[source_message_id]
    WHERE (storage_message_ids IS NULL OR array_length(storage_message_ids, 1) IS NULL)
      AND source_message_id IS NOT NULL
    """,
    """
    UPDATE post
    SET storage_message_ids = '{}'
    WHERE storage_message_ids IS NULL
    """,
    """
    ALTER TABLE post
    ALTER COLUMN storage_message_ids SET NOT NULL
    """,
    """
    ALTER TABLE post
    ADD COLUMN IF NOT EXISTS storage_chat_id BIGINT
    """,
    """
    UPDATE post
    SET storage_chat_id = source_chat_id
    WHERE storage_chat_id IS NULL
      AND source_chat_id IS NOT NULL
    """,
    """
    ALTER TABLE post
    ADD COLUMN IF NOT EXISTS contact_token TEXT
    """,
    """
    CREATE UNIQUE INDEX IF NOT EXISTS idx_post_contact_token
    ON post(contact_token)
    WHERE contact_token IS NOT NULL
    """,
]

SCHEDULES_MIGRATIONS_SQL = [
    """
    ALTER TABLE schedules
    ADD COLUMN IF NOT EXISTS schedule_type TEXT
    """,
    """
    DO $$
    BEGIN
        IF EXISTS (
            SELECT 1
            FROM information_schema.columns
            WHERE table_name = 'schedules' AND column_name = 'kind'
        ) THEN
            UPDATE schedules
            SET schedule_type = kind
            WHERE schedule_type IS NULL
              AND kind IS NOT NULL;
        END IF;
    END
    $$;
    """,
    """
    ALTER TABLE schedules
    ALTER COLUMN schedule_type SET NOT NULL
    """,
    """
    ALTER TABLE schedules
    DROP CONSTRAINT IF EXISTS schedules_schedule_type_check
    """,
    """
    ALTER TABLE schedules
    ADD CONSTRAINT schedules_schedule_type_check CHECK (schedule_type IN ('daily', 'hourly', 'weekly'))
    """,
    """
    ALTER TABLE schedules
    ADD COLUMN IF NOT EXISTS enabled BOOLEAN NOT NULL DEFAULT TRUE
    """,
    """
    UPDATE schedules
    SET enabled = TRUE
    WHERE enabled IS NULL
    """,
    """
    CREATE UNIQUE INDEX IF NOT EXISTS idx_schedules_unique
    ON schedules(schedule_type, COALESCE(time_text, ''), COALESCE(weekday, -1))
    """,
]


async def get_db_pool() -> asyncpg.Pool:
    global db_pool
    if db_pool is None:
        db_pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=10)
    return db_pool


async def init_db() -> None:
    pool = await get_db_pool()
    async with pool.acquire() as conn:
        async with conn.transaction():
            for query in CREATE_TABLES_SQL:
                await conn.execute(query)
            for query in SCHEDULES_MIGRATIONS_SQL:
                await conn.execute(query)
            for query in USERBOT_TASKS_MIGRATIONS_SQL:
                await conn.execute(query)
            for query in POST_MIGRATIONS_SQL:
                await conn.execute(query)
            for query in BUYER_STATE_MIGRATIONS_SQL:
                await conn.execute(query)
            for query in CONTEST_TABLES_SQL:
                await conn.execute(query)
            for query in CONTEST_MIGRATIONS_SQL:
                await conn.execute(query)


async def ensure_userbot_tasks_schema(pool: asyncpg.Pool) -> None:
    global userbot_tasks_schema_ready, userbot_tasks_columns_cache
    if userbot_tasks_schema_ready:
        return
    async with userbot_tasks_schema_lock:
        if userbot_tasks_schema_ready:
            return
        async with pool.acquire() as conn:
            async with conn.transaction():
                for query in USERBOT_TASKS_BASE_SQL:
                    await conn.execute(query)
                for query in USERBOT_TASKS_MIGRATIONS_SQL:
                    await conn.execute(query)
        userbot_tasks_columns_cache = None
        userbot_tasks_schema_ready = True


async def get_userbot_tasks_columns(pool: asyncpg.Pool) -> set[str]:
    global userbot_tasks_columns_cache
    if userbot_tasks_columns_cache is not None:
        return userbot_tasks_columns_cache
    rows = await pool.fetch(
        """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = current_schema()
          AND table_name = 'userbot_tasks'
        """
    )
    userbot_tasks_columns_cache = {str(row["column_name"]) for row in rows}
    return userbot_tasks_columns_cache


def admin_menu_keyboard() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(
        keyboard=[
            [
                KeyboardButton(text="ℹ️ Информация о посте"),
                KeyboardButton(text="📊 Статус"),
            ],
            [
                KeyboardButton(text="🤖 Автоответчик"),
                KeyboardButton(text="📝 Изменить автоответ"),
            ],
            [
                KeyboardButton(text="✅ Запустить рассылку"),
                KeyboardButton(text="⛔ Остановить рассылку"),
            ],
            [KeyboardButton(text="🏆 Конкурс"), KeyboardButton(text="🔐 Создать код")],
        ],
        resize_keyboard=True,
    )


async def contest_admin_menu_keyboard() -> ReplyKeyboardMarkup:
    settings = await get_contest_settings()
    visibility_mode = _contest_visibility_mode(settings)
    mode_label = "Участники" if visibility_mode == "participants" else "Админ"
    return ReplyKeyboardMarkup(
        keyboard=[
            [KeyboardButton(text="📣 Текст объявления"), KeyboardButton(text=f"👥 Режим: {mode_label}")],
            [KeyboardButton(text="🚀 Запустить конкурс"), KeyboardButton(text="📊 Статус конкурса")],
            [KeyboardButton(text="🖼 Заявки конкурса"), KeyboardButton(text=CONTEST_ADMIN_TEST_WEBAPP_BUTTON_TEXT)],
            [KeyboardButton(text=CONTEST_ADMIN_MAIN_MENU_BUTTON_TEXT)],
        ],
        resize_keyboard=True,
    )


def storage_idle_kb() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(
        keyboard=[[KeyboardButton(text="🧷 Создать пост")]],
        resize_keyboard=True,
    )


def storage_create_kb() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(
        keyboard=[[KeyboardButton(text="⛔ Отменить")]],
        resize_keyboard=True,
    )


def storage_post_actions_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="➕ Добавить время", callback_data="schedule:add_time")],
            [InlineKeyboardButton(text="⬅️ Назад", callback_data="schedule:back_main")],
        ]
    )


def is_storage_chat(chat_id: int) -> bool:
    return int(chat_id) == int(STORAGE_CHAT_ID)


ALLOWED_STORAGE_KEYBOARD_IDS = {"storage_idle", "storage_create", "storage_post_actions"}


def is_contest_mode_button(text: str) -> bool:
    return isinstance(text, str) and text.startswith("👥 Режим:")


def is_contest_system_button_text(text: str) -> bool:
    return text in CONTEST_SYSTEM_BUTTON_TEXTS or is_contest_mode_button(text)


async def send_with_storage_guard(
    message: Message,
    text: str,
    *,
    reply_markup: ReplyKeyboardMarkup | InlineKeyboardMarkup | None = None,
    keyboard_id: str | None = None,
) -> None:
    if is_storage_chat(message.chat.id) and reply_markup is not None and keyboard_id not in ALLOWED_STORAGE_KEYBOARD_IDS:
        await message.answer("⚠️ В Storage доступны только команды создания поста")
        return
    await message.answer(text, reply_markup=reply_markup)


async def safe_send_admin_menu(message: Message) -> None:
    if is_storage_chat(message.chat.id):
        await send_with_storage_guard(
            message,
            "Используйте кнопку для создания поста в Storage:",
            reply_markup=storage_idle_kb(),
            keyboard_id="storage_idle",
        )
        return
    await send_with_storage_guard(message, "Главное меню:", reply_markup=admin_menu_keyboard())


async def ensure_storage_panel_message() -> None:
    storage_chat_id = await get_storage_chat_id()
    panel_text = "Панель Storage:"

    last_chat_raw = await get_meta(STORAGE_PANEL_CHAT_ID_META_KEY)
    last_message_raw = await get_meta(STORAGE_PANEL_MESSAGE_ID_META_KEY)

    last_chat_id: Optional[int] = None
    last_message_id: Optional[int] = None

    if last_chat_raw:
        with suppress(ValueError):
            last_chat_id = int(last_chat_raw)
    if last_message_raw:
        with suppress(ValueError):
            last_message_id = int(last_message_raw)

    if last_chat_id is not None and last_message_id is not None:
        with suppress(TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter):
            await bot.delete_message(chat_id=last_chat_id, message_id=last_message_id)

    sent_message = await bot.send_message(
        storage_chat_id,
        panel_text,
        reply_markup=storage_idle_kb(),
    )
    await set_meta(STORAGE_PANEL_CHAT_ID_META_KEY, str(storage_chat_id))
    await set_meta(STORAGE_PANEL_MESSAGE_ID_META_KEY, str(sent_message.message_id))


def is_admin_user(user_id: Optional[int]) -> bool:
    return bool(user_id and user_id in ADMIN_IDS_LIST)


def ensure_admin(event_message: Message) -> bool:
    return bool(event_message.from_user and is_admin_user(event_message.from_user.id))


async def save_chat(chat_id: int) -> None:
    pool = await get_db_pool()
    await pool.execute(
        """
        INSERT INTO chats(chat_id, user_messages_since_last_post)
        VALUES ($1, $2)
        ON CONFLICT (chat_id) DO NOTHING
        """,
        chat_id,
        MIN_USER_MESSAGES_BETWEEN_POSTS,
    )


async def save_broadcast_attempt(
    status: str,
    chat_id: Optional[int] = None,
    reason: Optional[str] = None,
    error_text: Optional[str] = None,
) -> None:
    pool = await get_db_pool()
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute(
                """
                INSERT INTO broadcast_attempts(created_at, chat_id, status, reason, error_text)
                VALUES ($1, $2, $3, $4, $5)
                """,
                datetime.now(timezone.utc).isoformat(),
                chat_id,
                status,
                reason,
                (error_text or "")[:500] or None,
            )
            await conn.execute(
                """
                DELETE FROM broadcast_attempts
                WHERE id NOT IN (
                    SELECT id
                    FROM broadcast_attempts
                    ORDER BY created_at DESC
                    LIMIT 100
                )
                """
            )


async def get_recent_broadcast_attempts(limit: int = 10) -> list[dict]:
    pool = await get_db_pool()
    rows = await pool.fetch(
        """
        SELECT created_at, chat_id, status, reason, error_text
        FROM broadcast_attempts
        ORDER BY created_at DESC
        LIMIT $1
        """,
        limit,
    )
    return [
        {
            "created_at": row["created_at"],
            "chat_id": row["chat_id"],
            "status": row["status"],
            "reason": row["reason"],
            "error_text": row["error_text"],
        }
        for row in rows
    ]




async def userbot_targets_stats() -> Optional[dict]:
    pool = await get_db_pool()
    try:
        totals = await pool.fetchrow(
            """
            SELECT
              COUNT(*)::bigint AS total,
              COALESCE(SUM(CASE WHEN enabled THEN 1 ELSE 0 END), 0)::bigint AS enabled,
              COALESCE(SUM(CASE WHEN NOT enabled THEN 1 ELSE 0 END), 0)::bigint AS disabled
            FROM userbot_targets
            """
        )
        recent_disabled_rows = await pool.fetch(
            """
            SELECT chat_id, COALESCE(last_error, '-') AS last_error
            FROM userbot_targets
            WHERE enabled = FALSE
            ORDER BY COALESCE(last_error_at, last_seen_at) DESC
            LIMIT 5
            """
        )
    except Exception:
        return None

    return {
        "total": int(totals["total"] if totals else 0),
        "enabled": int(totals["enabled"] if totals else 0),
        "disabled": int(totals["disabled"] if totals else 0),
        "recent_disabled": [
            {
                "chat_id": int(row["chat_id"]),
                "last_error": str(row["last_error"]),
            }
            for row in recent_disabled_rows
        ],
    }


async def detect_userbot_targets_source() -> str:
    if TARGET_CHAT_IDS:
        return "WORKER_ENV"
    return "WORKER_DB"

async def remove_chat(chat_id: int) -> None:
    pool = await get_db_pool()
    await pool.execute("DELETE FROM chats WHERE chat_id = $1", chat_id)


async def get_chats() -> list[int]:
    pool = await get_db_pool()
    rows = await pool.fetch("SELECT chat_id FROM chats")
    return [row["chat_id"] for row in rows]


async def get_chat_rows() -> list[dict]:
    pool = await get_db_pool()
    rows = await pool.fetch(
        """
        SELECT chat_id, disabled, last_bot_post_msg_id, user_messages_since_last_post, last_error, last_success_post_at
        FROM chats
        """
    )
    return [
        {
            "chat_id": row["chat_id"],
            "disabled": bool(row["disabled"]),
            "last_bot_post_msg_id": row["last_bot_post_msg_id"],
            "user_messages_since_last_post": row["user_messages_since_last_post"] or 0,
            "last_error": row["last_error"],
            "last_success_post_at": row["last_success_post_at"],
        }
        for row in rows
    ]


async def increment_user_message_counter(chat_id: int) -> None:
    pool = await get_db_pool()
    await pool.execute(
        """
        UPDATE chats
        SET user_messages_since_last_post = user_messages_since_last_post + 1
        WHERE chat_id = $1 AND disabled = 0
        """,
        chat_id,
    )


async def mark_chat_disabled(chat_id: int, error_text: str) -> None:
    pool = await get_db_pool()
    await pool.execute(
        "UPDATE chats SET disabled = 1, last_error = $1 WHERE chat_id = $2",
        error_text[:500],
        chat_id,
    )


async def mark_chat_send_success(chat_id: int, message_id: int) -> None:
    pool = await get_db_pool()
    await pool.execute(
        """
        UPDATE chats
        SET last_bot_post_msg_id = $1,
            user_messages_since_last_post = 0,
            last_error = NULL,
            last_success_post_at = $2
        WHERE chat_id = $3
        """,
        message_id,
        datetime.now(timezone.utc).isoformat(),
        chat_id,
    )


async def set_meta(key: str, value: str) -> None:
    pool = await get_db_pool()
    await pool.execute(
        "INSERT INTO meta(key, value) VALUES ($1, $2) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        key,
        value,
    )


async def get_meta(key: str) -> Optional[str]:
    pool = await get_db_pool()
    return await pool.fetchval("SELECT value FROM meta WHERE key = $1", key)


def _hash_invite_code(code: str) -> str:
    payload = f"{INVITE_CODE_SECRET}:{code.strip().upper()}"
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _generate_invite_code() -> str:
    return secrets.token_hex(4).upper()


def _workspace_key_for_user(user_id: int) -> str:
    return f"{TENANT_WORKSPACE_PREFIX}:{int(user_id)}"


def _is_valid_bot_token(value: str) -> bool:
    token = (value or "").strip()
    return bool(re.fullmatch(r"\d{6,}:[A-Za-z0-9_-]{20,}", token))


async def create_invite_code(admin_user_id: int) -> str:
    code = _generate_invite_code()
    code_hash = _hash_invite_code(code)
    expires_at = datetime.now(timezone.utc) + timedelta(minutes=INVITE_CODE_TTL_MINUTES)
    pool = await get_db_pool()
    await pool.execute(
        """
        INSERT INTO invite_codes(code_hash, created_by_admin_id, expires_at)
        VALUES ($1, $2, $3)
        """,
        code_hash,
        int(admin_user_id),
        expires_at,
    )
    return code


async def consume_invite_code(code: str, user_id: int) -> bool:
    code_hash = _hash_invite_code(code)
    pool = await get_db_pool()
    updated = await pool.fetchval(
        """
        UPDATE invite_codes
        SET used_by_user_id = $2, used_at = NOW()
        WHERE code_hash = $1
          AND used_at IS NULL
          AND expires_at >= NOW()
        RETURNING 1
        """,
        code_hash,
        int(user_id),
    )
    return bool(updated)


async def pick_tenant_singleton_lock_key(pool: asyncpg.Pool, owner_user_id: int) -> int:
    existing = await pool.fetchval(
        "SELECT singleton_lock_key FROM tenant_profiles WHERE owner_user_id = $1",
        int(owner_user_id),
    )
    if existing is not None:
        return int(existing)
    for _ in range(30):
        candidate = secrets.randbelow(2_000_000_000) + 1_050_001
        if candidate == 910001:
            continue
        collision = await pool.fetchval(
            "SELECT 1 FROM tenant_profiles WHERE singleton_lock_key = $1",
            int(candidate),
        )
        if not collision:
            return int(candidate)
    return int(1_050_000 + abs(int(owner_user_id)) % 100_000_000)


async def get_tenant_profile(owner_user_id: int) -> Optional[dict]:
    pool = await get_db_pool()
    row = await pool.fetchrow(
        """
        SELECT owner_user_id, workspace_key, worker_bot_token, telegram_api_hash, telegram_api_id,
               telethon_session, storage_chat_id, tz_name, enabled, singleton_lock_key,
               mirror_status, mirror_status_at, mirror_last_error
        FROM tenant_profiles
        WHERE owner_user_id = $1
        """,
        int(owner_user_id),
    )
    if not row:
        return None
    return {
        "owner_user_id": int(row["owner_user_id"]),
        "workspace_key": str(row["workspace_key"]),
        "worker_bot_token": str(row["worker_bot_token"]),
        "telegram_api_hash": str(row["telegram_api_hash"]),
        "telegram_api_id": int(row["telegram_api_id"]),
        "telethon_session": str(row["telethon_session"]),
        "storage_chat_id": int(row["storage_chat_id"]),
        "tz_name": str(row["tz_name"] or TZ.key),
        "enabled": bool(row["enabled"]),
        "singleton_lock_key": int(row["singleton_lock_key"]) if row.get("singleton_lock_key") is not None else None,
        "mirror_status": str(row["mirror_status"]) if row.get("mirror_status") is not None else "pending",
        "mirror_status_at": row.get("mirror_status_at"),
        "mirror_last_error": str(row["mirror_last_error"]) if row.get("mirror_last_error") else None,
    }


async def upsert_tenant_profile(
    *,
    owner_user_id: int,
    worker_bot_token: str,
    telegram_api_hash: str,
    telegram_api_id: int,
    telethon_session: str,
    storage_chat_id: int,
    tz_name: str,
) -> Optional[dict]:
    pool = await get_db_pool()
    lock_key = await pick_tenant_singleton_lock_key(pool, owner_user_id)
    await pool.execute(
        """
        INSERT INTO tenant_profiles(
            owner_user_id, workspace_key, worker_bot_token, telegram_api_hash, telegram_api_id,
            telethon_session, storage_chat_id, tz_name, singleton_lock_key, enabled,
            mirror_status, mirror_status_at, mirror_last_error, updated_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, TRUE, 'created', NOW(), NULL, NOW())
        ON CONFLICT (owner_user_id) DO UPDATE
        SET worker_bot_token = EXCLUDED.worker_bot_token,
            telegram_api_hash = EXCLUDED.telegram_api_hash,
            telegram_api_id = EXCLUDED.telegram_api_id,
            telethon_session = EXCLUDED.telethon_session,
            storage_chat_id = EXCLUDED.storage_chat_id,
            tz_name = EXCLUDED.tz_name,
            singleton_lock_key = COALESCE(tenant_profiles.singleton_lock_key, EXCLUDED.singleton_lock_key),
            enabled = TRUE,
            mirror_status = 'created',
            mirror_status_at = NOW(),
            mirror_last_error = NULL,
            updated_at = NOW()
        """,
        int(owner_user_id),
        _workspace_key_for_user(owner_user_id),
        worker_bot_token.strip(),
        telegram_api_hash.strip(),
        int(telegram_api_id),
        telethon_session.strip(),
        int(storage_chat_id),
        tz_name.strip() or TZ.key,
        int(lock_key),
    )
    return await get_tenant_profile(owner_user_id)


CONTEST_SETTINGS_FIELDS_SQL = """
    enabled,
    visibility_mode,
    announcement_text,
    announcement_entities_json,
    rules_text,
    rules_entities_json,
    submission_open,
    voting_open,
    started_at,
    updated_at
"""

CONTEST_SETTINGS_SELECT_SQL = f"""
    SELECT {CONTEST_SETTINGS_FIELDS_SQL}
    FROM contest_settings
    WHERE id = 1
"""

CONTEST_SETTINGS_UPSERT_SQL = """
    INSERT INTO contest_settings (
        id,
        enabled,
        visibility_mode,
        announcement_text,
        announcement_entities_json,
        rules_text,
        rules_entities_json,
        submission_open,
        voting_open,
        started_at,
        updated_at
    )
    VALUES (1, $1, $2, $3, $4::JSONB, $5, $6::JSONB, $7, $8, $9, NOW())
    ON CONFLICT (id)
    DO UPDATE SET
        enabled = EXCLUDED.enabled,
        visibility_mode = EXCLUDED.visibility_mode,
        announcement_text = EXCLUDED.announcement_text,
        announcement_entities_json = EXCLUDED.announcement_entities_json,
        rules_text = EXCLUDED.rules_text,
        rules_entities_json = EXCLUDED.rules_entities_json,
        submission_open = EXCLUDED.submission_open,
        voting_open = EXCLUDED.voting_open,
        started_at = EXCLUDED.started_at,
        updated_at = NOW()
"""


def _normalize_contest_visibility_mode(value: object) -> str:
    raw = str(value or "").strip().lower()
    if raw in {"admin", "admin_only"}:
        return "admin_only"
    if raw in {"participants", "participant", "users", "public"}:
        return "participants"
    return "participants"


async def get_contest_settings() -> dict[str, object]:
    pool = await get_db_pool()
    row = await pool.fetchrow(CONTEST_SETTINGS_SELECT_SQL)
    if not row:
        return {
            "enabled": False,
            "visibility_mode": "participants",
            "announcement_text": None,
            "announcement_entities_json": None,
            "rules_text": None,
            "rules_entities_json": None,
            "submission_open": False,
            "voting_open": False,
            "started_at": None,
            "updated_at": None,
        }
    return {
        "enabled": bool(row["enabled"]),
        "visibility_mode": _normalize_contest_visibility_mode(row["visibility_mode"]),
        "announcement_text": row["announcement_text"],
        "announcement_entities_json": row["announcement_entities_json"],
        "rules_text": row["rules_text"],
        "rules_entities_json": row["rules_entities_json"],
        "submission_open": bool(row["submission_open"]),
        "voting_open": bool(row["voting_open"]),
        "started_at": row["started_at"],
        "updated_at": row["updated_at"],
    }


async def set_contest_settings(
    *,
    enabled: bool,
    visibility_mode: str,
    announcement_text: str | None,
    announcement_entities_json: object,
    rules_text: str | None,
    rules_entities_json: object,
    submission_open: bool,
    voting_open: bool,
    started_at: datetime | None,
) -> None:
    announcement_entities_json = _normalize_entities_for_db(announcement_entities_json)
    rules_entities_json = _normalize_entities_for_db(rules_entities_json)

    pool = await get_db_pool()
    await pool.execute(
        CONTEST_SETTINGS_UPSERT_SQL,
        bool(enabled),
        _normalize_contest_visibility_mode(visibility_mode),
        announcement_text,
        announcement_entities_json,
        rules_text,
        rules_entities_json,
        bool(submission_open),
        bool(voting_open),
        started_at,
    )


def _serialize_entities(entities: list[MessageEntity] | None) -> str | None:
    if not entities:
        return None
    return json.dumps([entity.model_dump(exclude_none=True) for entity in entities], ensure_ascii=False)


def _normalize_entities_for_db(value: object) -> str | None:
    if value is None:
        return None
    if value == "":
        return None
    if isinstance(value, str):
        return value
    if isinstance(value, (list, dict)):
        return json.dumps(value, ensure_ascii=False)
    return None



def _normalize_text_for_storage(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    normalized = value.strip()
    return normalized or None


def _decode_entities_payload(entities_json: object) -> list[object]:
    if entities_json is None:
        return []
    if isinstance(entities_json, list):
        return entities_json
    if isinstance(entities_json, str):
        if not entities_json.strip():
            return []
        try:
            decoded = json.loads(entities_json)
        except json.JSONDecodeError:
            logger.warning("Unable to decode entities JSON for contest settings")
            return []
        return decoded if isinstance(decoded, list) else []
    return []


def _deserialize_entities(entities_json: object) -> list[MessageEntity]:
    raw_items = _decode_entities_payload(entities_json)
    parsed: list[MessageEntity] = []
    for item in raw_items:
        if not isinstance(item, dict):
            continue
        with suppress(Exception):
            parsed.append(MessageEntity.model_validate(item))
    return parsed


def _contest_editor_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="✅ Сохранить", callback_data="contest:save")],
            [InlineKeyboardButton(text="✏️ Изменить правила", callback_data="contest:edit_rules")],
            [InlineKeyboardButton(text="👁 Предпросмотр", callback_data="contest:preview")],
            [InlineKeyboardButton(text="❌ Отмена", callback_data="contest:cancel_edit")],
        ]
    )


async def _send_contest_editor_summary(target_message: Message, state: FSMContext) -> None:
    data = await state.get_data()
    announcement_text = (data.get("contest_announcement_text") or "").strip()
    rules_text = (data.get("contest_rules_text") or "").strip()
    await target_message.answer(
        "\n".join([
            "✅ Данные конкурса обновлены в черновике.",
            f"📣 Объявление: {'готово' if announcement_text else 'не задано'}",
            f"📜 Правила: {'готово' if rules_text else 'не заданы'}",
            "",
            "Выберите действие:",
        ]),
        reply_markup=_contest_editor_keyboard(),
    )


async def _send_contest_preview(chat_id: int, text: str, entities_json: object) -> None:
    await bot.send_message(
        chat_id,
        text=text,
        entities=_deserialize_entities(entities_json),
    )


def _contest_visibility_mode(settings: dict[str, object]) -> str:
    return _normalize_contest_visibility_mode(settings.get("visibility_mode"))


def _is_contest_tester_user(user_id: int | None) -> bool:
    return bool(user_id and user_id in CONTEST_TESTER_IDS_LIST)


def _contest_visible_for_user(settings: dict[str, object], user_id: int | None) -> bool:
    if not bool(settings.get("enabled")):
        return False

    is_admin_or_tester = is_admin_user(user_id) or _is_contest_tester_user(user_id)

    visibility_mode = _contest_visibility_mode(settings)
    if visibility_mode == "admin_only":
        return is_admin_or_tester
    if visibility_mode == "participants":
        return True
    return True


def _contest_is_test_mode(settings: dict[str, object]) -> bool:
    return bool(settings.get("enabled")) and _contest_visibility_mode(settings) == "admin_only"


def _contest_admin_acting_as_participant(settings: dict[str, object], user_id: int | None) -> bool:
    if user_id is None:
        return False
    return bool(is_admin_user(user_id) and _contest_is_test_mode(settings))


async def _ensure_contest_channel_subscription(user_id: int) -> tuple[bool, str | None]:
    if not CONTEST_CHANNEL_ID:
        return True, None

    try:
        chat_member = await bot.get_chat_member(chat_id=CONTEST_CHANNEL_ID, user_id=user_id)
    except (TelegramBadRequest, TelegramForbiddenError) as exc:
        logger.warning("contest getChatMember failed user_id=%s error=%s", user_id, exc)
        return False, "Не удалось проверить подписку на канал конкурса. Попробуйте позже."

    status = str(getattr(chat_member, "status", "") or "").lower()
    if status in {"left", "kicked"}:
        return False, "Чтобы подать рисунок, подпишитесь на канал конкурса и попробуйте снова."

    return True, None


async def _get_contest_submission_block_reason(user_id: int, *, settings: dict[str, object] | None = None) -> str | None:
    settings = settings or await get_contest_settings()

    if not bool(settings.get("enabled")):
        return "Конкурс сейчас отключён. Подача заявок недоступна."

    if not bool(settings.get("submission_open")):
        return "Приём заявок сейчас закрыт."

    if not _contest_visible_for_user(settings, user_id):
        return "Подача заявок недоступна для вашего режима конкурса."

    subscribed, subscription_error = await _ensure_contest_channel_subscription(user_id)
    if not subscribed:
        return subscription_error

    return None


async def _upsert_contest_user_start(message: Message) -> None:
    if not message.from_user:
        return

    pool = await get_db_pool()
    await pool.execute(
        """
        INSERT INTO contest_users (
            user_id,
            username,
            username_last_seen,
            first_name,
            first_name_last_seen,
            last_name,
            last_name_last_seen,
            last_seen_at,
            last_seen_chat_id,
            last_seen_message_id,
            is_admin,
            started_bot,
            started_at,
            updated_at
        )
        VALUES ($1, $2, $2, $3, $3, $4, $4, NOW(), $5, $6, $7, TRUE, NOW(), NOW())
        ON CONFLICT (user_id)
        DO UPDATE SET
            username = EXCLUDED.username,
            username_last_seen = EXCLUDED.username_last_seen,
            first_name = EXCLUDED.first_name,
            first_name_last_seen = EXCLUDED.first_name_last_seen,
            last_name = EXCLUDED.last_name,
            last_name_last_seen = EXCLUDED.last_name_last_seen,
            last_seen_at = EXCLUDED.last_seen_at,
            last_seen_chat_id = EXCLUDED.last_seen_chat_id,
            last_seen_message_id = EXCLUDED.last_seen_message_id,
            is_admin = COALESCE(EXCLUDED.is_admin, contest_users.is_admin, FALSE),
            started_bot = COALESCE(contest_users.started_bot, FALSE) OR TRUE,
            started_at = COALESCE(contest_users.started_at, NOW()),
            updated_at = NOW()
        """,
        message.from_user.id,
        getattr(message.from_user, "username", None),
        getattr(message.from_user, "first_name", None),
        getattr(message.from_user, "last_name", None),
        message.chat.id,
        getattr(message, "message_id", None),
        is_admin_user(message.from_user.id),
    )


async def get_active_pending_entry(user_id: int) -> dict[str, object] | None:
    pool = await get_db_pool()
    row = await pool.fetchrow(
        """
        SELECT id, owner_user_id, status, version, storage_chat_id, storage_message_id
        FROM contest_entries
        WHERE owner_user_id = $1 AND status = 'pending' AND COALESCE(is_deleted, FALSE) = FALSE
        ORDER BY updated_at DESC, id DESC
        LIMIT 1
        """,
        user_id,
    )
    if not row:
        return None
    return {
        "id": int(row["id"]),
        "owner_user_id": int(row["owner_user_id"]),
        "status": str(row["status"]),
        "version": int(row["version"] or 1),
        "storage_chat_id": int(row["storage_chat_id"]) if row["storage_chat_id"] is not None else None,
        "storage_message_id": int(row["storage_message_id"]) if row["storage_message_id"] is not None else None,
    }


async def _get_pending_contest_entry(user_id: int) -> dict[str, object] | None:
    return await get_active_pending_entry(user_id)


async def _get_current_active_contest_entry(user_id: int) -> dict[str, object] | None:
    pool = await get_db_pool()
    row = await pool.fetchrow(
        """
        SELECT
            id,
            owner_user_id,
            status,
            version,
            storage_chat_id,
            storage_message_id,
            COALESCE(is_replacement, FALSE) AS is_replacement,
            submitted_at
        FROM contest_entries
        WHERE owner_user_id = $1
          AND COALESCE(is_deleted, FALSE) = FALSE
          AND status IN ('pending', 'approved')
        ORDER BY updated_at DESC, id DESC
        LIMIT 1
        """,
        user_id,
    )
    if not row:
        return None
    return {
        "id": int(row["id"]),
        "owner_user_id": int(row["owner_user_id"]),
        "status": str(row["status"]),
        "version": int(row["version"] or 1),
        "storage_chat_id": int(row["storage_chat_id"]) if row["storage_chat_id"] is not None else None,
        "storage_message_id": int(row["storage_message_id"]) if row["storage_message_id"] is not None else None,
        "is_replacement": bool(row["is_replacement"]),
        "submitted_at": row["submitted_at"],
    }


def _extract_contest_submission_file(message: Message) -> tuple[bool, str | None]:
    if message.media_group_id:
        return False, "Пришлите один рисунок одним сообщением (не альбомом)."
    if message.photo:
        return True, None
    if message.document and str(message.document.mime_type or "").startswith("image/"):
        return True, None
    return False, "Нужны фото или документ-изображение одним сообщением."


def _extract_contest_submission_file_id(message: Message) -> str | None:
    if message.photo:
        photo = message.photo[-1]
        file_id = getattr(photo, "file_id", None)
        if file_id:
            return str(file_id)
    if message.document and str(message.document.mime_type or "").startswith("image/"):
        file_id = getattr(message.document, "file_id", None)
        if file_id:
            return str(file_id)
    return None


def _contest_submission_storage_caption(
    entry_id: int,
    owner_user_id: int,
    owner_username: str | None,
    submitted_at: datetime,
    *,
    is_replacement: bool,
) -> str:
    first_line = "🔁 Рисунок #{} отправлен на модерацию (замена)".format(int(entry_id)) if is_replacement else f"🆕 Рисунок #{int(entry_id)} отправлен на модерацию"
    return "\n".join(
        [
            first_line,
            f"Участник: {_contest_user_mention(owner_username)}",
            f"owner_user_id: {int(owner_user_id)}",
            f"Подано: {format_admin_datetime(submitted_at)}",
        ]
    )


def _contest_participant_contact_markup(user_id: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="💬 Связаться с участником", url=f"tg://user?id={int(user_id)}")]
        ]
    )


async def _copy_contest_media_to_storage(
    message: Message,
    *,
    entry_id: int,
    submitted_at: datetime,
    is_replacement: bool,
) -> tuple[int, int]:
    copied = await bot.copy_message(
        chat_id=int(STORAGE_CHAT_ID),
        from_chat_id=message.chat.id,
        message_id=message.message_id,
        caption=_contest_submission_storage_caption(
            entry_id=entry_id,
            owner_user_id=message.from_user.id if message.from_user else 0,
            owner_username=getattr(message.from_user, "username", None) if message.from_user else None,
            submitted_at=submitted_at,
            is_replacement=is_replacement,
        ),
        reply_markup=_contest_participant_contact_markup(message.from_user.id if message.from_user else 0),
    )
    return int(STORAGE_CHAT_ID), int(copied.message_id)


def _contest_user_mention(username: str | None) -> str:
    normalized = str(username or "").strip().lstrip("@")
    return f"@{normalized}" if normalized else "(без username)"


def _is_message_not_modified_error(exc: TelegramBadRequest) -> bool:
    return "message is not modified" in str(exc).lower()


def _is_message_edit_not_applicable_error(exc: TelegramBadRequest) -> bool:
    message = str(exc).lower()
    not_applicable_markers = (
        "message to edit not found",
        "message can't be edited",
        "there is no text in the message to edit",
        "message identifier is not specified",
    )
    return any(marker in message for marker in not_applicable_markers)


async def _update_contest_storage_log(
    entry_id: int,
    *,
    caption: str,
    reply_markup: InlineKeyboardMarkup | None,
) -> bool:
    storage_chat_id, storage_message_id = await _get_contest_entry_storage_target(entry_id)
    if storage_message_id is None:
        return False

    target_chat_id = int(storage_chat_id) if storage_chat_id is not None else int(STORAGE_CHAT_ID)
    target_message_id = int(storage_message_id)

    try:
        await bot.edit_message_caption(
            chat_id=target_chat_id,
            message_id=target_message_id,
            caption=caption,
            reply_markup=reply_markup,
        )
        return True
    except TelegramBadRequest as exc:
        if _is_message_not_modified_error(exc):
            if reply_markup is not None:
                with suppress(TelegramBadRequest, TelegramForbiddenError):
                    await bot.edit_message_reply_markup(
                        chat_id=target_chat_id,
                        message_id=target_message_id,
                        reply_markup=reply_markup,
                    )
            return True
        if not _is_message_edit_not_applicable_error(exc):
            return False
    except TelegramForbiddenError:
        pass

    try:
        copied = await bot.copy_message(
            chat_id=int(STORAGE_CHAT_ID),
            from_chat_id=target_chat_id,
            message_id=target_message_id,
            caption=caption,
            reply_markup=reply_markup,
        )
    except (TelegramBadRequest, TelegramForbiddenError):
        return False

    pool = await get_db_pool()
    await pool.execute(
        """
        UPDATE contest_entries
        SET
            storage_chat_id = $2,
            storage_message_id = $3,
            storage_message_ids = ARRAY[$3::BIGINT],
            updated_at = NOW()
        WHERE id = $1
        """,
        int(entry_id),
        int(STORAGE_CHAT_ID),
        int(copied.message_id),
    )
    return True


async def _build_contest_entry_log_payload(
    entry_id: int,
    *,
    title: str,
    extra_lines: list[str],
) -> tuple[str, InlineKeyboardMarkup] | None:
    pool = await get_db_pool()
    row = await pool.fetchrow(
        """
        SELECT owner_user_id, owner_username_last_seen
        FROM contest_entries
        WHERE id = $1
        """,
        entry_id,
    )
    if not row:
        return None

    owner_user_id = int(row["owner_user_id"] or 0)
    caption = "\n".join(
        [
            title,
            f"Участник: {_contest_user_mention(row['owner_username_last_seen'])}",
            f"owner_user_id: {owner_user_id}",
            *extra_lines,
        ]
    )
    return caption, _contest_participant_contact_markup(owner_user_id)


async def _get_contest_entry_storage_target(entry_id: int) -> tuple[int | None, int | None]:
    pool = await get_db_pool()
    row = await pool.fetchrow(
        """
        SELECT storage_chat_id, storage_message_id
        FROM contest_entries
        WHERE id = $1
        """,
        entry_id,
    )
    if not row:
        return None, None

    storage_chat_id = int(row["storage_chat_id"]) if row["storage_chat_id"] is not None else None
    storage_message_id = int(row["storage_message_id"]) if row["storage_message_id"] is not None else None
    if storage_message_id is None:
        return None, None
    return storage_chat_id, storage_message_id


async def _reserve_contest_entry_id() -> int:
    pool = await get_db_pool()
    row = await pool.fetchrow("SELECT nextval(pg_get_serial_sequence('contest_entries', 'id')) AS id")
    return int(row["id"])


async def _create_pending_contest_entry(
    entry_id: int,
    user_id: int,
    storage_chat_id: int,
    storage_message_id: int,
    telegram_file_id: str | None = None,
) -> int:
    pool = await get_db_pool()
    row = await pool.fetchrow(
        """
        INSERT INTO contest_entries (
            id,
            owner_user_id,
            owner_username_last_seen,
            owner_first_name_last_seen,
            owner_last_name_last_seen,
            status,
            telegram_file_id,
            storage_chat_id,
            storage_message_id,
            storage_message_ids,
            version,
            is_replacement,
            submitted_at,
            updated_at
        )
        VALUES (
            $1,
            $2,
            (SELECT username_last_seen FROM contest_users WHERE user_id = $2),
            (SELECT first_name_last_seen FROM contest_users WHERE user_id = $2),
            (SELECT last_name_last_seen FROM contest_users WHERE user_id = $2),
            'pending',
            $3,
            $4,
            $5,
            ARRAY[$5]::BIGINT[],
            1,
            FALSE,
            NOW(),
            NOW()
        )
        RETURNING id
        """,
        entry_id,
        user_id,
        telegram_file_id,
        storage_chat_id,
        storage_message_id,
    )
    return int(row["id"])


async def _replace_active_contest_entry(
    entry_id: int,
    storage_chat_id: int,
    storage_message_id: int,
    telegram_file_id: str | None = None,
) -> bool:
    pool = await get_db_pool()
    result = await pool.execute(
        """
        UPDATE contest_entries
        SET telegram_file_id = COALESCE($4, telegram_file_id),
            storage_chat_id = $2,
            storage_message_id = $3,
            storage_message_ids = ARRAY[$3]::BIGINT[],
            version = COALESCE(version, 1) + 1,
            is_replacement = TRUE,
            status = 'pending',
            reviewed_by_admin_id = NULL,
            reject_reason = NULL,
            reviewed_at = NULL,
            is_deleted = FALSE,
            deleted_at = NULL,
            deleted_by_admin_id = NULL,
            updated_at = NOW()
        WHERE id = $1
          AND status IN ('pending', 'approved')
          AND COALESCE(is_deleted, FALSE) = FALSE
        """,
        entry_id,
        storage_chat_id,
        storage_message_id,
        telegram_file_id,
    )
    return str(result).upper().startswith("UPDATE ") and not str(result).endswith(" 0")




async def _notify_admins_about_contest_entry(entry_id: int) -> None:
    pool = await get_db_pool()
    row = await pool.fetchrow(
        """
        SELECT
            e.id,
            e.owner_user_id,
            e.storage_chat_id,
            e.storage_message_id,
            e.status,
            COALESCE(e.is_replacement, FALSE) AS is_replacement,
            u.username,
            u.first_name,
            u.last_name
        FROM contest_entries e
        LEFT JOIN contest_users u ON u.user_id = e.owner_user_id
        WHERE e.id = $1
        """,
        entry_id,
    )
    if not row:
        return

    target_chat_id = int(row["storage_chat_id"] or STORAGE_CHAT_ID)
    target_message_id = row["storage_message_id"]
    if not target_message_id:
        return

    username = (row["username"] or "").strip()
    first_name = (row["first_name"] or "").strip()
    last_name = (row["last_name"] or "").strip()
    display_name = " ".join(part for part in [first_name, last_name] if part).strip()
    if not display_name:
        display_name = "(не указано)"

    is_replacement = bool(row["is_replacement"])
    caption_lines = [
        "🔁 Заявка на замену рисунка" if is_replacement else "🆕 Новая заявка на конкурс",
        f"Entry ID: <code>{int(row['id'])}</code>",
        f"owner_user_id: <code>{int(row['owner_user_id'])}</code>",
        f"username: @{html.escape(username)}" if username else "username: (не указан)",
        f"display name: {html.escape(display_name)}",
        "Статус: <b>Замена рисунка</b>" if is_replacement else "Статус: <b>Новая заявка</b>",
    ]
    caption = "\n".join(caption_lines)

    for admin_id in ADMIN_IDS_LIST:
        try:
            await bot.copy_message(
                chat_id=admin_id,
                from_chat_id=target_chat_id,
                message_id=int(target_message_id),
                caption=caption,
                parse_mode="HTML",
                reply_markup=contest_admin_entry_keyboard(int(row["id"]), int(row["owner_user_id"])),
            )
        except TelegramForbiddenError:
            logger.warning("Admin %s is unreachable for contest entry notification", admin_id)
        except TelegramBadRequest as exc:
            logger.warning("Unable to send contest entry notification to admin %s: %s", admin_id, exc)


async def _set_contest_entry_approved(entry_id: int, admin_id: int) -> int | None:
    pool = await get_db_pool()
    row = await pool.fetchrow(
        """
        UPDATE contest_entries
        SET status = 'approved',
            reviewed_by_admin_id = $2,
            reject_reason = NULL,
            reviewed_at = NOW(),
            updated_at = NOW()
        WHERE id = $1
          AND COALESCE(is_deleted, FALSE) = FALSE
        RETURNING owner_user_id
        """,
        entry_id,
        admin_id,
    )
    if not row:
        return None
    return int(row["owner_user_id"])


async def _set_contest_entry_rejected(entry_id: int, admin_id: int, reason: str) -> int | None:
    pool = await get_db_pool()
    row = await pool.fetchrow(
        """
        UPDATE contest_entries
        SET status = 'rejected',
            reviewed_by_admin_id = $2,
            reject_reason = $3,
            reviewed_at = NOW(),
            updated_at = NOW()
        WHERE id = $1
          AND COALESCE(is_deleted, FALSE) = FALSE
        RETURNING owner_user_id
        """,
        entry_id,
        admin_id,
        reason,
    )
    if not row:
        return None
    return int(row["owner_user_id"])


async def _mark_contest_entry_deleted(entry_id: int, admin_id: int) -> tuple[int, list[tuple[int, int]]] | None:
    pool = await get_db_pool()
    async with pool.acquire() as conn:
        async with conn.transaction():
            row = await conn.fetchrow(
                """
                UPDATE contest_entries
                SET is_deleted = TRUE,
                    deleted_at = NOW(),
                    deleted_by_admin_id = $2,
                    updated_at = NOW()
                WHERE id = $1
                  AND COALESCE(is_deleted, FALSE) = FALSE
                RETURNING owner_user_id
                """,
                entry_id,
                admin_id,
            )
            if not row:
                return None

            invalidated_rows = await conn.fetch(
                """
                UPDATE contest_votes
                SET status = 'invalidated_by_disqualification',
                    updated_at = NOW()
                WHERE entry_id = $1
                  AND status = 'active'
                RETURNING voter_user_id
                """,
                entry_id,
            )

    invalidated_by_user: dict[int, int] = {}
    for vote_row in invalidated_rows:
        voter_user_id = int(vote_row["voter_user_id"])
        invalidated_by_user[voter_user_id] = invalidated_by_user.get(voter_user_id, 0) + 1

    return int(row["owner_user_id"]), sorted(invalidated_by_user.items(), key=lambda item: item[0])


async def _notify_voters_about_refunded_votes(entry_id: int, invalidated_votes: list[tuple[int, int]]) -> tuple[int, int]:
    notified = 0
    not_notified = 0
    for voter_user_id, refunded_votes_count in invalidated_votes:
        last_two = refunded_votes_count % 100
        last_digit = refunded_votes_count % 10
        if last_two not in {11, 12, 13, 14} and last_digit == 1:
            votes_label = "голос"
            verb = "возвращён"
        elif last_two not in {11, 12, 13, 14} and last_digit in {2, 3, 4}:
            votes_label = "голоса"
            verb = "возвращено"
        else:
            votes_label = "голосов"
            verb = "возвращено"
        vote_wording = f"Вам {verb} {refunded_votes_count} {votes_label} из-за удаления/дисквалификации рисунка в конкурсе."
        try:
            await bot.send_message(voter_user_id, vote_wording)
            notified += 1
        except (TelegramForbiddenError, TelegramBadRequest) as exc:
            not_notified += 1
            logger.info(
                "Unable to notify contest voter about refunded votes: entry_id=%s voter_user_id=%s votes=%s reason=%s",
                entry_id,
                voter_user_id,
                refunded_votes_count,
                exc,
            )
    return notified, not_notified

async def set_storage_chat_id(storage_chat_id: int) -> None:
    await set_meta(STORAGE_CHAT_META_KEY, str(storage_chat_id))


async def get_storage_chat_id() -> int:
    stored_value = await get_meta(STORAGE_CHAT_META_KEY)
    if stored_value:
        try:
            parsed = int(stored_value)
            if parsed != 0:
                return parsed
        except ValueError:
            pass
    return STORAGE_CHAT_ID


async def get_last_storage_message() -> tuple[Optional[int], Optional[int]]:
    last_message_raw = await get_meta(LAST_STORAGE_MESSAGE_ID_META_KEY)
    if not last_message_raw:
        return None, None

    try:
        last_message_id = int(last_message_raw)
    except ValueError:
        return None, None

    last_chat_raw = await get_meta(LAST_STORAGE_CHAT_ID_META_KEY)
    if not last_chat_raw:
        return None, last_message_id

    try:
        last_chat_id = int(last_chat_raw)
    except ValueError:
        return None, last_message_id

    return last_chat_id, last_message_id


async def set_last_storage_messages(storage_chat_id: int, message_ids: list[int]) -> None:
    normalized_ids = [int(message_id) for message_id in message_ids]
    if normalized_ids:
        await set_meta(LAST_STORAGE_MESSAGE_ID_META_KEY, str(normalized_ids[-1]))
    else:
        await set_meta(LAST_STORAGE_MESSAGE_ID_META_KEY, "")
    await set_meta(LAST_STORAGE_MESSAGE_IDS_META_KEY, json.dumps(normalized_ids))
    await set_meta(LAST_STORAGE_CHAT_ID_META_KEY, str(storage_chat_id))


async def set_last_storage_admin_messages(storage_chat_id: int, message_ids: list[int]) -> None:
    normalized_ids = sorted({int(message_id) for message_id in message_ids if int(message_id) > 0})
    await set_meta(LAST_STORAGE_ADMIN_MESSAGE_IDS_META_KEY, json.dumps(normalized_ids))
    await set_meta(LAST_STORAGE_ADMIN_CHAT_ID_META_KEY, str(storage_chat_id))


async def get_last_storage_admin_messages() -> tuple[Optional[int], list[int]]:
    message_ids_raw = await get_meta(LAST_STORAGE_ADMIN_MESSAGE_IDS_META_KEY)
    message_ids: list[int] = []
    if message_ids_raw:
        try:
            parsed = json.loads(message_ids_raw)
            if isinstance(parsed, list):
                message_ids = [int(v) for v in parsed if int(v) > 0]
        except Exception:
            logger.warning("Failed to parse %s", LAST_STORAGE_ADMIN_MESSAGE_IDS_META_KEY)

    last_chat_raw = await get_meta(LAST_STORAGE_ADMIN_CHAT_ID_META_KEY)
    storage_chat_id: Optional[int] = None
    if last_chat_raw:
        try:
            storage_chat_id = int(last_chat_raw)
        except ValueError:
            storage_chat_id = None

    return storage_chat_id, sorted(set(message_ids))


async def get_last_storage_messages() -> tuple[Optional[int], list[int]]:
    message_ids_raw = await get_meta(LAST_STORAGE_MESSAGE_IDS_META_KEY)
    message_ids: list[int] = []

    if message_ids_raw:
        try:
            parsed = json.loads(message_ids_raw)
            if isinstance(parsed, list):
                message_ids = [int(item) for item in parsed]
        except (ValueError, TypeError):
            logger.warning("Failed to parse %s", LAST_STORAGE_MESSAGE_IDS_META_KEY)

    if not message_ids:
        _, legacy_message_id = await get_last_storage_message()
        if legacy_message_id is not None:
            message_ids = [legacy_message_id]

    last_chat_raw = await get_meta(LAST_STORAGE_CHAT_ID_META_KEY)
    if not last_chat_raw:
        return None, message_ids

    try:
        return int(last_chat_raw), message_ids
    except ValueError:
        return None, message_ids


async def get_broadcast_meta() -> dict:
    now = datetime.now(TZ)
    day_key = now.strftime("%Y-%m-%d")
    stored_day_key = await get_meta("day_key")
    daily_count_raw = await get_meta("daily_broadcast_count")
    daily_count = int(daily_count_raw) if (daily_count_raw and daily_count_raw.isdigit()) else 0

    if stored_day_key != day_key:
        await set_meta("day_key", day_key)
        await set_meta("daily_broadcast_count", "0")
        daily_count = 0

    return {
        "last_broadcast_at": await get_meta("last_broadcast_at"),
        "daily_broadcast_count": daily_count,
        "day_key": day_key,
        "manual_confirmed_day": await get_meta("manual_confirmed_day"),
    }


async def get_post() -> dict:
    pool = await get_db_pool()
    row = await pool.fetchrow(
        "SELECT source_chat_id, source_message_id, storage_chat_id, storage_message_ids, has_media, media_group_id, contact_token FROM post WHERE id = 1"
    )
    if not row:
        return {
            "source_chat_id": None,
            "source_message_id": None,
            "storage_chat_id": None,
            "source_message_ids": [],
            "has_media": False,
            "media_group_id": None,
            "contact_token": None,
        }
    storage_message_ids = list(row["storage_message_ids"] or [])
    if not storage_message_ids and row["source_message_id"] is not None:
        storage_message_ids = [row["source_message_id"]]
    return {
        "source_chat_id": row["source_chat_id"],
        "source_message_id": row["source_message_id"],
        "storage_chat_id": row["storage_chat_id"],
        "source_message_ids": storage_message_ids,
        "storage_message_ids": storage_message_ids,
        "has_media": bool(row["has_media"]),
        "media_group_id": row["media_group_id"],
        "contact_token": row["contact_token"],
    }


async def save_post(
    storage_chat_id: int,
    storage_message_ids: list[int],
    has_media: bool,
    media_group_id: Optional[str],
    contact_token: Optional[str],
) -> None:
    pool = await get_db_pool()
    await pool.execute(
        """
        UPDATE post
        SET source_chat_id = $1,
            source_message_id = $2,
            storage_chat_id = $1,
            storage_message_ids = $3::BIGINT[],
            has_media = $4,
            media_group_id = $5,
            contact_token = $6
        WHERE id = 1
        """,
        storage_chat_id,
        (storage_message_ids[0] if storage_message_ids else None),
        storage_message_ids,
        int(has_media),
        media_group_id,
        contact_token,
    )


async def _get_buyer_reply_source(which: str) -> tuple[Optional[int], Optional[int]]:
    pool = await get_db_pool()
    if which == "pre":
        row = await pool.fetchrow(
            "SELECT buyer_pre_source_chat_id, buyer_pre_source_message_id FROM bot_settings WHERE id = 1"
        )
    else:
        row = await pool.fetchrow(
            "SELECT buyer_post_source_chat_id, buyer_post_source_message_id FROM bot_settings WHERE id = 1"
        )
    if not row:
        return None, None
    chat_id = int(row[0]) if row[0] is not None else None
    message_id = int(row[1]) if row[1] is not None else None
    return chat_id, message_id


async def get_buyer_reply_pre_text() -> Optional[str]:
    pool = await get_db_pool()
    value = await pool.fetchval("SELECT buyer_reply_pre_text FROM bot_settings WHERE id = 1")
    if value is None:
        return None
    normalized = str(value).strip()
    return normalized or None


async def get_buyer_reply_post_text() -> Optional[str]:
    pool = await get_db_pool()
    value = await pool.fetchval("SELECT buyer_reply_post_text FROM bot_settings WHERE id = 1")
    if value is None:
        return None
    normalized = str(value).strip()
    return normalized or None


async def save_buyer_reply_pre_source(*, source_chat_id: int, source_message_id: int) -> None:
    pool = await get_db_pool()
    await pool.execute(
        """
        INSERT INTO bot_settings (id, buyer_pre_source_chat_id, buyer_pre_source_message_id)
        VALUES (1, $1, $2)
        ON CONFLICT (id)
        DO UPDATE SET buyer_pre_source_chat_id = excluded.buyer_pre_source_chat_id,
                      buyer_pre_source_message_id = excluded.buyer_pre_source_message_id
        """,
        int(source_chat_id),
        int(source_message_id),
    )


async def save_buyer_reply_post_source(*, source_chat_id: int, source_message_id: int) -> None:
    pool = await get_db_pool()
    await pool.execute(
        """
        INSERT INTO bot_settings (id, buyer_post_source_chat_id, buyer_post_source_message_id)
        VALUES (1, $1, $2)
        ON CONFLICT (id)
        DO UPDATE SET buyer_post_source_chat_id = excluded.buyer_post_source_chat_id,
                      buyer_post_source_message_id = excluded.buyer_post_source_message_id
        """,
        int(source_chat_id),
        int(source_message_id),
    )


async def get_cooldown_remaining(user_id: int) -> int:
    pool = await get_db_pool()
    row = await pool.fetchrow(
        """
        SELECT GREATEST(0, CEIL(EXTRACT(EPOCH FROM (next_allowed_at - NOW())))::INT) AS remaining
        FROM buyer_contact_cooldown
        WHERE user_id = $1
        """,
        user_id,
    )
    if not row:
        return 0
    return int(row["remaining"] or 0)


async def set_next_allowed(user_id: int, cooldown_seconds: int) -> None:
    pool = await get_db_pool()
    await pool.execute(
        """
        INSERT INTO buyer_contact_cooldown(user_id, next_allowed_at)
        VALUES ($1, NOW() + ($2::INT * INTERVAL '1 second'))
        ON CONFLICT(user_id)
        DO UPDATE SET next_allowed_at = excluded.next_allowed_at
        """,
        user_id,
        max(0, cooldown_seconds),
    )


async def get_buyer_state(user_id: int) -> dict[str, object]:
    pool = await get_db_pool()
    row = await pool.fetchrow(
        """
        SELECT awaiting_contact_button, last_button_nudge_at
        FROM buyer_state
        WHERE user_id = $1
        """,
        int(user_id),
    )
    if not row:
        return {
            "awaiting_contact_button": False,
            "last_button_nudge_at": None,
        }
    return {
        "awaiting_contact_button": bool(row["awaiting_contact_button"]),
        "last_button_nudge_at": row["last_button_nudge_at"],
    }


async def set_buyer_awaiting_contact_button(user_id: int, value: bool) -> None:
    pool = await get_db_pool()
    await pool.execute(
        """
        INSERT INTO buyer_state(user_id, awaiting_contact_button)
        VALUES ($1, $2)
        ON CONFLICT (user_id)
        DO UPDATE SET awaiting_contact_button = excluded.awaiting_contact_button
        """,
        int(user_id),
        bool(value),
    )


async def update_buyer_last_button_nudge_at(user_id: int, when: datetime | None = None) -> None:
    pool = await get_db_pool()
    target_time = when or datetime.now(timezone.utc)
    await pool.execute(
        """
        INSERT INTO buyer_state(user_id, last_button_nudge_at)
        VALUES ($1, $2)
        ON CONFLICT (user_id)
        DO UPDATE SET last_button_nudge_at = excluded.last_button_nudge_at
        """,
        int(user_id),
        target_time,
    )


async def try_touch_buyer_button_nudge_cooldown(user_id: int, cooldown_seconds: int = 30) -> bool:
    pool = await get_db_pool()
    updated = await pool.fetchval(
        """
        INSERT INTO buyer_state(user_id, last_button_nudge_at)
        VALUES ($1, NOW())
        ON CONFLICT (user_id)
        DO UPDATE
        SET last_button_nudge_at = NOW()
        WHERE buyer_state.last_button_nudge_at IS NULL
           OR buyer_state.last_button_nudge_at <= NOW() - ($2::INT * INTERVAL '1 second')
        RETURNING 1
        """,
        int(user_id),
        max(0, int(cooldown_seconds)),
    )
    return bool(updated)


async def create_userbot_task(
    storage_chat_id: int,
    storage_message_ids: list[int],
    target_chat_ids: list[int] | None,
    run_at: datetime,
    workspace_key: str = "main",
) -> Optional[int]:
    pool = await get_db_pool()
    await ensure_userbot_tasks_schema(pool)
    invalidate_column_cache()
    return await insert_userbot_task(
        pool,
        storage_chat_id,
        storage_message_ids,
        target_chat_ids,
        run_at,
        workspace_key,
    )


async def find_schedule(schedule_type: str, time_text: Optional[str], weekday: Optional[int]) -> Optional[int]:
    pool = await get_db_pool()
    return await pool.fetchval(
        """
        SELECT id
        FROM schedules
        WHERE schedule_type = $1
          AND enabled = TRUE
          AND time_text IS NOT DISTINCT FROM $2
          AND weekday IS NOT DISTINCT FROM $3
        LIMIT 1
        """,
        schedule_type,
        time_text,
        weekday,
    )


async def add_schedule(schedule_type: str, time_text: Optional[str], weekday: Optional[int]) -> Optional[int]:
    pool = await get_db_pool()
    row = await pool.fetchrow(
        """
        INSERT INTO schedules(schedule_type, time_text, weekday, enabled, created_at)
        VALUES ($1, $2, $3, TRUE, $4)
        ON CONFLICT (schedule_type, COALESCE(time_text, ''), COALESCE(weekday, -1)) DO NOTHING
        RETURNING id
        """,
        schedule_type,
        time_text,
        weekday,
        datetime.now(TZ).isoformat(),
    )
    return row["id"] if row else None


async def get_schedules() -> list[dict]:
    pool = await get_db_pool()
    rows = await pool.fetch(
        """
        SELECT id, schedule_type, time_text, weekday
        FROM schedules
        WHERE enabled = TRUE
        ORDER BY schedule_type, weekday NULLS FIRST, time_text
        """
    )
    return [
        {"id": row["id"], "schedule_type": row["schedule_type"], "time_text": row["time_text"], "weekday": row["weekday"]}
        for row in rows
    ]


async def get_schedule(schedule_id: int) -> Optional[dict]:
    pool = await get_db_pool()
    row = await pool.fetchrow(
        "SELECT id, schedule_type, time_text, weekday FROM schedules WHERE id = $1 AND enabled = TRUE",
        schedule_id,
    )
    if not row:
        return None
    return {"id": row["id"], "schedule_type": row["schedule_type"], "time_text": row["time_text"], "weekday": row["weekday"]}


async def update_schedule_time(schedule_id: int, time_text: str) -> None:
    pool = await get_db_pool()
    try:
        await pool.execute("UPDATE schedules SET time_text = $1 WHERE id = $2", time_text, schedule_id)
    except asyncpg.UniqueViolationError:
        raise ValueError("duplicate_schedule")


async def delete_schedule(schedule_id: int) -> None:
    pool = await get_db_pool()
    await pool.execute("DELETE FROM schedules WHERE id = $1", schedule_id)

def parse_time(value: str) -> Optional[str]:
    try:
        parsed = datetime.strptime(value.strip(), "%H:%M")
        return parsed.strftime("%H:%M")
    except ValueError:
        return None


def parse_iso_datetime(value: Optional[str]) -> Optional[datetime]:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value)
        if parsed.tzinfo is None:
            return parsed.replace(tzinfo=timezone.utc)
        return parsed
    except ValueError:
        return None


def format_admin_datetime(value: Optional[str | datetime]) -> str:
    if value is None:
        return "-"

    parsed: Optional[datetime]
    if isinstance(value, datetime):
        parsed = value
    else:
        parsed = parse_iso_datetime(value)

    if parsed is None:
        return "-"

    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)

    return parsed.astimezone(TZ).strftime("%Y-%m-%d %H:%M:%S") + f" ({TZ.key})"


def is_chat_ready_by_activity(chat: dict) -> bool:
    if chat["last_bot_post_msg_id"] is None or chat.get("last_success_post_at") is None:
        return True
    return chat["user_messages_since_last_post"] >= MIN_USER_MESSAGES_BETWEEN_POSTS


def has_privacy_mode_symptoms(chats: list[dict]) -> bool:
    if not chats:
        return False
    active_chats = [c for c in chats if not c["disabled"]]
    if not active_chats:
        return False
    return all(
        c["last_bot_post_msg_id"] is not None and c["user_messages_since_last_post"] == 0
        for c in active_chats
    )


def is_quiet_hours_now() -> bool:
    start = parse_time(QUIET_HOURS_START)
    end = parse_time(QUIET_HOURS_END)
    if not start or not end:
        return False

    now_local = datetime.now(TZ).time()
    start_t = datetime.strptime(start, "%H:%M").time()
    end_t = datetime.strptime(end, "%H:%M").time()

    if start_t <= end_t:
        return start_t <= now_local < end_t
    return now_local >= start_t or now_local < end_t


def schedule_label(item: dict) -> str:
    if item["schedule_type"] == "daily":
        return f"📅 Ежедневно {item['time_text']}"
    if item["schedule_type"] == "hourly":
        return "🕐 Каждый час"
    weekdays = ["Пн", "Вт", "Ср", "Чт", "Пт", "Сб", "Вс"]
    day_name = weekdays[item["weekday"]] if item["weekday"] is not None else "?"
    return f"📆 {day_name} {item['time_text']}"


def _generate_contact_token() -> str:
    return uuid.uuid4().hex[:16]


def _resolve_bot_username() -> str:
    return BOT_USERNAME or CONFIGURED_BOT_USERNAME


def _resolve_worker_contact_bot_username() -> str:
    return _resolve_bot_username() or DEFAULT_WORKER_CONTACT_BOT_USERNAME


def _worker_contact_link_html() -> str:
    return f'👉 <a href="https://t.me/{_resolve_worker_contact_bot_username()}"><b>{WORKER_CONTACT_LINK_TEXT}</b></a>'


def _append_worker_contact_html(text: Optional[str]) -> str:
    body = (text or "").strip()
    if WORKER_CONTACT_LINK_TEXT.casefold() in body.casefold():
        return body
    suffix = _worker_contact_link_html()
    if not body:
        return suffix
    return f"{body}\n\n{suffix}"


def _contains_contact_cta(text: Optional[str], *, bot_username: str = "") -> bool:
    if not text:
        return False
    lowered = text.lower()
    if CONTACT_CTA_TEXT.casefold() in text.casefold():
        return True
    if "start=contact_" in lowered:
        return True
    normalized_bot_username = _normalize_username(bot_username)
    if normalized_bot_username and f"@{normalized_bot_username}" in lowered and "продав" in lowered:
        return True
    return text.rstrip().casefold().endswith("написать продавцу")


def _build_contact_cta_entities(prefix_text: str, cta_text: str, contact_url: str) -> list[MessageEntity]:
    def _utf16_len(value: str) -> int:
        return len(value.encode("utf-16-le")) // 2

    offset = _utf16_len(prefix_text)
    return [
        MessageEntity(
            type="text_link",
            offset=offset,
            length=_utf16_len(cta_text),
            url=contact_url,
        )
    ]


def build_contact_cta(
    content_text: str,
    original_entities: Optional[list[MessageEntity]],
    token: str,
    *,
    bot_username: str,
    seller_username: str,
    mode: str = "mention",
    force_cta_only: bool = False,
    include_start_hint: bool = False,
) -> tuple[str, list[MessageEntity], bool]:
    _ = (token, bot_username, seller_username, mode, include_start_hint)
    base_text = "" if force_cta_only else (content_text or "")
    base_entities: list[MessageEntity] = [] if force_cta_only else list(original_entities or [])
    return base_text, base_entities, False


def _merge_entities(original_entities: Optional[list[MessageEntity]], extra_entities: list[MessageEntity]) -> list[MessageEntity]:
    merged: list[MessageEntity] = []
    if original_entities:
        merged.extend(original_entities)
    merged.extend(extra_entities)
    return merged


_BANNED_URL_SUBSTRINGS = ("http://", "https://", "t.me/")
_BANNED_URL_PATTERN = re.compile(r"https?://\S+|t\.me/\S+", re.IGNORECASE)


def _has_banned_url(text: str) -> bool:
    lowered = (text or "").lower()
    return any(item in lowered for item in _BANNED_URL_SUBSTRINGS)


def _sanitize_text_without_urls(text: str) -> str:
    cleaned = _BANNED_URL_PATTERN.sub("", text or "")
    cleaned = re.sub(r"[ \t]{2,}", " ", cleaned)
    cleaned = re.sub(r"\n{3,}", "\n\n", cleaned)
    return cleaned.strip()


def _drop_text_link_entities(entities: Optional[list[MessageEntity]]) -> list[MessageEntity]:
    return [entity for entity in (entities or []) if entity.type != "text_link"]


def _ensure_safe_publish_text(
    text: str,
    entities: Optional[list[MessageEntity]],
    *,
    fallback_text: str,
    fallback_entities: Optional[list[MessageEntity]],
    context: str,
) -> tuple[str, list[MessageEntity]]:
    if not _has_banned_url(text):
        return text, list(entities or [])

    safe_text = _sanitize_text_without_urls(fallback_text)
    if not safe_text:
        safe_text = "✉️ Для связи напишите администратору"
    safe_entities = _drop_text_link_entities(fallback_entities)
    logger.warning("Unsafe URL detected in %s; switched to fallback text without URL/text_link.", context)
    return safe_text, safe_entities


async def _send_buyer_reply(user_id: int) -> None:
    source_chat_id, source_message_id = await _get_buyer_reply_source("post")
    if source_chat_id and source_message_id:
        await bot.copy_message(chat_id=user_id, from_chat_id=source_chat_id, message_id=source_message_id)
        return
    post_text = await _get_buyer_post_reply_text()
    await bot.send_message(user_id, post_text)


async def _get_buyer_post_reply_text() -> str:
    return await get_buyer_reply_post_text() or DEFAULT_BUYER_REPLY_POST_TEXT


async def send_buyer_pre_reply(chat_id: int) -> None:
    source_chat_id, source_message_id = await _get_buyer_reply_source("pre")
    if source_chat_id and source_message_id:
        await bot.copy_message(
            chat_id=chat_id,
            from_chat_id=source_chat_id,
            message_id=source_message_id,
            reply_markup=buyer_contact_inline_keyboard(),
        )
        return
    pre_text = await get_buyer_reply_pre_text()
    await bot.send_message(
        chat_id,
        pre_text or DEFAULT_BUYER_REPLY_PRE_TEXT,
        reply_markup=buyer_contact_inline_keyboard(),
    )


async def _send_post_with_cta(
    source_message: Message,
    storage_chat_id: int,
    token: str,
    force_cta_only: bool = False,
) -> int:
    bot_username = _resolve_bot_username()

    raw_text = source_message.text or ""
    raw_caption = source_message.caption or ""
    has_media = bool(source_message.media_group_id or source_message.photo or source_message.video or source_message.document or source_message.animation)
    content_text = raw_caption if has_media else raw_text
    original_entities = list(source_message.caption_entities or []) if has_media else list(source_message.entities or [])

    if not force_cta_only and _contains_contact_cta(content_text, bot_username=bot_username):
        copied = await bot.copy_message(
            chat_id=storage_chat_id,
            from_chat_id=source_message.chat.id,
            message_id=source_message.message_id,
        )
        return copied.message_id

    cta_mode = "deep_link" if CONTACT_CTA_MODE == "deep_link" and bot_username else "mention"
    updated, entities, _ = build_contact_cta(
        content_text,
        original_entities,
        token,
        bot_username=bot_username,
        seller_username=SELLER_USERNAME,
        mode=cta_mode,
        force_cta_only=force_cta_only,
    )
    fallback_text, fallback_entities, _ = build_contact_cta(
        content_text,
        original_entities,
        token,
        bot_username=bot_username,
        seller_username=SELLER_USERNAME,
        mode="mention",
        force_cta_only=force_cta_only,
    )
    updated, entities = _ensure_safe_publish_text(
        updated,
        entities,
        fallback_text=fallback_text,
        fallback_entities=fallback_entities,
        context="single-message publish",
    )

    if has_media:
        copied = await bot.copy_message(
            chat_id=storage_chat_id,
            from_chat_id=source_message.chat.id,
            message_id=source_message.message_id,
            caption=updated,
            caption_entities=entities,
        )
    else:
        copied = await bot.send_message(storage_chat_id, updated, entities=entities)
    return copied.message_id



async def send_post_preview(message: Message) -> None:
    post = await get_post()
    storage_chat_id = post["storage_chat_id"] or post["source_chat_id"]
    storage_message_ids = post["storage_message_ids"]

    if not storage_chat_id or not storage_message_ids:
        await message.answer("Текущий пост:\n\n(пусто)")
        return

    # Используем forward вместо copy_message — так сохраняются премиум-эмодзи,
    # форматирование и весь оригинальный контент без изменений.
    for message_id in storage_message_ids:
        try:
            await bot.forward_message(
                chat_id=message.chat.id,
                from_chat_id=storage_chat_id,
                message_id=message_id,
            )
        except (TelegramBadRequest, TelegramForbiddenError) as exc:
            logger.warning(
                "send_post_preview forward failed chat_id=%s from_chat_id=%s message_id=%s: %s — fallback to copy",
                message.chat.id,
                storage_chat_id,
                message_id,
                exc,
            )
            # Fallback: если форвард недоступен — копируем
            await bot.copy_message(
                chat_id=message.chat.id,
                from_chat_id=storage_chat_id,
                message_id=message_id,
            )




async def _delete_previous_storage_post(
    storage_chat_id: int,
    previous_storage_chat_id: Optional[int],
    previous_storage_message_ids: list[int],
) -> list[str]:
    warnings: list[str] = []
    if not previous_storage_message_ids:
        return warnings

    delete_chat_id = previous_storage_chat_id or storage_chat_id
    pool = await get_db_pool()
    active_rows = await pool.fetch(
        """
        SELECT storage_message_ids
        FROM userbot_tasks
        WHERE status IN ('pending', 'processing')
          AND storage_chat_id = $1
          AND COALESCE(workspace_key, 'main') = 'main'
        """,
        delete_chat_id,
    )
    active_ids: set[int] = set()
    for row in active_rows:
        for msg_id in row["storage_message_ids"] or []:
            active_ids.add(int(msg_id))

    for previous_storage_message_id in previous_storage_message_ids:
        msg_id = int(previous_storage_message_id)

        if msg_id in active_ids:
            warnings.append("⚠️ Старый пост не удалён: используется активной рассылкой")
            logger.info(
                "Skipping previous storage post deletion because task is active chat_id=%s message_id=%s",
                delete_chat_id,
                msg_id,
            )
            continue

        logger.info(
            "Trying to delete previous storage post chat_id=%s message_id=%s",
            delete_chat_id,
            msg_id,
        )
        try:
            await bot.delete_message(chat_id=delete_chat_id, message_id=msg_id)
        except (TelegramBadRequest, TelegramForbiddenError) as exc:
            warnings.append(f"⚠️ Старый пост не удалён: {exc}")
            logger.warning(
                "Skipping previous storage post deletion chat_id=%s message_id=%s: %s",
                delete_chat_id,
                msg_id,
                exc,
            )
    return warnings


async def _pin_storage_post(storage_chat_id: int, old_message_ids: list[int], new_message_ids: list[int]) -> Optional[str]:
    old_first_id = int(old_message_ids[0]) if old_message_ids else None
    new_first_id = int(new_message_ids[0]) if new_message_ids else None
    warning_message: Optional[str] = None
    if not new_first_id:
        return None

    if old_first_id:
        try:
            await bot.unpin_chat_message(chat_id=storage_chat_id, message_id=old_first_id)
        except TelegramBadRequest as exc:
            if "message to unpin not found" in str(exc).lower():
                logger.info(
                    "Storage message already absent while unpinning chat_id=%s message_id=%s: %s",
                    storage_chat_id,
                    old_first_id,
                    exc,
                )
            else:
                logger.warning(
                    "Failed to unpin storage post chat_id=%s message_id=%s: %s",
                    storage_chat_id,
                    old_first_id,
                    exc,
                )
                warning_message = "⚠️ Не смог открепить старое закрепление"
        except TelegramForbiddenError as exc:
            logger.warning(
                "Failed to unpin storage post due to missing rights chat_id=%s message_id=%s: %s",
                storage_chat_id,
                old_first_id,
                exc,
            )
            warning_message = "⚠️ Не смог открепить старое закрепление: нет прав"

    try:
        await bot.pin_chat_message(
            chat_id=storage_chat_id,
            message_id=new_first_id,
            disable_notification=True,
        )
    except TelegramForbiddenError:
        return "⚠️ Не смог закрепить: нет прав"
    except TelegramBadRequest as exc:
        logger.warning("Pin storage post failed chat_id=%s message_id=%s: %s", storage_chat_id, new_first_id, exc)
        return "⚠️ Не смог закрепить: нет прав"
    return warning_message


async def _publish_post_messages(messages: list[Message], state: FSMContext, media_group_id: Optional[str]) -> None:
    _ = media_group_id
    if not messages:
        return

    storage_chat_id = await get_storage_chat_id()
    if storage_chat_id == 0:
        await messages[-1].answer("Ошибка: STORAGE_CHAT_ID не настроен.")
        return

    sorted_messages = sorted(messages, key=lambda msg: msg.message_id)

    # Оригинальное сообщение не редактируем — юзербот форвардит его как есть,
    # поэтому caption любой длины и премиум-эмодзи сохраняются без изменений.
    caption_trimmed = False
    for msg in sorted_messages:
        caption = msg.caption or ""
        if len(caption) > STORAGE_CAPTION_SAFE_LIMIT:
            logger.info(
                "storage_post caption length=%s exceeds safe limit=%s, "
                "skipping trim — userbot will forward original intact "
                "chat_id=%s message_id=%s",
                len(caption),
                STORAGE_CAPTION_SAFE_LIMIT,
                msg.chat.id,
                msg.message_id,
            )

    storage_message_ids = [int(msg.message_id) for msg in sorted_messages]

    first_message = sorted_messages[0]
    has_media = bool(first_message.photo or first_message.video or first_message.animation or first_message.document)
    previous_post = await get_post()
    previous_storage_chat_id = previous_post.get("storage_chat_id") or previous_post.get("source_chat_id")
    previous_storage_message_ids = [int(i) for i in (previous_post.get("storage_message_ids") or previous_post.get("source_message_ids") or [])]

    try:
        deletion_warnings = await _delete_previous_storage_post(
            storage_chat_id=storage_chat_id,
            previous_storage_chat_id=int(previous_storage_chat_id) if previous_storage_chat_id else None,
            previous_storage_message_ids=previous_storage_message_ids,
        )
        await set_last_storage_messages(storage_chat_id, storage_message_ids)
        await save_post(
            storage_chat_id=storage_chat_id,
            storage_message_ids=storage_message_ids,
            has_media=has_media,
            media_group_id=str(first_message.media_group_id) if first_message.media_group_id else None,
            contact_token=None,
        )
        logger.info(
            "saved storage post chat_id=%s ids=%s media_group_id=%s",
            storage_chat_id,
            storage_message_ids,
            media_group_id,
        )
    except Exception as exc:
        logger.exception("Failed to persist storage metadata")
        await messages[-1].answer(f"❌ Не удалось сохранить пост в БД: {exc}")
        return

    pin_warning: Optional[str] = None
    try:
        pin_warning = await _pin_storage_post(storage_chat_id, previous_storage_message_ids, storage_message_ids)
        logger.info("pinned storage post chat_id=%s first_message_id=%s", storage_chat_id, storage_message_ids[0])
    except Exception as exc:
        logger.warning("Failed to pin/unpin storage post chat_id=%s: %s", storage_chat_id, exc)
        pin_warning = f"⚠️ Не смог закрепить/открепить: {exc}"

    await _handle_storage_post_success(
        messages=messages,
        state=state,
        media_group_id=media_group_id,
        storage_chat_id=storage_chat_id,
        storage_message_ids=storage_message_ids,
        caption_trimmed=caption_trimmed,
        pin_warning=pin_warning,
        deletion_warnings=deletion_warnings,
    )


async def _handle_storage_post_success(
    *,
    messages: list[Message],
    state: FSMContext,
    media_group_id: Optional[str],
    storage_chat_id: int,
    storage_message_ids: list[int],
    caption_trimmed: bool,
    pin_warning: Optional[str],
    deletion_warnings: list[str],
) -> None:
    await state.clear()
    state_after = await state.get_state()
    logger.info(
        "storage_post state cleared chat_id=%s user_id=%s media_group_id=%s state_after=%s",
        messages[-1].chat.id,
        messages[-1].from_user.id if messages[-1].from_user else None,
        media_group_id,
        state_after,
    )

    response_lines = [f"✅ Сохранено. {pin_warning}" if pin_warning else "✅ Сохранено и закреплено"]
    if caption_trimmed:
        response_lines.append(
            f"ℹ️ Подпись была автоматически сокращена до {STORAGE_CAPTION_SAFE_LIMIT} символов, чтобы избежать ошибки Telegram."
        )
    response_lines.append("Для отправки ипользуйте: ✅ Запустить рассылку")
    if deletion_warnings:
        response_lines.extend(dict.fromkeys(deletion_warnings))

    if CREATE_POST_AUTO_QUEUE_USERBOT and DELIVERY_MODE == "userbot":
        run_at = datetime.now(timezone.utc)
        target_chat_ids_to_store = TARGET_CHAT_IDS if TARGET_CHAT_IDS else None
        task_id = await create_userbot_task(storage_chat_id, storage_message_ids, target_chat_ids_to_store, run_at)
        if task_id:
            response_lines.append("ℹ️ Userbot-задача автоматически поставлена в очередь.")
        else:
            response_lines.append("ℹ️ Аналогичная userbot-задача уже есть в очереди.")

    await messages[-1].answer("\n".join(response_lines), reply_markup=storage_idle_kb())
    await send_post_actions(messages[-1])



async def _flush_media_group(media_group_id: str, state: FSMContext) -> None:
    buffer_data = media_group_buffers.pop(media_group_id, None)
    if not buffer_data:
        logger.info("storage_post flush skipped media_group_id=%s (buffer missing)", media_group_id)
        return
    messages = buffer_data.get("messages", [])
    logger.info("storage_post flush media_group_id=%s messages=%s", media_group_id, len(messages))
    await _publish_post_messages(messages, state, media_group_id=media_group_id)

async def send_schedule_list(message: Message) -> None:
    schedules = await get_schedules()
    title = "Расписания:" if schedules else "Расписаний пока нет."
    rows = []
    for item in schedules:
        rows.append(
            [
                InlineKeyboardButton(
                    text=schedule_label(item), callback_data=f"schedule:item:{item['id']}"
                )
            ]
        )
    rows.append([InlineKeyboardButton(text="➕ Добавить ещё", callback_data="schedule:add_time")])
    rows.append([InlineKeyboardButton(text="⬅️ Назад", callback_data="schedule:back_to_post")])
    await send_with_storage_guard(message, title, reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))


async def send_edit_post_menu(message: Message) -> None:
    await send_with_storage_guard(
        message,
        "Что вы хотите изменить?",
        reply_markup=InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="⏰ Изменить время", callback_data="edit:time")],
                [InlineKeyboardButton(text="📝 Изменить пост", callback_data="edit:post")],
                [InlineKeyboardButton(text="⬅️ Назад", callback_data="edit:back")],
            ]
        ),
    )


@dp.callback_query(F.data == "edit:menu")
async def edit_menu_callback(callback: CallbackQuery, state: FSMContext):
    if not callback.message or not is_admin_user(callback.from_user.id):
        await callback.answer("Недоступно", show_alert=True)
        return
    await state.clear()
    await send_edit_post_menu(callback.message)
    await callback.answer()


async def send_post_actions(message: Message) -> None:
    await send_post_preview(message)
    await send_with_storage_guard(
        message,
        "Выберите действие:",
        reply_markup=storage_post_actions_keyboard(),
        keyboard_id="storage_post_actions",
    )




async def cancel_active_userbot_tasks() -> int:
    pool = await get_db_pool()
    await ensure_userbot_tasks_schema(pool)
    result = await pool.execute(
        """
        UPDATE userbot_tasks
        SET status = 'canceled',
            last_error = COALESCE(last_error, 'canceled_by_admin')
        WHERE status IN ('pending', 'processing')
          AND COALESCE(workspace_key, 'main') = 'main'
        """
    )
    try:
        return int(str(result).split()[-1])
    except Exception:
        return 0


async def safe_cleanup_storage_posts() -> None:
    post = await get_post()
    storage_chat_id = int(post.get("storage_chat_id") or post.get("source_chat_id") or 0)
    latest_ids = [int(x) for x in (post.get("storage_message_ids") or post.get("source_message_ids") or [])]
    if storage_chat_id == 0:
        return

    pool = await get_db_pool()
    active_rows = await pool.fetch(
        """
        SELECT storage_message_ids
        FROM userbot_tasks
        WHERE status IN ('pending', 'processing')
          AND COALESCE(workspace_key, 'main') = 'main'
        """
    )
    active_ids: set[int] = set()
    for row in active_rows:
        for msg_id in row["storage_message_ids"] or []:
            active_ids.add(int(msg_id))

    rows = await pool.fetch(
        """
        SELECT DISTINCT unnest(storage_message_ids) AS message_id
        FROM userbot_tasks
        WHERE storage_chat_id = $1
          AND COALESCE(workspace_key, 'main') = 'main'
        """,
        storage_chat_id,
    )
    candidate_ids = sorted({int(r["message_id"]) for r in rows if r["message_id"] is not None})
    if latest_ids:
        keep_ids = set(sorted(latest_ids)[-STORAGE_KEEP_LAST_POSTS:])
    else:
        keep_ids = set()

    for message_id in candidate_ids:
        if message_id in active_ids or message_id in keep_ids:
            continue
        try:
            await bot.delete_message(chat_id=storage_chat_id, message_id=message_id)
        except TelegramBadRequest as exc:
            logger.warning("Safe cleanup skipped storage message deletion chat_id=%s message_id=%s: %s", storage_chat_id, message_id, exc)

async def send_admin_report(report: dict) -> None:
    if report.get("errors", 0) <= 0:
        return
    lines = [
        "📊 Отчёт рассылки",
        f"Всего чатов: {report['total_chats']}",
        f"Отправлено: {report['sent']}",
        f"Готовы по активности: {report['activity_ready']}",
        f"Пропущено (5+ сообщений): {report['skipped_by_activity']}",
        f"Пропущено (антидубль): {report['skipped_by_duplicate']}",
        f"Пропущено (выключены): {report['skipped_disabled']}",
        f"Ошибки/права: {report['errors']}",
    ]
    if report.get("privacy_warning"):
        lines.extend(
            [
                "⚠️ Похоже, счётчики сообщений не растут.",
                "Проверьте BotFather → /setprivacy → Disable или выдайте боту права администратора.",
            ]
        )
    await notify_admin("\n".join(lines), level="error")


def should_send_admin_report(report: dict) -> bool:
    return report.get("errors", 0) > 0


async def notify_admin(text: str, level: str = "info"):
    if ADMIN_NOTIFICATIONS == "off":
        return
    if ADMIN_NOTIFICATIONS == "errors" and level != "error":
        return
    try:
        await bot.send_message(ADMIN_ID, text)
    except Exception:
        logger.exception("Failed to notify admin")


async def is_manual_confirmation_required(meta: dict) -> bool:
    if not MANUAL_CONFIRM_FIRST_BROADCAST:
        return False
    if meta['manual_confirmed_day'] == meta['day_key']:
        return False
    return True


async def broadcast_once() -> None:
    post = await get_post()
    source_chat_id = post["storage_chat_id"] or post["source_chat_id"]
    source_message_ids = post["storage_message_ids"] or post["source_message_ids"]

    if not source_chat_id or not source_message_ids:
        logger.info("Broadcast skipped: empty post")
        return

    meta = await get_broadcast_meta()
    if await is_manual_confirmation_required(meta):
        logger.info("Broadcast skipped: waiting manual daily confirmation")
        return

    if is_quiet_hours_now():
        logger.info("Broadcast skipped: quiet hours window")
        return

    if meta['daily_broadcast_count'] >= BROADCAST_MAX_PER_DAY > 0:
        logger.info("Broadcast skipped: daily limit reached")
        return

    last_broadcast_dt = parse_iso_datetime(meta["last_broadcast_at"])
    if last_broadcast_dt:
        delta_seconds = (datetime.now(timezone.utc) - last_broadcast_dt).total_seconds()
        if delta_seconds < GLOBAL_BROADCAST_COOLDOWN_SECONDS:
            logger.info("Broadcast skipped: global cooldown %.1fs", delta_seconds)
            return

    report = {
        "total_chats": 0,
        "sent": 0,
        "activity_ready": 0,
        "skipped_by_activity": 0,
        "skipped_by_duplicate": 0,
        "skipped_disabled": 0,
        "errors": 0,
        "privacy_warning": False,
    }
    broadcast_recorded = False

    if DELIVERY_MODE == "userbot":
        # Явная точка enqueue: задача ставится в очередь именно при запуске рассылки,
        # а не во время /create_post (кроме опционального режима CREATE_POST_AUTO_QUEUE_USERBOT=on).
        await cancel_active_userbot_tasks()
        run_at = datetime.now(timezone.utc)
        target_chat_ids_to_store = TARGET_CHAT_IDS if TARGET_CHAT_IDS else None
        task_id = await create_userbot_task(source_chat_id, source_message_ids, target_chat_ids_to_store, run_at)
        if task_id:
            await save_broadcast_attempt(status="queued", chat_id=None, reason="queued_for_userbot")
            broadcast_recorded = True
            logger.info(
                "Queued userbot task id=%s run_at=%s storage_chat_id=%s msg_ids=%s targets=%s",
                task_id,
                run_at.isoformat(),
                source_chat_id,
                source_message_ids,
                target_chat_ids_to_store if target_chat_ids_to_store is not None else "WORKER_ENV",
            )
            if QUIET_MODE:
                logger.info("Userbot task queued (quiet mode).")
            else:
                await notify_admin("🧾 Userbot-рассылка поставлена в очередь.", level="info")
        else:
            logger.info("Userbot task is already pending/running for this payload")
            if QUIET_MODE:
                logger.info("Duplicate userbot task ignored (quiet mode).")
            else:
                await notify_admin("ℹ️ Такая userbot-задача уже в очереди.", level="info")
    else:
        chats = await get_chat_rows()
        report["total_chats"] = len(chats)
        report["privacy_warning"] = has_privacy_mode_symptoms(chats)

        for chat in chats:
            chat_id = chat["chat_id"]
            if chat["disabled"]:
                report["skipped_disabled"] += 1
                await save_broadcast_attempt(status="skipped", chat_id=chat_id, reason="disabled")
                continue

            if not is_chat_ready_by_activity(chat):
                report["skipped_by_activity"] += 1
                await save_broadcast_attempt(status="skipped", chat_id=chat_id, reason="activity_gate")
                continue
            report["activity_ready"] += 1

            if ANTI_DUPLICATE_HOURS > 0 and chat["last_success_post_at"]:
                last_chat_send = parse_iso_datetime(chat["last_success_post_at"])
                if last_chat_send:
                    hours_since = (datetime.now(timezone.utc) - last_chat_send).total_seconds() / 3600
                    if hours_since < ANTI_DUPLICATE_HOURS:
                        report["skipped_by_duplicate"] += 1
                        await save_broadcast_attempt(status="skipped", chat_id=chat_id, reason="anti_duplicate")
                        continue

            try:
                sent_messages = []
                for source_message_id in source_message_ids:
                    sent = await bot.copy_message(
                        chat_id=chat_id,
                        from_chat_id=source_chat_id,
                        message_id=source_message_id,
                    )
                    sent_messages.append(sent)

                if sent_messages:
                    await mark_chat_send_success(chat_id, sent_messages[-1].message_id)
                await save_broadcast_attempt(status="sent", chat_id=chat_id, reason="ok")
                report["sent"] += 1
                await asyncio.sleep(random.uniform(MIN_SECONDS_BETWEEN_CHATS, MAX_SECONDS_BETWEEN_CHATS))
            except TelegramRetryAfter as exc:
                await asyncio.sleep(exc.retry_after)
                report["errors"] += 1
                await save_broadcast_attempt(status="error", chat_id=chat_id, reason="retry_after", error_text=str(exc))
                logger.warning("RetryAfter for chat %s: %s", chat_id, exc)
            except TelegramForbiddenError as exc:
                await mark_chat_disabled(chat_id, str(exc))
                report["errors"] += 1
                await save_broadcast_attempt(status="error", chat_id=chat_id, reason="forbidden", error_text=str(exc))
                logger.warning("Forbidden for chat %s: %s", chat_id, exc)
            except Exception as exc:
                report["errors"] += 1
                await set_meta(f"last_error_chat_{chat_id}", str(exc)[:500])
                await save_broadcast_attempt(status="error", chat_id=chat_id, reason="exception", error_text=str(exc))
                logger.warning("Failed to send to chat %s: %s", chat_id, exc)

        broadcast_recorded = report["sent"] > 0

    if broadcast_recorded:
        await set_meta("last_broadcast_at", datetime.now(timezone.utc).isoformat())
        await set_meta("daily_broadcast_count", str(meta["daily_broadcast_count"] + 1))

    if should_send_admin_report(report):
        await send_admin_report(report)



def register_schedule_job(item: dict) -> None:
    job_id = f"sched:{item['id']}"
    if scheduler.get_job(job_id):
        scheduler.remove_job(job_id)

    if item["schedule_type"] == "daily" and item["time_text"]:
        hour, minute = map(int, item["time_text"].split(":"))
        trigger = CronTrigger(hour=hour, minute=minute, timezone=TZ)
    elif item["schedule_type"] == "hourly":
        trigger = CronTrigger(minute=0, timezone=TZ)
    elif item["schedule_type"] == "weekly" and item["time_text"] is not None and item["weekday"] is not None:
        hour, minute = map(int, item["time_text"].split(":"))
        trigger = CronTrigger(day_of_week=item["weekday"], hour=hour, minute=minute, timezone=TZ)
    else:
        return

    scheduler.add_job(broadcast_once, trigger=trigger, id=job_id, replace_existing=True)


def remove_schedule_job(schedule_id: int) -> None:
    job_id = f"sched:{schedule_id}"
    if scheduler.get_job(job_id):
        scheduler.remove_job(job_id)


@dp.my_chat_member()
async def track_chat_membership(update: ChatMemberUpdated):
    chat = update.chat
    if chat.type not in {"group", "supergroup"}:
        return

    old_status = update.old_chat_member.status
    new_status = update.new_chat_member.status

    if new_status in {"member", "administrator", "creator"}:
        await save_chat(chat.id)
    elif new_status in {"left", "kicked"} and old_status in {"member", "administrator", "creator"}:
        await remove_chat(chat.id)


@dp.message(F.chat.type.in_({"group", "supergroup"}) & ~F.text.regexp(r"^/"))
async def remember_chat_from_messages(message: Message, state: FSMContext):
    if is_storage_chat(message.chat.id):
        raise SkipHandler()

    if await state.get_state() == AdminStates.waiting_storage_post.state:
        logger.info(
            "remember_chat_from_messages skip due to waiting_storage_post chat_id=%s msg_id=%s",
            message.chat.id,
            message.message_id,
        )
        raise SkipHandler()

    await save_chat(message.chat.id)

    if not message.from_user:
        return
    if message.from_user.is_bot:
        return
    if BOT_ID and message.from_user.id == BOT_ID:
        return

    await increment_user_message_counter(message.chat.id)


@dp.message(F.text == "📊 Статус")
async def admin_status(message: Message):
    if int(message.chat.id) == int(STORAGE_CHAT_ID):
        await message.answer("⚠️ Эти кнопки работают только в личке с ботом.")
        return

    if not ensure_admin(message):
        return

    meta = await get_broadcast_meta()
    total = 0
    disabled = 0
    active_ready = 0
    blocked_by_activity = 0
    privacy_warning = False

    if DELIVERY_MODE != "userbot":
        chats = await get_chat_rows()
        total = len(chats)
        disabled = sum(1 for c in chats if c["disabled"])
        active_ready = sum(
            1
            for c in chats
            if not c["disabled"] and is_chat_ready_by_activity(c)
        )
        blocked_by_activity = sum(
            1
            for c in chats
            if not c["disabled"] and not is_chat_ready_by_activity(c)
        )
        privacy_warning = has_privacy_mode_symptoms(chats)

    recent_attempts = await get_recent_broadcast_attempts(limit=5)

    attempt_lines = []
    for item in recent_attempts:
        at = format_admin_datetime(item["created_at"])
        chat_text = str(item["chat_id"]) if item["chat_id"] is not None else "-"
        reason = item["reason"] or "-"
        err = f" ({item['error_text'][:80]})" if item.get("error_text") else ""
        attempt_lines.append(f"• {at} | chat {chat_text} | {item['status']} | {reason}{err}")

    warning_lines = []
    if privacy_warning:
        warning_lines = [
            "⚠️ Похоже, бот не видит сообщения в чатах (privacy mode).",
            "Подсказка: BotFather → /setprivacy → Disable или выдайте боту админ-права.",
        ]

    lines = [
        "📊 Статус рассылки",
        f"Режим доставки: {DELIVERY_MODE}",
        f"Глобальная пауза: {GLOBAL_BROADCAST_COOLDOWN_SECONDS} сек.",
        f"Лимит запусков/сутки: {BROADCAST_MAX_PER_DAY}",
        f"Запусков сегодня: {meta['daily_broadcast_count']}",
        f"Последняя рассылка ({TZ.key}): {format_admin_datetime(meta['last_broadcast_at'])}",
        f"Тихие часы: {parse_time(QUIET_HOURS_START) or '-'} → {parse_time(QUIET_HOURS_END) or '-'}",
    ]

    if DELIVERY_MODE == "userbot":
        targets_source = await detect_userbot_targets_source()
        lines.append(f"Targets source: {targets_source}")
        stats = await userbot_targets_stats()
        if stats is not None:
            lines.append(
                f"userbot targets: total={stats['total']} enabled={stats['enabled']} disabled={stats['disabled']}"
            )
            for item in stats["recent_disabled"]:
                lines.append(f"• disabled {item['chat_id']}: {item['last_error'][:80]}")
    else:
        lines.extend([
            f"Всего чатов: {total}",
            f"Отключено: {disabled}",
            f"Готовы по правилу активности: {active_ready}",
            f"Заблокированы правилом активности: {blocked_by_activity}",
            *warning_lines,
        ])

    lines.extend([
        "",
        "Последние попытки рассылки:",
        *(attempt_lines or ["• пока нет"]),
    ])

    await message.answer("\n".join(lines))


@dp.message(F.text == "ℹ️ Информация о посте")
async def post_info(message: Message, state: FSMContext):
    if int(message.chat.id) == int(STORAGE_CHAT_ID):
        await message.answer("⚠️ Эти кнопки работают только в личке с ботом.")
        return

    if not ensure_admin(message):
        await message.answer("Нет доступа")
        return

    logger.info(
        "HANDLER post_info fired chat_id=%s user_id=%s message_id=%s",
        message.chat.id,
        message.from_user.id if message.from_user else None,
        message.message_id,
    )

    try:
        post = await get_post()
    except Exception:
        logger.exception("post_info: failed to read post from DB")
        await message.answer("❌ Не удалось прочитать пост из БД. Попробуйте ещё раз позже.")
        return

    storage_chat_id = post["storage_chat_id"] or post["source_chat_id"]
    storage_message_ids = post["storage_message_ids"]

    if not storage_chat_id or not storage_message_ids:
        await message.answer("❌ Пост ещё не создан. Создайте его в Storage командой /create_post")
        return

    first_message_id = storage_message_ids[0]
    internal_id = abs(storage_chat_id) - 1000000000000
    storage_url = f"https://t.me/c/{internal_id}/{first_message_id}"
    storage_button = InlineKeyboardMarkup(
        inline_keyboard=[[InlineKeyboardButton(text="🔗 Открыть в Storage", url=storage_url)]]
    )

    if len(storage_message_ids) == 1:
        try:
            await bot.copy_message(
                chat_id=message.chat.id,
                from_chat_id=storage_chat_id,
                message_id=first_message_id,
                reply_markup=storage_button,
            )
        except TelegramBadRequest as e:
            if "caption is too long" in str(e).lower():
                await message.answer(
                    "⚠️ Не удалось скопировать пост: слишком длинная подпись (caption). "
                    "Сократите подпись медиа в Storage."
                )
            else:
                logger.exception(
                    "post_info: copy_message failed chat_id=%s from_chat_id=%s message_id=%s",
                    message.chat.id,
                    storage_chat_id,
                    first_message_id,
                )
                await message.answer("❌ Не удалось скопировать пост из Storage. Проверьте доступ бота к Storage.")
                return
        except Exception:
            logger.exception(
                "post_info: copy_message failed chat_id=%s from_chat_id=%s message_id=%s",
                message.chat.id,
                storage_chat_id,
                first_message_id,
            )
            await message.answer("❌ Не удалось скопировать пост из Storage. Проверьте доступ бота к Storage.")
            return

        await send_post_info_card(message, len(storage_message_ids), edit_message=False)
        return

    last_copied_message: Optional[Message] = None
    for message_id in storage_message_ids:
        try:
            last_copied_message = await bot.copy_message(
                chat_id=message.chat.id,
                from_chat_id=storage_chat_id,
                message_id=message_id,
            )
        except TelegramBadRequest as e:
            if "caption is too long" in str(e).lower():
                await message.answer(
                    "⚠️ Не удалось скопировать пост: слишком длинная подпись (caption). "
                    "Сократите подпись медиа в Storage."
                )
                continue
            logger.exception(
                "post_info: copy_message failed chat_id=%s from_chat_id=%s message_id=%s",
                message.chat.id,
                storage_chat_id,
                message_id,
            )
            await message.answer("❌ Не удалось скопировать один из сообщений поста из Storage.")
            return
        except Exception:
            logger.exception(
                "post_info: copy_message failed chat_id=%s from_chat_id=%s message_id=%s",
                message.chat.id,
                storage_chat_id,
                message_id,
            )
            await message.answer("❌ Не удалось скопировать один из сообщений поста из Storage.")
            return

    if last_copied_message:
        try:
            await bot.edit_message_reply_markup(
                chat_id=last_copied_message.chat.id,
                message_id=last_copied_message.message_id,
                reply_markup=storage_button,
            )
        except Exception:
            logger.exception(
                "post_info: edit_reply_markup failed chat_id=%s message_id=%s",
                last_copied_message.chat.id,
                last_copied_message.message_id,
            )
            await message.answer("❌ Не удалось прикрепить кнопку перехода в Storage к последнему сообщению поста.")
            return


    await send_post_info_card(message, len(storage_message_ids), edit_message=False)


def post_info_card_markup() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="🕒 Настроить время", callback_data="edit:time")],
            [InlineKeyboardButton(text="🔄 Обновить", callback_data="post_info:refresh")],
        ]
    )


async def send_post_info_card(message: Message, messages_count: int, edit_message: bool = False) -> None:
    try:
        schedules = await get_schedules()
    except Exception:
        logger.exception("post_info: failed to read schedules from DB")
        await message.answer("❌ Не удалось прочитать расписание из БД. Попробуйте ещё раз позже.")
        return

    schedule_lines = [f"• {schedule_label(item)}" for item in schedules] or ["• Расписаний пока нет."]
    lines = [
        "📋 Детали поста",
        f"Сообщений: {messages_count}",
        f"Часовой пояс: {TZ.key}",
        "Текущее расписание:",
        *schedule_lines,
    ]

    if edit_message:
        try:
            await message.edit_text("\n".join(lines), reply_markup=post_info_card_markup())
            return
        except Exception:
            logger.exception(
                "post_info: failed to update info card chat_id=%s message_id=%s",
                message.chat.id,
                message.message_id,
            )
            await message.answer("❌ Не удалось обновить карточку поста. Отправляю новую карточку ниже.")

    await send_with_storage_guard(message, "\n".join(lines), reply_markup=post_info_card_markup())


@dp.callback_query(F.data == "post_info:refresh")
async def post_info_refresh(callback: CallbackQuery):
    if not callback.message or not is_admin_user(callback.from_user.id):
        await callback.answer("Недоступно", show_alert=True)
        return

    try:
        post = await get_post()
    except Exception:
        logger.exception("post_info refresh: failed to read post from DB")
        await callback.answer("Ошибка чтения поста из БД", show_alert=True)
        await callback.message.answer("❌ Не удалось обновить карточку: ошибка чтения поста из БД.")
        return

    storage_message_ids = post["storage_message_ids"]
    if not storage_message_ids:
        await callback.answer("Пост не создан", show_alert=True)
        await callback.message.answer("❌ Пост ещё не создан. Создайте его в Storage командой /create_post")
        return

    await send_post_info_card(callback.message, len(storage_message_ids), edit_message=True)
    await callback.answer("Карточка обновлена ✅")

@dp.message(F.text.in_({"✅ Запустить рассылку", "🚀 Запустить сейчас"}))
async def admin_broadcast_now(message: Message) -> None:
    if int(message.chat.id) == int(STORAGE_CHAT_ID):
        await message.answer("⚠️ Эти кнопки работают только в личке с ботом.")
        return

    if not ensure_admin(message):
        return

    if broadcast_now_lock.locked():
        await message.answer("⏳ Расссылка уже запускается, подождите...")
        return

    async with broadcast_now_lock:
        if message.chat.type == "private":
            await message.answer("Ок, запустил")
        day_key = datetime.now(TZ).strftime("%Y-%m-%d")
        await set_meta("manual_confirmed_day", day_key)
        logger.info("Manual broadcast triggered by admin_id=%s", message.from_user.id if message.from_user else None)

        try:
            await broadcast_once()
        except Exception as exc:
            logger.exception("Manual broadcast failed")
            await message.answer(f"❌ Ошибка запуска: {exc}")
            return

        logger.info("Manual broadcast finished")



@dp.callback_query(F.data == "broadcast:confirm_today")
async def confirm_daily_broadcast(callback: CallbackQuery):
    if not is_admin_user(callback.from_user.id):
        await callback.answer("Недоступно", show_alert=True)
        return

    day_key = datetime.now(TZ).strftime("%Y-%m-%d")
    await set_meta("manual_confirmed_day", day_key)
    await callback.answer("Подтверждено")

    if callback.message:
        with suppress(Exception):
            await callback.message.edit_text("Подтверждение получено. Запускаю рассылку ✅")
    await broadcast_once()


async def _start_support_flow(message: Message, state: FSMContext, concise: bool = False) -> None:
    await state.set_state(SupportStates.waiting_message)
    if concise:
        await message.answer("Напишите сообщение одним сообщением — я перешлю продавцу.")
        return
    if SELLER_USERNAME:
        await message.answer(
            f"Напишите сообщение здесь, я тут же передам его продавцу или свяжитесь с ним лично @{SELLER_USERNAME}"
        )
    else:
        await message.answer("Напишите сообщение одним сообщением — я перешлю продавцу.")


@dp.message(CommandStart())
async def on_start(message: Message, state: FSMContext):
    args = (message.text or "").split(maxsplit=1)
    payload = args[1] if len(args) > 1 else ""
    is_admin = bool(message.from_user and is_admin_user(message.from_user.id))

    if message.from_user:
        await _upsert_contest_user_start(message)

    if message.chat.type == "private" and is_admin:
        await state.clear()
        await safe_send_admin_menu(message)
        return

    if payload.startswith(CONTACT_PAYLOAD_PREFIX) and message.chat.type == "private":
        token = payload[len(CONTACT_PAYLOAD_PREFIX) :]
        if token:
            pool = await get_db_pool()
            token_exists = await pool.fetchval("SELECT 1 FROM post WHERE contact_token = $1", token)
            if token_exists:
                await state.set_state(ContactStates.waiting_message)
                await state.update_data(contact_token=token)
                await message.answer("Напишите сообщение продавцу одним сообщением. Я перешлю.")
                return

    if message.chat.type == "private":
        await send_buyer_pre_reply(message.chat.id)
        settings = await get_contest_settings()
        can_send_contest_announcement = _contest_visible_for_user(
            settings,
            message.from_user.id if message.from_user else None,
        )

        if can_send_contest_announcement:
            announcement_text = str(settings.get("announcement_text") or "").strip()
            if announcement_text:
                await bot.send_message(
                    message.chat.id,
                    text=announcement_text,
                    entities=_deserialize_entities(settings.get("announcement_entities_json")),
                )

        if message.from_user:
            pool = await get_db_pool()
            await pool.execute(
                """
                INSERT INTO buyer_state(user_id, awaiting_contact_button, last_button_nudge_at)
                VALUES ($1, TRUE, NULL)
                ON CONFLICT (user_id)
                DO UPDATE SET awaiting_contact_button = TRUE,
                              last_button_nudge_at = NULL
                """,
                message.from_user.id,
            )
            logger.info("/start -> awaiting_contact_button set true user_id=%s", message.from_user.id)
            if can_send_contest_announcement:
                await message.answer("Выберите действие:", reply_markup=buyer_contact_keyboard())
        logger.info(
            '/start pre-reply sent + inline shown user_id=%s chat_id=%s',
            message.from_user.id if message.from_user else None,
            message.chat.id,
        )
        return

    await message.answer("Здравствуйте!")


@dp.message(Command("menu"))
async def on_menu(message: Message, state: FSMContext):
    if message.chat.type == "private" and message.from_user and is_admin_user(message.from_user.id):
        await state.clear()
        await safe_send_admin_menu(message)


@dp.message(F.text.in_({"/", "Меню", "меню"}))
async def on_menu_fallback(message: Message, state: FSMContext):
    if message.chat.type == "private" and message.from_user and is_admin_user(message.from_user.id):
        await state.clear()
        await safe_send_admin_menu(message)


@dp.message(Command("create_code"))
@dp.message(F.text == "🔐 Создать код")
async def create_code_for_client(message: Message):
    if message.chat.type != "private" or not ensure_admin(message) or not message.from_user:
        return
    code = await create_invite_code(message.from_user.id)
    await message.answer(
        "\n".join(
            [
                f"Одноразовый код: `{code}`",
                f"Срок действия: {INVITE_CODE_TTL_MINUTES} мин.",
                "Передайте код клиенту. Он должен отправить команду: /code XXXXXXXX",
            ]
        ),
        parse_mode="Markdown",
    )


@dp.message(Command("code"))
async def redeem_code(message: Message, state: FSMContext):
    if message.chat.type != "private" or not message.from_user:
        return
    if is_admin_user(message.from_user.id):
        await message.answer("Эта команда для клиентского доступа.")
        return
    args = (message.text or "").split(maxsplit=1)
    raw_code = args[1].strip().upper() if len(args) > 1 else ""
    if not re.fullmatch(r"[A-F0-9]{8}", raw_code):
        await message.answer("Неверный формат кода. Используйте: /code XXXXXXXX")
        return
    consumed = await consume_invite_code(raw_code, message.from_user.id)
    if not consumed:
        await message.answer("Код недействителен, уже использован или истёк.")
        return

    await state.clear()
    await state.set_state(TenantOnboardingStates.waiting_worker_bot_token)
    await message.answer("Код принят ✅\nОтправьте токен Telegram-бота клиента (формат 123456:ABC...).")


@dp.message(TenantOnboardingStates.waiting_worker_bot_token, F.chat.type == "private")
async def tenant_onboarding_worker_bot_token(message: Message, state: FSMContext):
    if not message.from_user:
        return
    token = (message.text or "").strip()
    if not _is_valid_bot_token(token):
        await message.answer("Неверный формат токена. Повторите ввод.")
        return
    await state.update_data(worker_bot_token=token)
    await state.set_state(TenantOnboardingStates.waiting_telegram_api_hash)
    await message.answer("Введите TELEGRAM_API_HASH")


@dp.message(TenantOnboardingStates.waiting_telegram_api_hash, F.chat.type == "private")
async def tenant_onboarding_api_hash(message: Message, state: FSMContext):
    value = (message.text or "").strip()
    if len(value) < 20:
        await message.answer("TELEGRAM_API_HASH выглядит некорректно. Попробуйте ещё раз.")
        return
    await state.update_data(telegram_api_hash=value)
    await state.set_state(TenantOnboardingStates.waiting_telegram_api_id)
    await message.answer("Введите TELEGRAM_API_ID (число)")


@dp.message(TenantOnboardingStates.waiting_telegram_api_id, F.chat.type == "private")
async def tenant_onboarding_api_id(message: Message, state: FSMContext):
    try:
        api_id = int((message.text or "").strip())
    except ValueError:
        await message.answer("TELEGRAM_API_ID должен быть числом.")
        return
    if api_id <= 0:
        await message.answer("TELEGRAM_API_ID должен быть больше 0.")
        return
    await state.update_data(telegram_api_id=api_id)
    await state.set_state(TenantOnboardingStates.waiting_telethon_session)
    await message.answer("Введите TELETHON_SESSION (StringSession)")


@dp.message(TenantOnboardingStates.waiting_telethon_session, F.chat.type == "private")
async def tenant_onboarding_session(message: Message, state: FSMContext):
    session = (message.text or "").strip()
    if len(session) < 20:
        await message.answer("TELETHON_SESSION выглядит слишком коротким. Проверьте и отправьте снова.")
        return
    await state.update_data(telethon_session=session)
    await state.set_state(TenantOnboardingStates.waiting_storage_chat_id)
    await message.answer("Введите STORAGE_CHAT_ID (число, например -100...)")


@dp.message(TenantOnboardingStates.waiting_storage_chat_id, F.chat.type == "private")
async def tenant_onboarding_storage_chat_id(message: Message, state: FSMContext):
    if not message.from_user:
        return
    try:
        storage_chat_id = int((message.text or "").strip())
    except ValueError:
        await message.answer("STORAGE_CHAT_ID должен быть числом.")
        return
    if storage_chat_id == 0:
        await message.answer("STORAGE_CHAT_ID не может быть 0.")
        return
    data = await state.get_data()
    profile = await upsert_tenant_profile(
        owner_user_id=message.from_user.id,
        worker_bot_token=str(data.get("worker_bot_token") or ""),
        telegram_api_hash=str(data.get("telegram_api_hash") or ""),
        telegram_api_id=int(data.get("telegram_api_id") or 0),
        telethon_session=str(data.get("telethon_session") or ""),
        storage_chat_id=storage_chat_id,
        tz_name=TZ.key,
    )
    await state.clear()
    if not profile:
        await message.answer("Не удалось сохранить профиль. Попробуйте заново через /code")
        return
    st = (profile.get("mirror_status") or "created").strip().lower()
    status_ru = {
        "created": "зеркало создано",
        "starting": "запускается",
        "running": "запущено",
        "error": "ошибка",
        "pending": "ожидает запуска",
    }.get(st, "зеркало создано")
    await message.answer(
        "Профиль сохранён ✅\n\n"
        "Ваше зеркало создано и запускается на нашей инфраструктуре.\n\n"
        f"Текущий статус: {status_ru}",
    )


@dp.message(F.chat.type == "private", lambda message: is_buyer_contact_text(message.text))
async def buyer_contact_start(message: Message, state: FSMContext):
    if ensure_admin(message):
        return
    if not message.from_user:
        await message.answer("Не удалось определить пользователя.")
        return

    current_state = await state.get_state()
    if current_state == ContactStates.waiting_message.state:
        logger.info(
            "reply contact button: cooldown/state result user_id=%s remaining=%s state=%s result=%s",
            message.from_user.id,
            0,
            current_state,
            "already_waiting",
        )
        await message.answer("Вы уже в режиме отправки. Просто напишите сообщение.")
        return

    remaining = await get_cooldown_remaining(message.from_user.id)
    if remaining > 0:
        logger.info(
            "reply contact button: cooldown/state result user_id=%s remaining=%s state=%s result=%s",
            message.from_user.id,
            remaining,
            current_state,
            "cooldown_blocked",
        )
        await message.answer(f"⏳ Подождите {remaining} сек. и попробуйте снова.")
        return

    await state.set_state(ContactStates.waiting_message)
    await state.update_data(contact_token="support")
    await set_buyer_awaiting_contact_button(message.from_user.id, False)
    logger.info(
        "contact button pressed -> awaiting_contact_button set false user_id=%s",
        message.from_user.id,
    )
    await set_next_allowed(message.from_user.id, BUYER_CONTACT_COOLDOWN_SECONDS)
    logger.info(
        "reply contact button: cooldown/state result user_id=%s remaining=%s state=%s result=%s",
        message.from_user.id,
        remaining,
        ContactStates.waiting_message.state,
        "ok",
    )
    await message.answer(
        "Напишите ваш вопрос одним сообщением.",
        reply_markup=buyer_contact_keyboard(),
    )


@dp.message(F.chat.type == "private", F.text == BUYER_CONTEST_BUTTON_TEXT)
async def buyer_contest_open(message: Message, state: FSMContext):
    settings = await get_contest_settings()
    is_test_admin = _contest_admin_acting_as_participant(settings, message.from_user.id if message.from_user else None)
    if ensure_admin(message) and not is_test_admin:
        return
    if not _contest_visible_for_user(settings, message.from_user.id if message.from_user else None):
        await message.answer("Конкурс сейчас недоступен для вашего профиля.", reply_markup=buyer_contact_keyboard())
        return

    await state.clear()
    await message.answer("🏆 Меню конкурса:", reply_markup=contest_user_keyboard())


@dp.message(F.chat.type == "private", F.text == CONTEST_RULES_BUTTON_TEXT)
async def contest_show_rules(message: Message):
    settings = await get_contest_settings()
    is_test_admin = _contest_admin_acting_as_participant(settings, message.from_user.id if message.from_user else None)
    if ensure_admin(message) and not is_test_admin:
        return

    rules_text = str(settings.get("rules_text") or "").strip()
    if not rules_text:
        await message.answer("Правила конкурса пока не опубликованы.", reply_markup=contest_user_keyboard())
        return
    await message.answer(
        rules_text,
        entities=_deserialize_entities(settings.get("rules_entities_json")),
        reply_markup=contest_user_keyboard(),
    )


@dp.message(F.chat.type == "private", F.text == CONTEST_VOTE_BUTTON_TEXT)
async def contest_vote_placeholder(message: Message):
    settings = await get_contest_settings()
    is_test_admin = _contest_admin_acting_as_participant(settings, message.from_user.id if message.from_user else None)
    if ensure_admin(message) and not is_test_admin:
        return

    if not CONTEST_WEBAPP_URL:
        await message.answer(
            "Mini App ещё не настроен. Обратитесь к администратору.",
            reply_markup=contest_user_keyboard(),
        )
        return

    vote_keyboard = InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="🗳 Открыть голосование",
                    web_app=WebAppInfo(url=CONTEST_WEBAPP_URL),
                )
            ]
        ]
    )
    await message.answer("Откройте приложение для голосования:", reply_markup=vote_keyboard)


@dp.message(F.chat.type == "private", F.text == CONTEST_BACK_BUTTON_TEXT)
async def contest_user_back(message: Message, state: FSMContext):
    await state.clear()
    await message.answer("Возвращаю в основное меню.", reply_markup=buyer_contact_keyboard())


@dp.message(F.chat.type == "private", F.text == CONTEST_SUBMIT_BUTTON_TEXT)
async def contest_submit_start(message: Message, state: FSMContext):
    settings = await get_contest_settings()
    is_test_admin = _contest_admin_acting_as_participant(settings, message.from_user.id if message.from_user else None)
    if ensure_admin(message) and not is_test_admin:
        return
    if not message.from_user:
        await message.answer("Не удалось определить пользователя.")
        return

    block_reason = await _get_contest_submission_block_reason(message.from_user.id, settings=settings)
    if block_reason:
        await state.clear()
        await message.answer(block_reason, reply_markup=contest_user_keyboard())
        return

    active_entry = await _get_current_active_contest_entry(message.from_user.id)
    if active_entry:
        await state.set_state(ContestStates.waiting_replace_confirmation)
        await state.update_data(contest_submission_mode="replace", contest_pending_entry_id=int(active_entry["id"]))
        await message.answer(
            "У вас уже есть активная заявка. Заменить рисунок?",
            reply_markup=contest_replace_keyboard(),
        )
        return

    await state.set_state(ContestStates.waiting_submission_media)
    await state.update_data(contest_submission_mode="new", contest_pending_entry_id=None)
    await message.answer(
        "Отправьте рисунок одним сообщением: фото или документ-изображение.",
        reply_markup=contest_user_keyboard(),
    )


@dp.message(ContestStates.waiting_replace_confirmation, F.chat.type == "private")
async def contest_replace_confirmation(message: Message, state: FSMContext):
    settings = await get_contest_settings()
    is_test_admin = _contest_admin_acting_as_participant(settings, message.from_user.id if message.from_user else None)
    if ensure_admin(message) and not is_test_admin:
        await state.clear()
        return

    if message.text == CONTEST_CANCEL_BUTTON_TEXT:
        await state.clear()
        await message.answer("Ок, оставил текущую заявку без изменений.", reply_markup=contest_user_keyboard())
        return

    if message.text == CONTEST_REPLACE_BUTTON_TEXT:
        await state.set_state(ContestStates.waiting_submission_media)
        await state.update_data(contest_submission_mode="replace")
        await message.answer("Пришлите новый рисунок одним сообщением.", reply_markup=contest_user_keyboard())
        return

    await message.answer("Выберите действие: заменить или отмена.", reply_markup=contest_replace_keyboard())


@dp.message(ContestStates.waiting_submission_media, F.chat.type == "private")
async def contest_submission_media(message: Message, state: FSMContext):
    settings = await get_contest_settings()
    is_test_admin = _contest_admin_acting_as_participant(settings, message.from_user.id if message.from_user else None)
    if ensure_admin(message) and not is_test_admin:
        await state.clear()
        return
    if not message.from_user:
        await message.answer("Не удалось определить пользователя.")
        return

    block_reason = await _get_contest_submission_block_reason(message.from_user.id, settings=settings)
    if block_reason:
        await state.clear()
        await message.answer(block_reason, reply_markup=contest_user_keyboard())
        return

    await _upsert_contest_user_start(message)

    is_valid_media, error_text = _extract_contest_submission_file(message)
    if not is_valid_media:
        await message.answer(error_text or "Нужны фото или документ-изображение одним сообщением.")
        return

    submitted_at = datetime.now(timezone.utc)
    telegram_file_id = _extract_contest_submission_file_id(message)
    data = await state.get_data()
    submission_mode = str(data.get("contest_submission_mode") or "").strip().lower()
    pending_entry_id = data.get("contest_pending_entry_id")

    current_active_entry = await _get_current_active_contest_entry(message.from_user.id)
    if submission_mode == "new" and current_active_entry:
        await state.clear()
        await message.answer("У вас уже есть активная заявка. Используйте замену рисунка.", reply_markup=contest_user_keyboard())
        return
    if submission_mode == "replace":
        if not current_active_entry:
            await state.clear()
            await message.answer("Не нашёл активную заявку для замены. Отправьте новую заявку заново.", reply_markup=contest_user_keyboard())
            return
        if pending_entry_id is None or int(pending_entry_id) != int(current_active_entry["id"]):
            await state.clear()
            await message.answer("Сессия замены устарела. Начните замену рисунка ещё раз.", reply_markup=contest_user_keyboard())
            return
    if submission_mode not in {"new", "replace"}:
        await state.clear()
        await message.answer("Сессия отправки устарела. Откройте подачу рисунка заново.", reply_markup=contest_user_keyboard())
        return

    if submission_mode == "replace":
        entry_id = int(pending_entry_id)
        storage_chat_id, storage_message_id = await _copy_contest_media_to_storage(
            message,
            entry_id=entry_id,
            submitted_at=submitted_at,
            is_replacement=True,
        )
        replaced = await _replace_active_contest_entry(
            entry_id,
            storage_chat_id,
            storage_message_id,
            telegram_file_id,
        )
        if replaced:
            await _notify_admins_about_contest_entry(entry_id)
            await state.clear()
            await message.answer("✅ Рисунок заменён. Заявка обновлена.", reply_markup=contest_user_keyboard())
            return
        await state.clear()
        await message.answer("Не удалось обновить заявку. Попробуйте отправить рисунок ещё раз.", reply_markup=contest_user_keyboard())
        return

    created_entry_id = await _reserve_contest_entry_id()
    storage_chat_id, storage_message_id = await _copy_contest_media_to_storage(
        message,
        entry_id=created_entry_id,
        submitted_at=submitted_at,
        is_replacement=False,
    )
    created_entry_id = await _create_pending_contest_entry(
        created_entry_id,
        message.from_user.id,
        storage_chat_id,
        storage_message_id,
        telegram_file_id,
    )
    await _notify_admins_about_contest_entry(int(created_entry_id))
    await state.clear()
    await message.answer("✅ Заявка принята и отправлена на модерацию.", reply_markup=contest_user_keyboard())




@dp.callback_query(F.data.startswith("contest:approve:"))
async def contest_entry_approve(callback: CallbackQuery):
    if not callback.message or not is_admin_user(callback.from_user.id):
        await callback.answer()
        return

    raw_entry_id = (callback.data or "").split(":")[-1]
    try:
        entry_id = int(raw_entry_id)
    except ValueError:
        await callback.answer("Некорректная заявка", show_alert=True)
        return

    participant_id = await _set_contest_entry_approved(entry_id, callback.from_user.id)
    if participant_id is None:
        await callback.answer("Заявка не найдена", show_alert=True)
        return

    payload = await _build_contest_entry_log_payload(
        entry_id,
        title=f"✅ Рисунок #{entry_id} принят",
        extra_lines=[
            f"Принял: админ {callback.from_user.id}",
            f"Дата: {format_admin_datetime(datetime.now(timezone.utc))}",
        ],
    )
    if payload:
        caption, reply_markup = payload
        await _update_contest_storage_log(entry_id, caption=caption, reply_markup=reply_markup)

    with suppress(TelegramForbiddenError, TelegramBadRequest):
        await bot.send_message(participant_id, "Ваш рисунок принят ✅")

    await callback.answer("Заявка принята")
    await callback.message.answer(f"Заявка #{entry_id} одобрена ✅")


@dp.callback_query(F.data.startswith("contest:reject:"))
async def contest_entry_reject_start(callback: CallbackQuery, state: FSMContext):
    if not callback.message or not is_admin_user(callback.from_user.id):
        await callback.answer()
        return

    raw_entry_id = (callback.data or "").split(":")[-1]
    try:
        entry_id = int(raw_entry_id)
    except ValueError:
        await callback.answer("Некорректная заявка", show_alert=True)
        return

    await state.set_state(AdminStates.waiting_contest_reject_reason)
    await state.update_data(contest_reject_entry_id=entry_id)
    await callback.answer()
    await callback.message.answer("Введите причину отклонения для участника.")


@dp.callback_query(F.data.startswith("contest:delete:"))
async def contest_entry_delete(callback: CallbackQuery):
    if not callback.message or not is_admin_user(callback.from_user.id):
        await callback.answer()
        return

    raw_entry_id = (callback.data or "").split(":")[-1]
    try:
        entry_id = int(raw_entry_id)
    except ValueError:
        await callback.answer("Некорректная заявка", show_alert=True)
        return

    delete_result = await _mark_contest_entry_deleted(entry_id, callback.from_user.id)
    if delete_result is None:
        await callback.answer("Заявка не найдена", show_alert=True)
        return
    participant_id, invalidated_votes = delete_result

    await callback.answer("Рисунок удалён")
    notified_count = 0
    not_notified_count = 0
    if invalidated_votes:
        invalidated_total = sum(count for _, count in invalidated_votes)
        invalidated_lines = "\n".join(f"• {user_id}: {count}" for user_id, count in invalidated_votes)
        await callback.message.answer(
            f"Рисунок в заявке #{entry_id} удалён 🗑\n"
            f"Инвалидировано голосов: {invalidated_total}\n"
            f"По пользователям:\n{invalidated_lines}"
        )
        notified_count, not_notified_count = await _notify_voters_about_refunded_votes(entry_id, invalidated_votes)
        logger.info(
            "Contest vote refund notifications finished: entry_id=%s notified=%s not_notified=%s",
            entry_id,
            notified_count,
            not_notified_count,
        )
    else:
        await callback.message.answer(f"Рисунок в заявке #{entry_id} удалён 🗑")

    payload = await _build_contest_entry_log_payload(
        entry_id,
        title=f"🗑 Рисунок #{entry_id} удалён",
        extra_lines=[
            f"Удалил: админ {callback.from_user.id}",
            f"Дата: {format_admin_datetime(datetime.now(timezone.utc))}",
        ],
    )
    if payload:
        caption, reply_markup = payload
        await _update_contest_storage_log(entry_id, caption=caption, reply_markup=reply_markup)

    with suppress(TelegramForbiddenError, TelegramBadRequest):
        await bot.send_message(participant_id, "Ваш рисунок был удалён организатором. Вы можете отправить новый рисунок.")


@dp.message(AdminStates.waiting_contest_reject_reason, F.chat.type == "private")
async def contest_entry_reject_reason(message: Message, state: FSMContext):
    if not ensure_admin(message):
        await state.clear()
        return
    if not message.from_user:
        await state.clear()
        return

    reason = (message.text or "").strip()
    if is_contest_system_button_text(reason):
        await message.answer("Сначала завершите отклонение или нажмите Сохранить/Главное меню")
        return
    if not reason:
        await message.answer("Причина не должна быть пустой. Введите текст причины.")
        return

    data = await state.get_data()
    raw_entry_id = data.get("contest_reject_entry_id")
    if not raw_entry_id:
        await state.clear()
        await message.answer("Не удалось определить заявку для отклонения.")
        return

    participant_id = await _set_contest_entry_rejected(int(raw_entry_id), message.from_user.id, reason)
    await state.clear()

    if participant_id is None:
        await message.answer("Заявка не найдена.")
        return

    rejected_entry_id = int(raw_entry_id)
    payload = await _build_contest_entry_log_payload(
        rejected_entry_id,
        title=f"❌ Рисунок #{rejected_entry_id} отклонён",
        extra_lines=[
            f"Причина: {reason}",
            f"Отклонил: админ {message.from_user.id}",
            f"Дата: {format_admin_datetime(datetime.now(timezone.utc))}",
        ],
    )
    if payload:
        caption, reply_markup = payload
        await _update_contest_storage_log(rejected_entry_id, caption=caption, reply_markup=reply_markup)

    with suppress(TelegramForbiddenError, TelegramBadRequest):
        await bot.send_message(participant_id, f"Ваш рисунок отклонён ❌\nПричина: {reason}")

    await message.answer(f"Заявка #{rejected_entry_id} отклонена ❌")

@dp.callback_query(F.data == "contact:open")
async def buyer_contact_start_inline(callback: CallbackQuery, state: FSMContext):
    if not callback.message or callback.message.chat.type != "private":
        await callback.answer()
        return
    if is_admin_user(callback.from_user.id):
        await callback.answer("Недоступно", show_alert=True)
        return

    with suppress(TelegramBadRequest):
        await callback.message.edit_reply_markup(reply_markup=None)

    current_state = await state.get_state()
    if current_state == ContactStates.waiting_message.state:
        await callback.answer("Вы уже в режиме отправки")
        return

    remaining = await get_cooldown_remaining(callback.from_user.id)
    if remaining > 0:
        logger.info(
            "Buyer contact flow blocked by cooldown user_id=%s remaining=%s",
            callback.from_user.id,
            remaining,
        )
        await callback.answer(f"⏳ Подождите {remaining} сек.", show_alert=True)
        return

    data = await state.get_data()
    contact_token = data.get("contact_token") or SUPPORT_PAYLOAD
    await state.set_state(ContactStates.waiting_message)
    await state.update_data(contact_token=contact_token)
    await set_buyer_awaiting_contact_button(callback.from_user.id, False)
    logger.info(
        "contact button pressed -> awaiting_contact_button set false user_id=%s",
        callback.from_user.id,
    )
    logger.info(
        "Buyer contact flow cooldown ok user_id=%s remaining=%s",
        callback.from_user.id,
        remaining,
    )
    logger.info("Buyer contact flow state set user_id=%s token=%s", callback.from_user.id, contact_token)
    await callback.message.answer(
        "Напишите сообщение одним сообщением — я перешлю продавцу.",
        reply_markup=buyer_contact_keyboard(),
    )
    await set_next_allowed(callback.from_user.id, BUYER_CONTACT_COOLDOWN_SECONDS)
    await callback.answer()


@dp.message(F.text == "🏆 Конкурс")
async def contest_admin_menu_open(message: Message):
    if int(message.chat.id) == int(STORAGE_CHAT_ID):
        await message.answer("⚠️ Эти кнопки работают только в личке с ботом.")
        return

    if not ensure_admin(message):
        return

    await send_with_storage_guard(
        message,
        "🏆 Меню конкурса:",
        reply_markup=await contest_admin_menu_keyboard(),
    )


@dp.message(F.text == "📣 Текст объявления")
async def contest_announcement_start(message: Message, state: FSMContext):
    if int(message.chat.id) == int(STORAGE_CHAT_ID):
        await message.answer("⚠️ Эти кнопки работают только в личке с ботом.")
        return
    if not ensure_admin(message):
        return

    await state.set_state(AdminStates.waiting_contest_announcement)
    await message.answer(
        "Отправьте текст объявления конкурса одним сообщением. "
        "Можно с форматированием и кастомными эмодзи. "
        "Завершение редактирования — через inline-кнопки Сохранить/Отмена."
    )


@dp.message(F.text.func(is_contest_mode_button))
async def contest_toggle_mode(message: Message):
    if int(message.chat.id) == int(STORAGE_CHAT_ID):
        await message.answer("⚠️ Эти кнопки работают только в личке с ботом.")
        return
    if not ensure_admin(message):
        return

    settings = await get_contest_settings()
    current_mode = _contest_visibility_mode(settings)
    next_mode = "participants" if current_mode == "admin_only" else "admin_only"
    await set_contest_settings(
        enabled=bool(settings.get("enabled")),
        visibility_mode=next_mode,
        announcement_text=settings.get("announcement_text"),
        announcement_entities_json=settings.get("announcement_entities_json"),
        rules_text=settings.get("rules_text"),
        rules_entities_json=settings.get("rules_entities_json"),
        submission_open=bool(settings.get("submission_open")),
        voting_open=bool(settings.get("voting_open")),
        started_at=settings.get("started_at"),
    )

    mode_label = "Участники" if next_mode == "participants" else "Админ"
    await message.answer(
        f"Режим переключён: {mode_label}",
        reply_markup=await contest_admin_menu_keyboard(),
    )


@dp.message(F.text == CONTEST_ADMIN_TEST_WEBAPP_BUTTON_TEXT)
async def contest_admin_test_mini_app(message: Message):
    if message.chat.type != "private":
        await message.answer("⚠️ Эту команду можно использовать только в личке с ботом.")
        return
    if not ensure_admin(message):
        return

    if not CONTEST_WEBAPP_URL:
        await message.answer("Mini App ещё не настроен")
        return

    vote_keyboard = InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="🗳 Открыть голосование",
                    web_app=WebAppInfo(url=CONTEST_WEBAPP_URL),
                )
            ]
        ]
    )
    await message.answer("Откройте приложение для теста голосования:", reply_markup=vote_keyboard)


@dp.message(F.text == "🚀 Запустить конкурс")
async def contest_launch_start(message: Message, state: FSMContext):
    if message.chat.type != "private":
        await message.answer("⚠️ Эту команду можно использовать только в личке с ботом.")
        return
    if not ensure_admin(message):
        return

    active_state = await state.get_state()
    blocked_states = {
        AdminStates.waiting_contest_announcement.state,
        AdminStates.waiting_contest_rules.state,
    }
    if active_state in blocked_states:
        await message.answer("Сначала завершите редактирование объявления или правил конкурса.")
        return

    settings = await get_contest_settings()
    announcement_text = str(settings.get("announcement_text") or "").strip()
    if not announcement_text:
        await message.answer("Нельзя запустить конкурс: не задан текст объявления")
        return

    rules_text = str(settings.get("rules_text") or "").strip()
    if not rules_text:
        await message.answer("Нельзя запустить конкурс: не заданы правила")
        return

    await set_contest_settings(
        enabled=True,
        visibility_mode=_contest_visibility_mode(settings),
        announcement_text=settings.get("announcement_text"),
        announcement_entities_json=settings.get("announcement_entities_json"),
        rules_text=settings.get("rules_text"),
        rules_entities_json=settings.get("rules_entities_json"),
        submission_open=True,
        voting_open=False,
        started_at=datetime.now(timezone.utc),
    )

    visibility_mode = _contest_visibility_mode(settings)
    mode_label = "только админ" if visibility_mode == "admin_only" else "участники"

    if visibility_mode == "participants":
        pool = await get_db_pool()
        participants = await pool.fetch(
            """
            SELECT user_id
            FROM contest_users
            WHERE started_bot = TRUE
              AND COALESCE(last_seen_chat_id, user_id) = user_id
              AND COALESCE(is_admin, FALSE) = FALSE
            """
        )
        for row in participants:
            participant_id = int(row["user_id"])
            try:
                await bot.send_message(
                    participant_id,
                    text=announcement_text,
                    entities=_deserialize_entities(settings.get("announcement_entities_json")),
                )
            except (TelegramForbiddenError, TelegramBadRequest) as exc:
                logger.warning("Unable to send contest announcement to user %s: %s", participant_id, exc)
            except TelegramRetryAfter as exc:
                logger.warning("RetryAfter while sending contest announcement to user %s: %s", participant_id, exc)
    else:
        await message.answer("Конкурс включён в тестовом режиме")

    await message.answer(
        "\n".join(
            [
                "✅ Конкурс запущен",
                f"Режим: {mode_label}",
                "Приём заявок: открыт",
                "Голосование: закрыто",
            ]
        ),
        reply_markup=await contest_admin_menu_keyboard(),
    )


async def _contest_admin_overview_payload(status: str, page: int) -> tuple[str, int, int, dict[str, object] | None]:
    safe_status = status if status in {"pending", "approved", "rejected"} else "pending"
    safe_page = max(1, page)
    pool = await get_db_pool()

    total = int(
        await pool.fetchval(
            """
            SELECT COUNT(*)::INT
            FROM contest_entries
            WHERE status = $1
              AND COALESCE(is_deleted, FALSE) = FALSE
            """,
            safe_status,
        )
        or 0
    )
    pages = max(1, total)
    if safe_page > pages:
        safe_page = pages
    offset = safe_page - 1

    row = await pool.fetchrow(
        """
        SELECT
            e.id,
            e.owner_user_id,
            e.status,
            e.submitted_at,
            e.reviewed_at,
            e.reviewed_by_admin_id,
            e.deleted_at,
            e.deleted_by_admin_id,
            e.reject_reason,
            COALESCE(e.is_deleted, FALSE) AS is_deleted,
            e.storage_chat_id,
            e.storage_message_id,
            u.username
        FROM contest_entries e
        LEFT JOIN contest_users u ON u.user_id = e.owner_user_id
        WHERE e.status = $1
          AND COALESCE(e.is_deleted, FALSE) = FALSE
        ORDER BY COALESCE(e.reviewed_at, e.submitted_at, e.created_at) DESC, e.id DESC
        LIMIT 1 OFFSET $2
        """,
        safe_status,
        offset,
    )
    return safe_status, safe_page, pages, dict(row) if row else None


async def _render_contest_admin_overview_message(target: Message, *, status: str, page: int) -> None:
    safe_status, safe_page, pages, row = await _contest_admin_overview_payload(status, page)
    if not row:
        await target.answer(
            "🖼 Заявки конкурса\n\nВ выбранной категории пока нет заявок.",
            reply_markup=contest_admin_overview_keyboard(status=safe_status, page=safe_page, pages=pages, entry_id=None, owner_user_id=None),
        )
        return

    card_lines = [
        f"🖼 Заявка #{int(row['id'])}",
        f"Статус: {row['status']}",
        f"owner_user_id: {int(row['owner_user_id'])}",
        f"Username: {_contest_user_mention(row.get('username'))}",
        f"Подано: {format_admin_datetime(row.get('submitted_at'))}",
        f"Кто принял/отклонил: {row.get('reviewed_by_admin_id') or '-'}",
        f"Кто удалил: {row.get('deleted_by_admin_id') or '-'}",
        f"Причина отклонения: {row.get('reject_reason') or '-'}",
        f"Удалена: {'да' if bool(row.get('is_deleted')) else 'нет'}",
    ]
    keyboard = contest_admin_overview_keyboard(
        status=safe_status,
        page=safe_page,
        pages=pages,
        entry_id=int(row['id']),
        owner_user_id=int(row['owner_user_id']),
    )
    try:
        await bot.copy_message(
            chat_id=target.chat.id,
            from_chat_id=int(row.get('storage_chat_id') or STORAGE_CHAT_ID),
            message_id=int(row.get('storage_message_id')),
            caption="\n".join(card_lines),
            reply_markup=keyboard,
        )
    except (TelegramBadRequest, TypeError, ValueError):
        await target.answer("\n".join(card_lines + ["Изображение недоступно"]), reply_markup=keyboard)


@dp.message(F.text == "🖼 Заявки конкурса")
async def contest_admin_entries_overview(message: Message):
    if int(message.chat.id) == int(STORAGE_CHAT_ID):
        await message.answer("⚠️ Эти кнопки работают только в личке с ботом.")
        return
    if not ensure_admin(message):
        return
    await _render_contest_admin_overview_message(message, status="pending", page=1)


@dp.callback_query(F.data == "contest:ov:noop")
async def contest_admin_overview_noop(callback: CallbackQuery):
    await callback.answer()


@dp.callback_query(F.data == "contest:ov:back")
async def contest_admin_overview_back(callback: CallbackQuery):
    if not callback.message or not is_admin_user(callback.from_user.id):
        await callback.answer()
        return
    await callback.answer()
    await callback.message.answer("Возвращаю в меню конкурса.", reply_markup=await contest_admin_menu_keyboard())


@dp.callback_query(F.data.startswith("contest:ov:"))
async def contest_admin_overview_switch(callback: CallbackQuery):
    if not callback.message or not is_admin_user(callback.from_user.id):
        await callback.answer()
        return
    parts = (callback.data or "").split(":")
    if len(parts) != 4:
        await callback.answer("Некорректные данные", show_alert=True)
        return
    status = parts[2]
    try:
        page = int(parts[3])
    except ValueError:
        page = 1
    await callback.answer()
    await _render_contest_admin_overview_message(callback.message, status=status, page=page)


@dp.message(F.text == "📊 Статус конкурса")
async def contest_admin_status(message: Message):
    if int(message.chat.id) == int(STORAGE_CHAT_ID):
        await message.answer("⚠️ Эти кнопки работают только в личке с ботом.")
        return
    if not ensure_admin(message):
        return

    settings = await get_contest_settings()
    enabled_labels = {True: "включён", False: "выключен"}
    visibility_labels = {
        "admin_only": "только админ",
        "participants": "участники",
    }
    submission_labels = {True: "открыт", False: "закрыт"}
    voting_labels = {True: "открыто", False: "закрыто"}

    visibility_mode = _contest_visibility_mode(settings)
    started_at = settings.get("started_at")
    status_lines = [
        "📊 Статус конкурса",
        f"Состояние: {enabled_labels[bool(settings.get('enabled'))]}",
        f"Режим видимости: {visibility_labels.get(visibility_mode, 'участники')}",
        f"Приём заявок: {submission_labels[bool(settings.get('submission_open'))]}",
        f"Голосование: {voting_labels[bool(settings.get('voting_open'))]}",
        f"Дата запуска: {format_admin_datetime(started_at) if started_at else 'не запускался'}",
        "Объявление: задано" if settings.get("announcement_text") else "Объявление: не задано",
        "Правила: заданы" if settings.get("rules_text") else "Правила: не заданы",
    ]
    await message.answer("\n".join(status_lines), reply_markup=await contest_admin_menu_keyboard())


@dp.message(AdminStates.waiting_contest_announcement)
async def contest_announcement_received(message: Message, state: FSMContext):
    if int(message.chat.id) == int(STORAGE_CHAT_ID) or not ensure_admin(message):
        return

    announcement_text = (message.text or message.caption or "").strip()
    if is_contest_system_button_text(announcement_text):
        await message.answer("Сначала завершите редактирование или нажмите Сохранить/Отмена")
        return

    announcement_entities = list(message.entities or message.caption_entities or [])
    if not announcement_text:
        await message.answer("Пришлите текст объявления (или подпись к медиа).")
        return

    await state.update_data(
        contest_announcement_text=announcement_text,
        contest_announcement_entities_json=_serialize_entities(announcement_entities),
    )
    await _send_contest_editor_summary(message, state)


@dp.callback_query(F.data == "contest:edit_rules")
async def contest_edit_rules(callback: CallbackQuery, state: FSMContext):
    if not callback.message or not is_admin_user(callback.from_user.id):
        await callback.answer("Недоступно", show_alert=True)
        return
    await state.set_state(AdminStates.waiting_contest_rules)
    await callback.message.answer(
        "Отправьте обновлённые правила конкурса одним сообщением. "
        "Завершение редактирования — через inline-кнопки Сохранить/Отмена."
    )
    await callback.answer()


@dp.callback_query(F.data == "contest:cancel_edit")
async def contest_cancel_edit(callback: CallbackQuery, state: FSMContext):
    if not callback.message or not is_admin_user(callback.from_user.id):
        await callback.answer("Недоступно", show_alert=True)
        return

    await state.clear()
    await callback.message.answer("Редактирование отменено", reply_markup=await contest_admin_menu_keyboard())
    await callback.answer()


@dp.message(AdminStates.waiting_contest_rules)
async def contest_rules_received(message: Message, state: FSMContext):
    if int(message.chat.id) == int(STORAGE_CHAT_ID) or not ensure_admin(message):
        return

    rules_text = (message.text or message.caption or "").strip()
    if is_contest_system_button_text(rules_text):
        await message.answer("Сначала завершите редактирование или нажмите Сохранить/Отмена")
        return

    rules_entities = list(message.entities or message.caption_entities or [])
    if not rules_text:
        await message.answer("Пришлите текст правил (или подпись к медиа).")
        return

    await state.update_data(
        contest_rules_text=rules_text,
        contest_rules_entities_json=_serialize_entities(rules_entities),
    )
    await _send_contest_editor_summary(message, state)


@dp.callback_query(F.data == "contest:preview")
async def contest_preview(callback: CallbackQuery, state: FSMContext):
    if not callback.message or not is_admin_user(callback.from_user.id):
        await callback.answer("Недоступно", show_alert=True)
        return

    data = await state.get_data()
    preview_text = str(data.get("contest_announcement_text") or "").strip()
    preview_entities_json = data.get("contest_announcement_entities_json")
    if not preview_text:
        settings = await get_contest_settings()
        preview_text = str(settings.get("announcement_text") or "").strip()
        preview_entities_json = settings.get("announcement_entities_json")
    if not preview_text:
        await callback.answer("Нет текста объявления для предпросмотра", show_alert=True)
        return

    await _send_contest_preview(callback.message.chat.id, preview_text, preview_entities_json)
    await callback.answer("Предпросмотр отправлен")


@dp.callback_query(F.data == "contest:save")
async def contest_save(callback: CallbackQuery, state: FSMContext):
    if not callback.message or not is_admin_user(callback.from_user.id):
        await callback.answer("Недоступно", show_alert=True)
        return

    settings = await get_contest_settings()
    data = await state.get_data()
    announcement_text = data.get("contest_announcement_text")
    announcement_entities_json = data.get("contest_announcement_entities_json")
    rules_text = data.get("contest_rules_text")
    rules_entities_json = data.get("contest_rules_entities_json")
    normalized_announcement_text = _normalize_text_for_storage(announcement_text)
    normalized_rules_text = _normalize_text_for_storage(rules_text)

    await set_contest_settings(
        enabled=bool(settings["enabled"]),
        visibility_mode=_contest_visibility_mode(settings),
        announcement_text=normalized_announcement_text if normalized_announcement_text else settings.get("announcement_text"),
        announcement_entities_json=announcement_entities_json
        if announcement_entities_json is not None
        else settings.get("announcement_entities_json"),
        rules_text=normalized_rules_text if normalized_rules_text else settings.get("rules_text"),
        rules_entities_json=rules_entities_json
        if rules_entities_json is not None
        else settings.get("rules_entities_json"),
        submission_open=bool(settings["submission_open"]),
        voting_open=bool(settings["voting_open"]),
        started_at=settings["started_at"],
    )
    await state.clear()
    await callback.message.answer("Настройки конкурса сохранены ✅", reply_markup=await contest_admin_menu_keyboard())
    await callback.answer("Сохранено")


@dp.message(F.text == CONTEST_ADMIN_MAIN_MENU_BUTTON_TEXT)
async def contest_admin_menu_home(message: Message):
    if int(message.chat.id) == int(STORAGE_CHAT_ID):
        await message.answer("⚠️ Эти кнопки работают только в личке с ботом.")
        return

    if not ensure_admin(message):
        return

    await safe_send_admin_menu(message)


@dp.message(F.text == "⬅️ Назад")
async def contest_admin_menu_back(message: Message, state: FSMContext):
    if int(message.chat.id) == int(STORAGE_CHAT_ID):
        await message.answer("⚠️ Эти кнопки работают только в личке с ботом.")
        return

    if not ensure_admin(message):
        return

    current_state = await state.get_state()
    if current_state in {
        AdminStates.waiting_contest_announcement.state,
        AdminStates.waiting_contest_rules.state,
        AdminStates.waiting_contest_reject_reason.state,
    }:
        await state.clear()
        await message.answer("Возвращаю в меню конкурса.", reply_markup=await contest_admin_menu_keyboard())
        return

    await safe_send_admin_menu(message)

@dp.message(F.text == "⛔ Остановить рассылку")
async def stop_userbot_broadcast(message: Message) -> None:
    if int(message.chat.id) == int(STORAGE_CHAT_ID):
        await message.answer("⚠️ Эти кнопки работают только в личке с ботом.")
        return

    if not ensure_admin(message):
        return
    if DELIVERY_MODE != "userbot":
        await message.answer("Команда доступна только в режиме userbot.")
        return

    canceled = await cancel_active_userbot_tasks()
    await message.answer(f"Остановлено активных задач: {canceled} ✅")

async def start_create_post_flow(message: Message, state: FSMContext) -> bool:
    if not ensure_admin(message):
        return False
    if int(message.chat.id) != int(STORAGE_CHAT_ID):
        return False

    await state.set_state(AdminStates.waiting_storage_post)
    logger.info(
        "STATE set to waiting_storage_post for chat_id=%s user_id=%s current=%s",
        message.chat.id,
        message.from_user.id if message.from_user else None,
        await state.get_state(),
    )
    await send_with_storage_guard(
        message,
        "Отправьте пост (сообщение или альбом). Для отмены нажмите кнопку «Отменить».",
        reply_markup=storage_create_kb(),
        keyboard_id="storage_create",
    )
    return True


@dp.message(F.text == "🧷 Создать пост")
async def storage_create_post_button(message: Message, state: FSMContext):
    logger.info(
        "HANDLER storage_create_button fired chat_id=%s thread_id=%s user_id=%s",
        message.chat.id,
        message.message_thread_id,
        message.from_user.id if message.from_user else None,
    )
    if not ensure_admin(message):
        return
    if int(message.chat.id) != int(STORAGE_CHAT_ID):
        return

    await start_create_post_flow(message, state)


@dp.message(F.text == "✏️ Изменить пост")
async def edit_post_start(message: Message, state: FSMContext):
    if not ensure_admin(message):
        return
    await message.answer("Используйте кнопку: 🧷 Создать пост")


@dp.message(F.text.in_({"/settings", "/admin", "📝 Изменить автоответ", "📝 Изменить автоответ покупателю"}))
async def buyer_reply_settings_start(message: Message, state: FSMContext):
    if int(message.chat.id) == int(STORAGE_CHAT_ID):
        await message.answer("⚠️ Эти кнопки работают только в личке с ботом.")
        return

    if not ensure_admin(message):
        return
    await state.set_state(AdminStates.choosing_buyer_reply_variant)
    await message.answer(
        "Что хотите изменить в автоответе покупателю?",
        reply_markup=buyer_reply_variant_keyboard(),
    )


@dp.callback_query(F.data == "buyer_reply:edit_pre")
async def buyer_reply_choose_pre(callback: CallbackQuery, state: FSMContext):
    if not callback.message or not is_admin_user(callback.from_user.id):
        await callback.answer("Недоступно", show_alert=True)
        return
    await state.set_state(AdminStates.waiting_buyer_reply_pre_text)
    await callback.message.answer("Отправьте сообщение ДО (можно premium emoji/форматирование).")
    await callback.answer()


@dp.callback_query(F.data == "buyer_reply:edit_post")
async def buyer_reply_choose_post(callback: CallbackQuery, state: FSMContext):
    if not callback.message or not is_admin_user(callback.from_user.id):
        await callback.answer("Недоступно", show_alert=True)
        return
    await state.set_state(AdminStates.waiting_buyer_reply_post_text)
    await callback.message.answer("Отправьте сообщение ПОСЛЕ (можно premium emoji/форматирование).")
    await callback.answer()


async def _send_buyer_reply_settings_preview(message: Message) -> None:
    pre_text = await get_buyer_reply_pre_text()
    post_text = await get_buyer_reply_post_text()
    await message.answer("Текущие автоответы:")

    pre_source_chat_id, pre_source_message_id = await _get_buyer_reply_source("pre")
    if pre_source_chat_id and pre_source_message_id:
        await message.answer("ДО:")
        await bot.copy_message(chat_id=message.chat.id, from_chat_id=pre_source_chat_id, message_id=pre_source_message_id)
    else:
        await message.answer(f"ДО (fallback):\n{pre_text or DEFAULT_BUYER_REPLY_PRE_TEXT}")

    post_source_chat_id, post_source_message_id = await _get_buyer_reply_source("post")
    if post_source_chat_id and post_source_message_id:
        await message.answer("ПОСЛЕ:")
        await bot.copy_message(chat_id=message.chat.id, from_chat_id=post_source_chat_id, message_id=post_source_message_id)
    else:
        await message.answer(f"ПОСЛЕ (fallback):\n{post_text or DEFAULT_BUYER_REPLY_POST_TEXT}")


@dp.message(AdminStates.waiting_buyer_reply_pre_text)
async def buyer_reply_settings_save_pre(message: Message, state: FSMContext):
    if not ensure_admin(message):
        return

    await save_buyer_reply_pre_source(source_chat_id=message.chat.id, source_message_id=message.message_id)
    await state.clear()
    await message.answer("Сообщение ДО обновлено ✅")
    await _send_buyer_reply_settings_preview(message)


@dp.message(AdminStates.waiting_buyer_reply_post_text)
async def buyer_reply_settings_save_post(message: Message, state: FSMContext):
    if not ensure_admin(message):
        return

    await save_buyer_reply_post_source(source_chat_id=message.chat.id, source_message_id=message.message_id)
    await state.clear()
    await message.answer("Сообщение ПОСЛЕ обновлено ✅")
    await _send_buyer_reply_settings_preview(message)


@dp.callback_query(F.data == "edit:time")
async def edit_time_selected(callback: CallbackQuery, state: FSMContext):
    if not callback.message or not is_admin_user(callback.from_user.id):
        await callback.answer("Недоступно", show_alert=True)
        return
    await state.clear()
    await send_schedule_list(callback.message)
    await callback.answer()


@dp.callback_query(F.data == "edit:post")
async def edit_post_selected(callback: CallbackQuery, state: FSMContext):
    if not callback.message or not is_admin_user(callback.from_user.id):
        await callback.answer("Недоступно", show_alert=True)
        return
    await state.clear()
    await callback.message.answer("Используйте кнопку: 🧷 Создать пост")
    await callback.answer()


@dp.message(Command(commands=["create_post", "post"]))
@dp.message(F.text.regexp(r"^/create_post(?:@\w+)?(?:\s|$)"))
async def create_post_in_storage(message: Message, state: FSMContext):
    logger.info(
        "HANDLER create_post fired chat_id=%s message_thread_id=%s text=%r",
        message.chat.id,
        message.message_thread_id,
        message.text,
    )
    try:
        if not ensure_admin(message):
            await message.answer("Недостаточно прав")
            return
        if int(message.chat.id) != int(STORAGE_CHAT_ID):
            await message.answer("используйте команду в Storage")
            return

        await message.answer(
            "Используйте кнопку «🧷 Создать пост» ниже.",
            reply_markup=storage_idle_kb(),
        )
    except Exception as e:
        logger.exception("create_post failed: %s", e)
        await message.answer(f"Ошибка: {e}")


def _is_valid_storage_post_message(message: Message) -> tuple[bool, str | None]:
    if (
        message.text
        or message.caption
        or message.photo
        or message.video
        or message.document
        or message.animation
        or message.audio
        or message.voice
        or message.sticker
        or getattr(message, "rich_message", None)
        or message.video_note
        or message.poll
        or getattr(message, "checklist", None)
    ):
        return True, None
    # Новые форматы Telegram (rich messages с таблицами, заголовками и т.п.),
    # которые текущая версия aiogram ещё не распознаёт, приходят как UNKNOWN.
    # Воркер пересылает оригинал через Telethon, поэтому такие посты тоже принимаем.
    if message.content_type == ContentType.UNKNOWN:
        return True, None
    return False, "Этот тип сообщения не поддерживается, пришлите текст/медиа/альбом."


@dp.message(F.text == "⛔ Отменить")
async def cancel_storage_post_creation(message: Message, state: FSMContext):
    if not ensure_admin(message):
        return
    if message.chat.id != STORAGE_CHAT_ID:
        return
    if await state.get_state() != AdminStates.waiting_storage_post.state:
        await message.answer("Нечего отменять.", reply_markup=storage_idle_kb())
        return
    await state.clear()
    await message.answer(
        "Ок, отменено.",
        reply_markup=storage_idle_kb(),
    )


@dp.message(AdminStates.waiting_storage_post)
async def handle_storage_post(message: Message, state: FSMContext):
    if message.chat.id != STORAGE_CHAT_ID:
        return

    if await state.get_state() != AdminStates.waiting_storage_post.state:
        logger.info(
            "storage_post ignored without waiting state chat_id=%s user_id=%s msg_id=%s",
            message.chat.id,
            message.from_user.id if message.from_user else None,
            message.message_id,
        )
        return

    if not message.from_user:
        logger.warning(
            "storage_post from_user is None chat_id=%s sender_chat_id=%s sender_chat_title=%r msg_id=%s",
            message.chat.id,
            message.sender_chat.id if message.sender_chat else None,
            message.sender_chat.title if message.sender_chat else None,
            message.message_id,
        )
        await message.answer(
            "Вы отправили сообщение анонимно (sender_chat). "
            "Отключите анонимность админа в этом чате или отправьте пост обычным сообщением."
        )
        return

    if message.from_user.id not in ADMIN_IDS:
        return

    await _remember_storage_admin_template_message(message)

    state_before = await state.get_state()
    logger.info(
        "storage_post handler enter chat_id=%s user_id=%s thread_id=%s state_before=%s, entered, will publish",
        message.chat.id,
        message.from_user.id,
        message.message_thread_id,
        state_before,
    )

    logger.info(
        "HANDLER storage_post fired chat_id=%s user_id=%s text=%r caption=%r content_type=%s has_photo=%s has_video=%s has_doc=%s media_group_id=%s msg_id=%s",
        message.chat.id,
        message.from_user.id,
        message.text,
        message.caption,
        message.content_type,
        bool(message.photo),
        bool(message.video),
        bool(message.document),
        message.media_group_id,
        message.message_id,
    )

    is_valid, validation_error = _is_valid_storage_post_message(message)
    if not is_valid:
        logger.info(
            "storage_post invalid content_type=%s chat_id=%s user_id=%s msg_id=%s",
            message.content_type,
            message.chat.id,
            message.from_user.id,
            message.message_id,
        )
        await message.answer(validation_error or "Этот тип сообщения не поддерживается, пришлите текст/медиа/альбом.")
        return

    if message.media_group_id:
        logger.info(
            "storage_post branch=album chat_id=%s user_id=%s thread_id=%s media_group_id=%s message_id=%s",
            message.chat.id,
            message.from_user.id,
            message.message_thread_id,
            message.media_group_id,
            message.message_id,
        )
        buffer_data = media_group_buffers.get(message.media_group_id)
        if not buffer_data:
            task = asyncio.create_task(_flush_media_group_with_delay(message.media_group_id, state))
            buffer_data = {"messages": [], "task": task}
            media_group_buffers[message.media_group_id] = buffer_data
            logger.info("storage_post album created buffer media_group_id=%s", message.media_group_id)
        elif buffer_data.get("task") is None:
            buffer_data["task"] = asyncio.create_task(_flush_media_group_with_delay(message.media_group_id, state))
            logger.info("storage_post album restored flush task media_group_id=%s", message.media_group_id)
        buffer_data["messages"].append(message)
        return

    logger.info(
        "storage_post branch=single chat_id=%s user_id=%s thread_id=%s message_id=%s",
        message.chat.id,
        message.from_user.id,
        message.message_thread_id,
        message.message_id,
    )
    await _publish_post_messages([message], state, media_group_id=None)


@dp.callback_query(F.data == "edit:back")
async def edit_back_selected(callback: CallbackQuery, state: FSMContext):
    if not callback.message or not is_admin_user(callback.from_user.id):
        await callback.answer()
        return
    await state.clear()
    await safe_send_admin_menu(callback.message)
    await callback.answer()


async def _flush_media_group_with_delay(media_group_id: str, state: FSMContext) -> None:
    try:
        await asyncio.sleep(MEDIA_GROUP_BUFFER_TIMEOUT_SECONDS)
        logger.info("storage_post flush delayed media_group_id=%s", media_group_id)
        await _flush_media_group(media_group_id, state)
    except asyncio.CancelledError:
        pass


async def _remember_storage_admin_template_message(message: Message) -> None:
    if message.chat.id != STORAGE_CHAT_ID or not message.from_user or message.from_user.id not in ADMIN_IDS:
        return
    if message.media_group_id:
        buffer_data = storage_admin_media_group_buffers.get(message.media_group_id)
        if not buffer_data:
            task = asyncio.create_task(_flush_storage_admin_media_group_with_delay(message.media_group_id))
            buffer_data = {"message_ids": [], "task": task, "chat_id": int(message.chat.id)}
            storage_admin_media_group_buffers[message.media_group_id] = buffer_data
        elif buffer_data.get("task") is None:
            buffer_data["task"] = asyncio.create_task(_flush_storage_admin_media_group_with_delay(message.media_group_id))
        buffer_data["message_ids"].append(int(message.message_id))
        return

    await set_last_storage_admin_messages(int(message.chat.id), [int(message.message_id)])


async def _flush_storage_admin_media_group_with_delay(media_group_id: str) -> None:
    try:
        await asyncio.sleep(MEDIA_GROUP_BUFFER_TIMEOUT_SECONDS)
        buffer_data = storage_admin_media_group_buffers.pop(media_group_id, None)
        if not buffer_data:
            return
        chat_id = int(buffer_data.get("chat_id") or STORAGE_CHAT_ID)
        message_ids = sorted({int(mid) for mid in (buffer_data.get("message_ids") or []) if int(mid) > 0})
        if message_ids:
            await set_last_storage_admin_messages(chat_id, message_ids)
    except asyncio.CancelledError:
        pass


@dp.callback_query(F.data == "schedule:add_time")
async def schedule_add_time_menu(callback: CallbackQuery):
    if not callback.message or not is_admin_user(callback.from_user.id):
        await callback.answer("Недоступно", show_alert=True)
        return

    keyboard = InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="📅 Ежедневно", callback_data="schedule:type:daily")],
            [InlineKeyboardButton(text="🕐 Каждый час", callback_data="schedule:type:hourly")],
            [InlineKeyboardButton(text="📆 Еженедельно", callback_data="schedule:type:weekly")],
            [InlineKeyboardButton(text="⬅️ Назад", callback_data="schedule:back_to_post")],
        ]
    )
    await send_with_storage_guard(callback.message, "Выберите тип расписания:", reply_markup=keyboard)
    await callback.answer()


@dp.callback_query(F.data == "schedule:back_main")
async def back_main(callback: CallbackQuery):
    if not callback.message or not is_admin_user(callback.from_user.id):
        await callback.answer()
        return
    await safe_send_admin_menu(callback.message)
    await callback.answer()


@dp.callback_query(F.data == "schedule:back_to_post")
async def back_to_post(callback: CallbackQuery):
    if not callback.message or not is_admin_user(callback.from_user.id):
        await callback.answer()
        return
    await send_post_actions(callback.message)
    await callback.answer()


@dp.callback_query(F.data == "schedule:type:daily")
async def schedule_daily(callback: CallbackQuery, state: FSMContext):
    if not callback.message or not is_admin_user(callback.from_user.id):
        await callback.answer()
        return
    await state.set_state(AdminStates.waiting_daily_time)
    await callback.message.answer("Введите время в формате HH:MM. Пример: 09:30")
    await callback.answer()


@dp.callback_query(F.data == "schedule:type:hourly")
async def schedule_hourly(callback: CallbackQuery):
    if not callback.message or not is_admin_user(callback.from_user.id):
        await callback.answer()
        return
    schedule_id = await add_schedule("hourly", None, None)
    if schedule_id is None:
        await callback.message.answer("⚠️ Такое время уже добавлено")
        await send_schedule_list(callback.message)
        await callback.answer()
        return

    item = await get_schedule(schedule_id)
    if item:
        register_schedule_job(item)
    await callback.message.answer("Добавлено расписание: каждый час ✅")
    await send_schedule_list(callback.message)
    await callback.answer()


@dp.callback_query(F.data == "schedule:type:weekly")
async def schedule_weekly(callback: CallbackQuery):
    if not callback.message or not is_admin_user(callback.from_user.id):
        await callback.answer()
        return

    keyboard = InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="Понедельник", callback_data="schedule:weekday:0")],
            [InlineKeyboardButton(text="Вторник", callback_data="schedule:weekday:1")],
            [InlineKeyboardButton(text="Среда", callback_data="schedule:weekday:2")],
            [InlineKeyboardButton(text="Четверг", callback_data="schedule:weekday:3")],
            [InlineKeyboardButton(text="Пятница", callback_data="schedule:weekday:4")],
            [InlineKeyboardButton(text="Суббота", callback_data="schedule:weekday:5")],
            [InlineKeyboardButton(text="Воскресенье", callback_data="schedule:weekday:6")],
            [InlineKeyboardButton(text="⬅️ Назад", callback_data="schedule:add_time")],
        ]
    )
    await send_with_storage_guard(callback.message, "Выберите день недели:", reply_markup=keyboard)
    await callback.answer()


@dp.callback_query(F.data.startswith("schedule:weekday:"))
async def schedule_weekday_selected(callback: CallbackQuery, state: FSMContext):
    if not callback.message or not is_admin_user(callback.from_user.id):
        await callback.answer()
        return

    weekday = int(callback.data.split(":")[-1])
    await state.set_state(AdminStates.waiting_weekly_time)
    await state.update_data(weekly_day=weekday)
    await callback.message.answer("Введите время для еженедельной публикации в формате HH:MM")
    await callback.answer()


@dp.message(AdminStates.waiting_daily_time)
async def save_daily_schedule(message: Message, state: FSMContext):
    if not ensure_admin(message):
        return

    parsed = parse_time(message.text or "")
    if not parsed:
        await message.answer("Неверный формат. Используйте HH:MM, например 14:00")
        return

    schedule_id = await add_schedule("daily", parsed, None)
    if schedule_id is None:
        await state.clear()
        await message.answer("⚠️ Такое время уже добавлено")
        await send_schedule_list(message)
        return

    item = await get_schedule(schedule_id)
    if item:
        register_schedule_job(item)
    await state.clear()

    await message.answer(f"Запланировано на {parsed} (Europe/Berlin) ✅")
    await send_schedule_list(message)


@dp.message(AdminStates.waiting_weekly_time)
async def save_weekly_schedule(message: Message, state: FSMContext):
    if not ensure_admin(message):
        return

    parsed = parse_time(message.text or "")
    if not parsed:
        await message.answer("Неверный формат. Используйте HH:MM")
        return

    data = await state.get_data()
    weekday = data.get("weekly_day")
    if weekday is None:
        await state.clear()
        await message.answer("Не удалось определить день недели. Начните заново.")
        return

    schedule_id = await add_schedule("weekly", parsed, int(weekday))
    if schedule_id is None:
        await state.clear()
        await message.answer("⚠️ Такое время уже добавлено")
        await send_schedule_list(message)
        return

    item = await get_schedule(schedule_id)
    if item:
        register_schedule_job(item)

    await state.clear()
    await message.answer(f"Запланировано на {parsed} (Europe/Berlin) ✅")
    await send_schedule_list(message)


@dp.callback_query(F.data.startswith("schedule:item:"))
async def schedule_item_menu(callback: CallbackQuery):
    if not callback.message or not is_admin_user(callback.from_user.id):
        await callback.answer()
        return

    schedule_id = int(callback.data.split(":")[-1])
    item = await get_schedule(schedule_id)
    if not item:
        await callback.message.answer("Расписание не найдено.")
        await callback.answer()
        return

    keyboard = InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="🗑 Удалить", callback_data=f"schedule:delete:{schedule_id}")],
            [InlineKeyboardButton(text="✏️ Изменить", callback_data=f"schedule:edit:{schedule_id}")],
            [InlineKeyboardButton(text="⬅️ Назад", callback_data="schedule:list")],
        ]
    )
    await send_with_storage_guard(callback.message, f"Выбрано: {schedule_label(item)}", reply_markup=keyboard)
    await callback.answer()


@dp.callback_query(F.data == "schedule:list")
async def schedule_back_to_list(callback: CallbackQuery):
    if not callback.message or not is_admin_user(callback.from_user.id):
        await callback.answer()
        return
    await send_schedule_list(callback.message)
    await callback.answer()


@dp.callback_query(F.data.startswith("schedule:delete:"))
async def schedule_delete(callback: CallbackQuery):
    if not callback.message or not is_admin_user(callback.from_user.id):
        await callback.answer()
        return

    schedule_id = int(callback.data.split(":")[-1])
    await delete_schedule(schedule_id)
    remove_schedule_job(schedule_id)
    await callback.message.answer("Расписание удалено ✅")
    await send_schedule_list(callback.message)
    await callback.answer()


@dp.callback_query(F.data.startswith("schedule:edit:"))
async def schedule_edit(callback: CallbackQuery, state: FSMContext):
    if not callback.message or not is_admin_user(callback.from_user.id):
        await callback.answer()
        return

    schedule_id = int(callback.data.split(":")[-1])
    item = await get_schedule(schedule_id)
    if not item:
        await callback.message.answer("Расписание не найдено.")
        await callback.answer()
        return

    if item["schedule_type"] == "hourly":
        await callback.message.answer("Для типа 'Каждый час' изменение времени не требуется.")
        await callback.answer()
        return

    await state.set_state(AdminStates.waiting_edit_time)
    await state.update_data(edit_schedule_id=schedule_id)
    await callback.message.answer("Введите новое время в формате HH:MM")
    await callback.answer()


@dp.message(AdminStates.waiting_edit_time)
async def schedule_edit_save(message: Message, state: FSMContext):
    if not ensure_admin(message):
        return

    parsed = parse_time(message.text or "")
    if not parsed:
        await message.answer("Неверный формат. Используйте HH:MM")
        return

    data = await state.get_data()
    schedule_id = data.get("edit_schedule_id")
    if not schedule_id:
        await state.clear()
        await message.answer("Сессия редактирования устарела, попробуйте снова.")
        return

    try:
        await update_schedule_time(int(schedule_id), parsed)
    except ValueError:
        await state.clear()
        await message.answer("⚠️ Такое время уже добавлено")
        await send_schedule_list(message)
        return

    updated = await get_schedule(int(schedule_id))
    if updated:
        register_schedule_job(updated)

    await state.clear()
    await message.answer(f"Запланировано на {parsed} (Europe/Berlin) ✅")
    await send_schedule_list(message)


async def _notify_admin_about_buyer_message(message: Message, token: str) -> None:
    sender = message.from_user
    sender_id = sender.id if sender else None
    username = f"@{sender.username}" if sender and sender.username else "отсутствует"
    full_name = (sender.full_name if sender else "") or "без имени"
    safe_name = html.escape(full_name)
    user_link = (
        f'<a href="tg://user?id={sender_id}">{safe_name}</a>' if sender_id else safe_name
    )
    body = message.text or message.caption or "[без текста]"
    contact_markup = InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="✉️ Написать",
                    url=f"tg://user?id={sender_id}",
                )
            ]
        ]
    ) if sender_id else None

    try:
        await bot.forward_message(ADMIN_ID, message.chat.id, message.message_id)
    except TelegramBadRequest as exc:
        description = (exc.message or "").lower()
        if "forward" in description and ("restricted" in description or "can't" in description):
            await bot.copy_message(
                chat_id=ADMIN_ID,
                from_chat_id=message.chat.id,
                message_id=message.message_id,
            )
        else:
            raise

    await bot.send_message(
        ADMIN_ID,
        "\n".join(
            [
                "📩 Новое сообщение покупателя",
                f"token: {token}",
                f"Имя: {user_link}",
                f"ID: {sender_id if sender_id is not None else 'unknown'}",
                f"Username: {username}",
                "",
                body,
            ]
        ),
        parse_mode="HTML",
        reply_markup=contact_markup,
    )


@dp.message(SupportStates.waiting_message, F.chat.type == "private")
async def support_message_forward(message: Message, state: FSMContext):
    if ensure_admin(message):
        await state.clear()
        return

    sender = message.from_user

    try:
        await _notify_admin_about_buyer_message(message, SUPPORT_PAYLOAD)
        logger.info("forward buyer message success user_id=%s token=%s", sender.id if sender else None, SUPPORT_PAYLOAD)
    except Exception:
        logger.exception("forward buyer message fail user_id=%s token=%s", sender.id if sender else None, SUPPORT_PAYLOAD)
        await message.answer("Не удалось отправить ваше сообщение. Попробуйте ещё раз чуть позже.")
        return

    try:
        await _send_buyer_reply(message.chat.id)
        logger.info("post-reply success user_id=%s token=%s", sender.id if sender else None, SUPPORT_PAYLOAD)
    except Exception:
        logger.exception("post-reply fail user_id=%s token=%s", sender.id if sender else None, SUPPORT_PAYLOAD)
        await message.answer("Сообщение продавцу отправлено, но не удалось отправить подтверждение. Попробуйте позже.")
        return

    await state.clear()


@dp.message(ContactStates.waiting_message, F.chat.type == "private")
async def contact_message_forward(message: Message, state: FSMContext):
    if ensure_admin(message):
        await state.clear()
        return

    data = await state.get_data()
    token = data.get("contact_token")
    if not token:
        await state.clear()
        await message.answer("Ссылка устарела или неверна.")
        return

    sender = message.from_user

    try:
        await _notify_admin_about_buyer_message(message, token)
        logger.info("forward buyer message success user_id=%s token=%s", sender.id if sender else None, token)
    except Exception:
        logger.exception("forward buyer message fail user_id=%s token=%s", sender.id if sender else None, token)
        await message.answer("Не удалось отправить ваше сообщение. Попробуйте ещё раз чуть позже.")
        return

    try:
        await _send_buyer_reply(message.chat.id)
        logger.info("post-reply success user_id=%s token=%s", sender.id if sender else None, token)
    except Exception:
        logger.exception("post-reply fail user_id=%s token=%s", sender.id if sender else None, token)
        await message.answer("Сообщение продавцу отправлено, но не удалось отправить подтверждение. Попробуйте позже.")
        return

    await state.clear()


@dp.message(Command("current_post"))
async def current_post_in_storage(message: Message):
    if int(message.chat.id) != int(STORAGE_CHAT_ID):
        return
    if not ensure_admin(message):
        return
    await send_post_preview(message)


VALID_AUTOREPLY_MODES = {"first_message_only", "offline_over_minutes", "both"}


async def get_worker_autoreply_settings() -> dict:
    pool = await get_db_pool()
    row = await pool.fetchrow(
        """
        SELECT enabled, reply_text, template_source, template_storage_chat_id, template_storage_message_ids,
               trigger_mode, offline_threshold_minutes, cooldown_seconds, template_updated_at
        FROM worker_autoreply_settings
        WHERE id = 1
        """
    )
    if not row:
        return {
            "enabled": True,
            "reply_text": "Здравствуйте! Я технический аккаунт рассылки. Ответим вам позже.",
            "template_source": "text",
            "template_storage_chat_id": None,
            "template_storage_message_ids": [],
            "trigger_mode": "both",
            "offline_threshold_minutes": 60,
            "cooldown_seconds": 3600,
            "template_updated_at": None,
        }
    mode = str(row["trigger_mode"] or "both")
    if mode not in VALID_AUTOREPLY_MODES:
        mode = "both"
    template_source = str(row["template_source"] or "text")
    if template_source not in {"text", "storage"}:
        template_source = "text"
    return {
        "enabled": bool(row["enabled"]),
        "reply_text": str(row["reply_text"] or "Здравствуйте! Я технический аккаунт рассылки. Ответим вам позже."),
        "template_source": template_source,
        "template_storage_chat_id": int(row["template_storage_chat_id"]) if row["template_storage_chat_id"] is not None else None,
        "template_storage_message_ids": [int(v) for v in (row["template_storage_message_ids"] or [])],
        "trigger_mode": mode,
        "offline_threshold_minutes": max(0, int(row["offline_threshold_minutes"] or 60)),
        "cooldown_seconds": max(0, int(row["cooldown_seconds"] or 3600)),
        "template_updated_at": row["template_updated_at"],
    }


async def update_worker_autoreply_settings(**kwargs) -> None:
    allowed = {
        "enabled",
        "reply_text",
        "template_source",
        "template_storage_chat_id",
        "template_storage_message_ids",
        "template_updated_at",
        "trigger_mode",
        "offline_threshold_minutes",
        "cooldown_seconds",
    }
    updates = {k: v for k, v in kwargs.items() if k in allowed and v is not None}
    if not updates:
        return
    parts = []
    values = []
    idx = 1
    for key, value in updates.items():
        parts.append(f"{key} = ${idx}")
        values.append(value)
        idx += 1
    parts.append("updated_at = NOW()")
    pool = await get_db_pool()
    await pool.execute(
        f"UPDATE worker_autoreply_settings SET {', '.join(parts)} WHERE id = 1",
        *values,
    )


def _autoreply_settings_text(settings: dict) -> str:
    mode_labels = {
        "first_message_only": "🎯 Один раз",
        "offline_over_minutes": "🕒 Только оффлайн",
        "both": "🧠 Умный",
    }
    cooldown_minutes = settings["cooldown_seconds"] // 60
    template_source = str(settings.get("template_source") or "text")
    is_storage_template = template_source in {"storage", "storage_forward"}
    template_mode = "📦 Storage-forward" if is_storage_template else "📝 Текст"
    template_updated_at = settings.get("template_updated_at")
    if is_storage_template:
        if isinstance(template_updated_at, datetime):
            if template_updated_at.tzinfo is None:
                template_updated_at = template_updated_at.replace(tzinfo=timezone.utc)
            updated_label = template_updated_at.astimezone(TZ).strftime("%d.%m %H:%M")
            template_text = f"Текст: ✅ обновлён ({updated_label})"
        else:
            template_text = "Текст: ✅ обновлён"
    else:
        template_text = f"Текст:\n{settings['reply_text']}"
    return "\n".join([
        "🤖 Настройки автоответчика worker",
        f"Статус: {'включен' if settings['enabled'] else 'выключен'}",
        f"Шаблон: {template_mode}",
        f"Режим: {mode_labels.get(settings['trigger_mode'], settings['trigger_mode'])}",
        f"Оффлайн через: {settings['offline_threshold_minutes']} мин",
        f"Повтор через: {cooldown_minutes} мин",
        "",
        template_text,
    ])


def worker_autoreply_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="✅ Включить", callback_data="wa:enable"), InlineKeyboardButton(text="⛔ Выключить", callback_data="wa:disable")],
        [InlineKeyboardButton(text="📝 Текст", callback_data="wa:text")],
        [InlineKeyboardButton(text="🎯 Один раз", callback_data="wa:mode:first_message_only")],
        [InlineKeyboardButton(text="🕒 Только оффлайн", callback_data="wa:mode:offline_over_minutes")],
        [InlineKeyboardButton(text="🧠 Умный", callback_data="wa:mode:both")],
        [InlineKeyboardButton(text="🕒 Оффлайн через", callback_data="wa:offline")],
        [InlineKeyboardButton(text="⏳ Повтор через", callback_data="wa:cooldown")],
    ])


@dp.message(F.text == "🤖 Автоответчик")
async def worker_autoreply_menu(message: Message, state: FSMContext):
    if int(message.chat.id) == int(STORAGE_CHAT_ID):
        await message.answer("⚠️ Эти кнопки работают только в личке с ботом.")
        return

    logger.info(
        "HANDLER autoreply_menu fired chat_id=%s user_id=%s text=%r",
        message.chat.id,
        message.from_user.id if message.from_user else None,
        message.text,
    )

    from_user_id = message.from_user.id if message.from_user else None
    chat_id = message.chat.id if message.chat else None
    if not ensure_admin(message):
        sender_chat_id = message.sender_chat.id if message.sender_chat else None
        logger.info(
            "autoreply_menu denied: from_user=%s sender_chat=%s chat_id=%s",
            from_user_id,
            sender_chat_id,
            chat_id,
        )
        if message.chat and message.chat.type == "private":
            await message.answer("Недоступно (нужны права админа)")
        return
    await state.clear()
    try:
        settings = await get_worker_autoreply_settings()
    except Exception as exc:
        logger.exception("Failed to load worker autoreply settings")
        await message.answer(f"Ошибка чтения настроек из БД: {exc}")
        return
    await send_with_storage_guard(message, _autoreply_settings_text(settings), reply_markup=worker_autoreply_keyboard())


@dp.callback_query(F.data.in_({"wa:enable", "wa:disable"}))
async def worker_autoreply_toggle(callback: CallbackQuery):
    if not callback.message or not is_admin_user(callback.from_user.id):
        await callback.answer("Недоступно", show_alert=True)
        return
    await update_worker_autoreply_settings(enabled=callback.data == "wa:enable")
    settings = await get_worker_autoreply_settings()
    await send_with_storage_guard(callback.message, _autoreply_settings_text(settings), reply_markup=worker_autoreply_keyboard())
    await callback.answer("Сохранено")


@dp.callback_query(F.data.startswith("wa:mode:"))
async def worker_autoreply_mode(callback: CallbackQuery):
    if not callback.message or not is_admin_user(callback.from_user.id):
        await callback.answer("Недоступно", show_alert=True)
        return
    mode = callback.data.split(":", 2)[-1]
    if mode not in VALID_AUTOREPLY_MODES:
        await callback.answer("Некорректный режим", show_alert=True)
        return
    await update_worker_autoreply_settings(trigger_mode=mode)
    settings = await get_worker_autoreply_settings()
    await send_with_storage_guard(callback.message, _autoreply_settings_text(settings), reply_markup=worker_autoreply_keyboard())
    await callback.answer("Сохранено")


@dp.callback_query(F.data == "wa:text")
async def worker_autoreply_text_start(callback: CallbackQuery, state: FSMContext):
    if not callback.message or not is_admin_user(callback.from_user.id):
        await callback.answer("Недоступно", show_alert=True)
        return
    await state.set_state(AdminStates.waiting_autoreply_text)
    await callback.message.answer(
        "Отправьте новый текст автоответа ОДНИМ сообщением.\n\n"
        "❗ Не забудьте указать приписку и ссылку на продавца.\n"
        "Пример:\n"
        "👉 Написать продавцу: https://t.me/username"
    )
    await callback.answer()


async def _cleanup_previous_worker_storage_template() -> None:
    settings = await get_worker_autoreply_settings()
    if settings.get("template_source") != "storage":
        return
    old_chat_id = settings.get("template_storage_chat_id")
    old_ids = [int(v) for v in (settings.get("template_storage_message_ids") or []) if int(v) > 0]
    if not old_chat_id or not old_ids:
        return
    for message_id in old_ids:
        try:
            await bot.delete_message(chat_id=int(old_chat_id), message_id=int(message_id))
        except Exception:
            logger.warning(
                "worker template cleanup failed chat_id=%s message_id=%s",
                old_chat_id,
                message_id,
                exc_info=True,
            )


async def _store_worker_messages_in_storage(messages: list[Message]) -> list[int]:
    stored_message_ids: list[int] = []
    for item in messages:
        copied = await bot.copy_message(
            chat_id=STORAGE_CHAT_ID,
            from_chat_id=item.chat.id,
            message_id=item.message_id,
        )
        stored_message_ids.append(int(copied.message_id))
    return stored_message_ids


async def _save_worker_template_from_messages(message: Message, messages: list[Message], state: FSMContext) -> None:
    await _cleanup_previous_worker_storage_template()
    stored_message_ids = await _store_worker_messages_in_storage(messages)

    await update_worker_autoreply_settings(
        template_source="storage",
        template_storage_chat_id=int(STORAGE_CHAT_ID),
        template_storage_message_ids=stored_message_ids,
        template_updated_at=datetime.now(timezone.utc),
    )
    await state.clear()
    await message.answer("✅ Шаблон автоответа обновлён")
    settings = await get_worker_autoreply_settings()
    await send_with_storage_guard(message, _autoreply_settings_text(settings), reply_markup=worker_autoreply_keyboard())


async def _flush_worker_template_media_group_with_delay(media_group_id: str, message: Message, state: FSMContext) -> None:
    try:
        await asyncio.sleep(MEDIA_GROUP_BUFFER_TIMEOUT_SECONDS)
        buffer_data = worker_template_media_group_buffers.pop(media_group_id, None)
        if not buffer_data:
            return
        messages = list(buffer_data.get("messages") or [])
        if messages:
            await _save_worker_template_from_messages(message, messages, state)
    except asyncio.CancelledError:
        pass


@dp.callback_query(F.data == "wa:offline")
async def worker_autoreply_offline_start(callback: CallbackQuery, state: FSMContext):
    if not callback.message or not is_admin_user(callback.from_user.id):
        await callback.answer("Недоступно", show_alert=True)
        return
    await state.set_state(AdminStates.waiting_autoreply_offline_threshold)
    await callback.message.answer("Введите offline_threshold_minutes (целое число).")
    await callback.answer()


@dp.callback_query(F.data == "wa:cooldown")
async def worker_autoreply_cooldown_start(callback: CallbackQuery, state: FSMContext):
    if not callback.message or not is_admin_user(callback.from_user.id):
        await callback.answer("Недоступно", show_alert=True)
        return
    await state.set_state(AdminStates.waiting_autoreply_cooldown)
    await callback.message.answer(
        'Введите "Повтор через" в минутах (целое число).\n'
        "Например: 10\n"
        "0 — отключить повтор."
    )
    await callback.answer()


@dp.message(AdminStates.waiting_autoreply_text)
async def worker_autoreply_text_save(message: Message, state: FSMContext):
    if not ensure_admin(message):
        return

    if message.media_group_id:
        buffer_data = worker_template_media_group_buffers.get(message.media_group_id)
        if not buffer_data:
            task = asyncio.create_task(
                _flush_worker_template_media_group_with_delay(message.media_group_id, message, state)
            )
            buffer_data = {"messages": [], "task": task}
            worker_template_media_group_buffers[message.media_group_id] = buffer_data
        buffer_data["messages"].append(message)
        return

    if not (message.text or message.caption or message.photo or message.video or message.document or message.animation):
        await message.answer("Поддерживаются текст/фото/видео/документ/альбом.")
        return

    await _save_worker_template_from_messages(message, [message], state)


@dp.message(AdminStates.waiting_autoreply_offline_threshold)
async def worker_autoreply_offline_save(message: Message, state: FSMContext):
    if not ensure_admin(message):
        return
    try:
        value = max(0, int((message.text or "").strip()))
    except ValueError:
        await message.answer("Нужно целое число.")
        return
    await update_worker_autoreply_settings(offline_threshold_minutes=value)
    await state.clear()
    settings = await get_worker_autoreply_settings()
    await send_with_storage_guard(message, _autoreply_settings_text(settings), reply_markup=worker_autoreply_keyboard())


@dp.message(AdminStates.waiting_autoreply_cooldown)
async def worker_autoreply_cooldown_save(message: Message, state: FSMContext):
    if not ensure_admin(message):
        return
    try:
        minutes = max(0, int((message.text or "").strip()))
    except ValueError:
        await message.answer("Нужно целое число.")
        return
    cooldown_seconds = minutes * 60
    await update_worker_autoreply_settings(cooldown_seconds=cooldown_seconds)
    await state.clear()
    settings = await get_worker_autoreply_settings()
    await send_with_storage_guard(message, _autoreply_settings_text(settings), reply_markup=worker_autoreply_keyboard())


@dp.message(F.chat.type == "private")
async def private_message_fallback(message: Message, state: FSMContext):
    if ensure_admin(message):
        logger.info(
            "private_fallback skip for admin chat_id=%s user_id=%s text=%r",
            message.chat.id,
            message.from_user.id if message.from_user else None,
            message.text,
        )
        # Админские сообщения НЕ обрабатываем тут, пропускаем к админ-хендлерам ниже/выше
        raise SkipHandler()

    logger.info(
        "private_fallback handled for user chat_id=%s user_id=%s text=%r",
        message.chat.id,
        message.from_user.id if message.from_user else None,
        message.text,
    )

    current_state = await state.get_state()
    if current_state in {
        SupportStates.waiting_message.state,
        ContactStates.waiting_message.state,
    }:
        return

    user_id = message.from_user.id if message.from_user else None
    is_start_message = (message.text or "").strip().startswith("/start")

    if user_id and not is_start_message:
        buyer_state = await get_buyer_state(user_id)
        if bool(buyer_state.get("awaiting_contact_button")):
            nudge_sent = await try_touch_buyer_button_nudge_cooldown(user_id, cooldown_seconds=30)
            if not nudge_sent:
                logger.info("private nudge skipped due cooldown user_id=%s", user_id)
                return

            await message.answer(
                "🌙 Секундочку!\n\n"
                "Чтобы я смог передать сообщение продавцу и оформить заказ,\n"
                "пожалуйста нажми кнопку ниже 👇\n\n",
                reply_markup=buyer_contact_inline_keyboard(),
            )
            logger.info("private nudge sent because awaiting_contact_button=true user_id=%s", user_id)
            return

    await send_buyer_pre_reply(message.chat.id)
    logger.info(
        "private fallback -> pre-reply shown chat_id=%s user_id=%s text=%r",
        message.chat.id,
        user_id,
        message.text,
    )


async def restore_scheduler() -> None:
    pool = await get_db_pool()
    rows = await pool.fetch(
        """
        SELECT id, schedule_type, time_text, weekday
        FROM schedules
        WHERE enabled = TRUE
        ORDER BY schedule_type, weekday NULLS FIRST, time_text
        """
    )

    for row in rows:
        register_schedule_job(
            {
                "id": row["id"],
                "schedule_type": row["schedule_type"],
                "time_text": row["time_text"],
                "weekday": row["weekday"],
            }
        )


async def main() -> None:
    global BOT_USERNAME, BOT_ID
    mirror_bots: list[tuple[Bot, Dispatcher]] = []
    try:
        await init_db()
        me = await bot.get_me()
        BOT_USERNAME = me.username or ""
        BOT_ID = me.id
        await bot.set_my_commands([], scope=BotCommandScopeDefault())
        await bot.set_my_commands([], scope=BotCommandScopeChat(chat_id=STORAGE_CHAT_ID))
        await ensure_storage_panel_message()
        logger.info("Bot commands set for storage scope chat_id=%s", STORAGE_CHAT_ID)
        scheduler.add_job(safe_cleanup_storage_posts, "interval", seconds=STORAGE_CLEANUP_EVERY_SECONDS, id="storage_safe_cleanup", replace_existing=True)
        scheduler.start()
        await restore_scheduler()

        pool = await get_db_pool()
        mirror_rows = await pool.fetch(
            """
            SELECT owner_user_id, workspace_key, worker_bot_token, storage_chat_id, tz_name
            FROM tenant_profiles
            WHERE enabled = TRUE
              AND NULLIF(trim(worker_bot_token), '') IS NOT NULL
            ORDER BY owner_user_id
            """
        )
        for row in mirror_rows:
            token = (row["worker_bot_token"] or "").strip()
            if not token or token == BOT_TOKEN:
                continue
            try:
                mirror_bots.append(build_tenant_mirror_dispatcher(pool, dict(row)))
            except Exception:
                logger.exception("tenant mirror bot init failed owner_id=%s", row["owner_user_id"])

        await asyncio.gather(
            dp.start_polling(bot),
            *[dp_m.start_polling(bot_m) for bot_m, dp_m in mirror_bots],
        )
    finally:
        with suppress(Exception):
            scheduler.shutdown(wait=False)
        if db_pool is not None:
            await db_pool.close()
        for bot_m, _ in mirror_bots:
            with suppress(Exception):
                await bot_m.session.close()
        with suppress(Exception):
            await bot.session.close()


if __name__ == "__main__":
    asyncio.run(main())
