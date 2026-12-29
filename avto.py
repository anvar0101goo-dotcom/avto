import asyncio
import copy
import logging
import os
import re
import signal
import sys
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

import aiosqlite
from aiogram import Bot, Dispatcher, F, Router
from aiogram.exceptions import TelegramBadRequest
from aiogram.filters import CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup, Message
from aiogram.utils.keyboard import InlineKeyboardBuilder
from dotenv import load_dotenv
from telethon import TelegramClient, events
from telethon.errors import (
    FloodWaitError,
    InviteHashExpiredError,
    InviteHashInvalidError,
    UserAlreadyParticipantError,
)
from telethon.tl.functions.messages import CheckChatInviteRequest, ImportChatInviteRequest
from telethon.tl.types import (
    Channel,
    Chat,
    ChatInviteAlready,
    Message as TelethonMessage,
    MessageEntityTextUrl,
    MessageEntityUrl,
    TypeMessageEntity,
)

# ==============================================================================
# 1. KONFIGURATSIYA VA LOGLASH
# ==============================================================================
BASE_DIR = Path(__file__).resolve().parent
LOGS_DIR = BASE_DIR / "logs"
LOGS_DIR.mkdir(exist_ok=True)

load_dotenv(BASE_DIR / ".env")


@dataclass(frozen=True)
class Config:
    bot_token: str
    api_id: int
    api_hash: str
    session_name: str
    admin_id: int
    db_path: str
    album_delay: float = 1.6
    max_retries: int = 3


def load_config() -> Config:
    bot_token = os.getenv("BOT_TOKEN", "8818998082:AAHYHJI3aHrj7h5vSFMnNPqMk2CgPStjxAA").strip()
    api_id_raw = os.getenv("API_ID", "34574780").strip()
    api_hash = os.getenv("API_HASH", "1327d16c4146c9204e636468409eb55d").strip()
    session_name = os.getenv("SESSION_NAME", "userbot_session").strip()
    admin_id_raw = os.getenv("ADMIN_ID", "7628857224").strip()
    db_path = os.getenv("DB_PATH", str(BASE_DIR / "autopost.db")).strip()

    if not all([bot_token, api_id_raw, api_hash, admin_id_raw]):
        raise ValueError(
            ".env faylida BOT_TOKEN, API_ID, API_HASH va ADMIN_ID to'liq kiritilishi shart!"
        )

    try:
        api_id = int(api_id_raw)
        admin_id = int(admin_id_raw)
    except ValueError as exc:
        raise ValueError("API_ID va ADMIN_ID butun son bo'lishi kerak!") from exc

    return Config(
        bot_token=bot_token,
        api_id=api_id,
        api_hash=api_hash,
        session_name=str(BASE_DIR / session_name),
        admin_id=admin_id,
        db_path=db_path,
    )


def setup_logging() -> logging.Logger:
    log_file = LOGS_DIR / "bot.log"
    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s"
    )
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    if not root.handlers:
        file_handler = logging.FileHandler(log_file, encoding="utf-8")
        file_handler.setFormatter(formatter)
        stream_handler = logging.StreamHandler()
        stream_handler.setFormatter(formatter)
        root.addHandler(file_handler)
        root.addHandler(stream_handler)

    logging.getLogger("telethon").setLevel(logging.WARNING)
    logging.getLogger("aiogram").setLevel(logging.INFO)
    return logging.getLogger("AutoPostManager")


logger = setup_logging()


# ==============================================================================
# 2. MA'LUMOTLAR BAZASI (SQLite + aiosqlite + WAL)
# ==============================================================================
class Database:
    def __init__(self, db_path: str):
        self.db_path = db_path
        self._conn: Optional[aiosqlite.Connection] = None
        self._lock = asyncio.Lock()

    async def connect(self) -> None:
        self._conn = await aiosqlite.connect(self.db_path)
        self._conn.row_factory = aiosqlite.Row
        await self._conn.execute("PRAGMA journal_mode = WAL;")
        await self._conn.execute("PRAGMA foreign_keys = ON;")
        await self._conn.execute("PRAGMA synchronous = NORMAL;")
        await self._init_schema()

    async def close(self) -> None:
        if self._conn:
            await self._conn.close()
            self._conn = None

    @property
    def conn(self) -> aiosqlite.Connection:
        if not self._conn:
            raise RuntimeError("Database ulanmagan. Avval connect() chaqiring.")
        return self._conn

    async def _init_schema(self) -> None:
        async with self._lock:
            await self.conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS target_channels (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    chat_id INTEGER UNIQUE NOT NULL,
                    title TEXT NOT NULL,
                    username TEXT,
                    invite_link TEXT,
                    is_private INTEGER DEFAULT 0,
                    created_at TEXT DEFAULT CURRENT_TIMESTAMP
                );

                CREATE TABLE IF NOT EXISTS source_channels (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    chat_id INTEGER UNIQUE NOT NULL,
                    title TEXT NOT NULL,
                    username TEXT,
                    invite_link TEXT,
                    is_private INTEGER DEFAULT 0,
                    target_chat_id INTEGER,
                    is_active INTEGER DEFAULT 1,
                    created_at TEXT DEFAULT CURRENT_TIMESTAMP,
                    FOREIGN KEY (target_chat_id) REFERENCES target_channels(chat_id) ON DELETE SET NULL
                );

                CREATE TABLE IF NOT EXISTS link_rules (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    old_url TEXT NOT NULL UNIQUE,
                    new_url TEXT NOT NULL,
                    created_at TEXT DEFAULT CURRENT_TIMESTAMP
                );

                CREATE TABLE IF NOT EXISTS settings (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS processed_posts (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    source_chat_id INTEGER NOT NULL,
                    source_msg_id INTEGER NOT NULL,
                    target_chat_id INTEGER,
                    grouped_id INTEGER,
                    post_type TEXT,
                    caption_preview TEXT,
                    status TEXT DEFAULT 'success',
                    error_msg TEXT,
                    created_at TEXT DEFAULT CURRENT_TIMESTAMP,
                    UNIQUE(source_chat_id, source_msg_id)
                );

                CREATE INDEX IF NOT EXISTS idx_processed_status_id
                    ON processed_posts(status, id DESC);
                """
            )
            defaults = {
                "monitoring_active": "1",
                "replace_all_links": "0",
                "default_new_link": "",
                "add_link_if_none": "0",
            }
            for k, v in defaults.items():
                await self.conn.execute(
                    "INSERT OR IGNORE INTO settings (key, value) VALUES (?, ?)", (k, v)
                )
            await self.conn.commit()

    async def get_setting(self, key: str, default: str = "") -> str:
        async with self._lock:
            async with self.conn.execute(
                "SELECT value FROM settings WHERE key = ?", (key,)
            ) as cur:
                row = await cur.fetchone()
                return row["value"] if row else default

    async def set_setting(self, key: str, value: str) -> None:
        async with self._lock:
            await self.conn.execute(
                """
                INSERT INTO settings (key, value) VALUES (?, ?)
                ON CONFLICT(key) DO UPDATE SET value = excluded.value
                """,
                (key, value),
            )
            await self.conn.commit()

    async def add_target_channel(
        self,
        chat_id: int,
        title: str,
        username: Optional[str],
        invite_link: Optional[str],
        is_private: bool,
    ) -> None:
        async with self._lock:
            await self.conn.execute(
                """
                INSERT INTO target_channels (chat_id, title, username, invite_link, is_private)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(chat_id) DO UPDATE SET
                    title = excluded.title,
                    username = excluded.username,
                    invite_link = COALESCE(excluded.invite_link, target_channels.invite_link),
                    is_private = excluded.is_private
                """,
                (chat_id, title, username, invite_link, int(is_private)),
            )
            await self.conn.commit()

    async def get_target_channels(self) -> List[Dict[str, Any]]:
        async with self._lock:
            async with self.conn.execute(
                "SELECT * FROM target_channels ORDER BY id DESC"
            ) as cur:
                return [dict(r) for r in await cur.fetchall()]

    async def delete_target_channel(self, chat_id: int) -> None:
        async with self._lock:
            await self.conn.execute(
                "UPDATE source_channels SET target_chat_id = NULL WHERE target_chat_id = ?",
                (chat_id,),
            )
            await self.conn.execute(
                "DELETE FROM target_channels WHERE chat_id = ?", (chat_id,)
            )
            await self.conn.commit()

    async def add_source_channel(
        self,
        chat_id: int,
        title: str,
        username: Optional[str],
        invite_link: Optional[str],
        is_private: bool,
        target_chat_id: Optional[int] = None,
    ) -> None:
        async with self._lock:
            await self.conn.execute(
                """
                INSERT INTO source_channels (chat_id, title, username, invite_link, is_private, target_chat_id)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(chat_id) DO UPDATE SET
                    title = excluded.title,
                    username = excluded.username,
                    invite_link = COALESCE(excluded.invite_link, source_channels.invite_link),
                    is_private = excluded.is_private,
                    target_chat_id = COALESCE(excluded.target_chat_id, source_channels.target_chat_id)
                """,
                (chat_id, title, username, invite_link, int(is_private), target_chat_id),
            )
            await self.conn.commit()

    async def bind_source_to_target(self, source_chat_id: int, target_chat_id: int) -> None:
        async with self._lock:
            await self.conn.execute(
                "UPDATE source_channels SET target_chat_id = ? WHERE chat_id = ?",
                (target_chat_id, source_chat_id),
            )
            await self.conn.commit()

    async def get_source_channels(self) -> List[Dict[str, Any]]:
        async with self._lock:
            async with self.conn.execute(
                """
                SELECT s.*, t.title AS target_title, t.username AS target_username
                FROM source_channels s
                LEFT JOIN target_channels t ON s.target_chat_id = t.chat_id
                ORDER BY s.id DESC
                """
            ) as cur:
                return [dict(r) for r in await cur.fetchall()]

    async def get_source_by_chat_id(self, chat_id: int) -> Optional[Dict[str, Any]]:
        async with self._lock:
            async with self.conn.execute(
                "SELECT * FROM source_channels WHERE chat_id = ?", (chat_id,)
            ) as cur:
                row = await cur.fetchone()
                return dict(row) if row else None

    async def delete_source_channel(self, chat_id: int) -> None:
        async with self._lock:
            await self.conn.execute(
                "DELETE FROM source_channels WHERE chat_id = ?", (chat_id,)
            )
            await self.conn.commit()

    async def add_link_rule(self, old_url: str, new_url: str) -> None:
        async with self._lock:
            await self.conn.execute(
                """
                INSERT INTO link_rules (old_url, new_url) VALUES (?, ?)
                ON CONFLICT(old_url) DO UPDATE SET new_url = excluded.new_url
                """,
                (old_url.strip(), new_url.strip()),
            )
            await self.conn.commit()

    async def get_link_rules(self) -> List[Dict[str, Any]]:
        async with self._lock:
            async with self.conn.execute(
                "SELECT * FROM link_rules ORDER BY id DESC"
            ) as cur:
                return [dict(r) for r in await cur.fetchall()]

    async def delete_link_rule(self, rule_id: int) -> None:
        async with self._lock:
            await self.conn.execute("DELETE FROM link_rules WHERE id = ?", (rule_id,))
            await self.conn.commit()

    async def is_post_processed(self, source_chat_id: int, source_msg_id: int) -> bool:
        async with self._lock:
            async with self.conn.execute(
                """
                SELECT 1 FROM processed_posts
                WHERE source_chat_id = ? AND source_msg_id = ? AND status = 'success'
                """,
                (source_chat_id, source_msg_id),
            ) as cur:
                return (await cur.fetchone()) is not None

    async def log_post(
        self,
        source_chat_id: int,
        source_msg_id: int,
        target_chat_id: Optional[int],
        grouped_id: Optional[int],
        post_type: str,
        caption_preview: str,
        status: str = "success",
        error_msg: Optional[str] = None,
    ) -> None:
        now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        preview = (caption_preview or "")[:100]
        async with self._lock:
            await self.conn.execute(
                """
                INSERT INTO processed_posts
                (source_chat_id, source_msg_id, target_chat_id, grouped_id, post_type, caption_preview, status, error_msg, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(source_chat_id, source_msg_id) DO UPDATE SET
                    target_chat_id = excluded.target_chat_id,
                    grouped_id = excluded.grouped_id,
                    post_type = excluded.post_type,
                    caption_preview = excluded.caption_preview,
                    status = excluded.status,
                    error_msg = excluded.error_msg,
                    created_at = excluded.created_at
                """,
                (
                    source_chat_id,
                    source_msg_id,
                    target_chat_id,
                    grouped_id,
                    post_type,
                    preview,
                    status,
                    error_msg[:300] if error_msg else None,
                    now,
                ),
            )
            await self.conn.commit()

    async def get_recent_posts(self, limit: int = 10) -> List[Dict[str, Any]]:
        async with self._lock:
            async with self.conn.execute(
                "SELECT * FROM processed_posts ORDER BY id DESC LIMIT ?", (limit,)
            ) as cur:
                return [dict(r) for r in await cur.fetchall()]

    async def get_stats(self) -> Dict[str, Any]:
        async with self._lock:
            async with self.conn.execute("SELECT COUNT(*) FROM source_channels") as cur:
                sources_count = (await cur.fetchone())[0]
            async with self.conn.execute("SELECT COUNT(*) FROM target_channels") as cur:
                targets_count = (await cur.fetchone())[0]
            async with self.conn.execute(
                "SELECT COUNT(*) FROM processed_posts WHERE status = 'success'"
            ) as cur:
                success_count = (await cur.fetchone())[0]
            async with self.conn.execute(
                "SELECT COUNT(*) FROM processed_posts WHERE status = 'error'"
            ) as cur:
                error_count = (await cur.fetchone())[0]
            async with self.conn.execute(
                "SELECT created_at FROM processed_posts WHERE status = 'success' ORDER BY id DESC LIMIT 1"
            ) as cur:
                row = await cur.fetchone()
                last_post_time = row[0] if row else "Hali yo'q"

        monitoring = (await self.get_setting("monitoring_active", "1")) == "1"
        return {
            "sources": sources_count,
            "targets": targets_count,
            "success": success_count,
            "errors": error_count,
            "last_post": last_post_time,
            "monitoring": monitoring,
        }


# ==============================================================================
# 3. LINK ALMASHTIRISH TIZIMI
# ==============================================================================
URL_REGEX = re.compile(
    r"(https?://[^\s<>\"']+|(?:t\.me|telegram\.me)/[a-zA-Z0-9_+/-]+|@[a-zA-Z0-9_]{4,})",
    re.IGNORECASE,
)


def _utf16_len(text: str) -> int:
    return len(text.encode("utf-16-le")) // 2


def _replace_with_entity_shift(
    text: str,
    entities: List[TypeMessageEntity],
    start_char: int,
    end_char: int,
    replacement: str,
) -> Tuple[str, List[TypeMessageEntity]]:
    old_segment = text[start_char:end_char]
    offset_utf16 = _utf16_len(text[:start_char])
    old_len_utf16 = _utf16_len(old_segment)
    new_len_utf16 = _utf16_len(replacement)
    delta = new_len_utf16 - old_len_utf16

    new_text = text[:start_char] + replacement + text[end_char:]
    new_entities: List[TypeMessageEntity] = []

    for ent in entities:
        e = copy.copy(ent)
        if e.offset >= offset_utf16 + old_len_utf16:
            e.offset += delta
            new_entities.append(e)
        elif e.offset + e.length <= offset_utf16:
            new_entities.append(e)
        else:
            if (
                isinstance(e, MessageEntityUrl)
                and e.offset == offset_utf16
                and e.length == old_len_utf16
            ):
                if replacement:
                    e.length = new_len_utf16
                    new_entities.append(e)
            else:
                e.length = max(0, e.length + delta)
                if e.length > 0:
                    new_entities.append(e)

    return new_text, new_entities


def process_links(
    text: Optional[str],
    entities: Optional[List[TypeMessageEntity]],
    rules: List[Dict[str, Any]],
    replace_all: bool = False,
    default_new_link: str = "",
    add_if_none: bool = False,
) -> Tuple[str, List[TypeMessageEntity]]:
    if not text:
        if add_if_none and default_new_link:
            return default_new_link, []
        return "", []

    current_text = text
    current_entities: List[TypeMessageEntity] = [copy.copy(e) for e in (entities or [])]
    found_any_link = False

    for ent in current_entities:
        if isinstance(ent, MessageEntityTextUrl):
            found_any_link = True
            matched = False
            for rule in rules:
                if rule["old_url"].lower() in ent.url.lower():
                    ent.url = rule["new_url"]
                    matched = True
                    break
            if not matched and replace_all and default_new_link:
                ent.url = default_new_link

    for rule in rules:
        old_u = rule["old_url"]
        new_u = rule["new_url"]
        if not old_u or old_u.lower() == new_u.lower():
            continue
        pattern = re.compile(re.escape(old_u), re.IGNORECASE)
        guards = 0
        while guards < 50:
            m = pattern.search(current_text)
            if not m:
                break
            found_any_link = True
            current_text, current_entities = _replace_with_entity_shift(
                current_text, current_entities, m.start(), m.end(), new_u
            )
            guards += 1

    if replace_all and default_new_link:
        matches = list(URL_REGEX.finditer(current_text))
        for m in reversed(matches):
            val = m.group(0)
            found_any_link = True
            if val.lower() == default_new_link.lower():
                continue
            current_text, current_entities = _replace_with_entity_shift(
                current_text, current_entities, m.start(), m.end(), default_new_link
            )

    if not found_any_link and URL_REGEX.search(current_text):
        found_any_link = True

    if not found_any_link and add_if_none and default_new_link:
        current_text = f"{current_text}\n\n{default_new_link}"

    return current_text, current_entities


# ==============================================================================
# 4. TELETHON USERBOT BOSHQARUVCHI
# ==============================================================================
INVITE_PATTERN = re.compile(
    r"(?:https?://)?t\.me/(?:\+|joinchat/)([a-zA-Z0-9_-]+)", re.IGNORECASE
)
USERNAME_PATTERN = re.compile(r"(?:https?://)?t\.me/([a-zA-Z0-9_]{4,})", re.IGNORECASE)


class UserbotManager:
    def __init__(self, session_name: str, api_id: int, api_hash: str):
        self.client = TelegramClient(session_name, api_id, api_hash)

    async def start(self) -> None:
        await self.client.connect()
        if not await self.client.is_user_authorized():
            raise RuntimeError(
                "Telethon akkaunti avtorizatsiya qilinmagan! "
                "Avval terminalda: python avto.py --login buyrug'ini ishga tushiring."
            )
        me = await self.client.get_me()
        logger.info("Telethon userbot ishga tushdi: %s (@%s)", me.first_name, me.username)

    async def resolve_and_join_channel(
        self, link_or_username: str
    ) -> Tuple[int, str, Optional[str], bool]:
        raw = link_or_username.strip()
        if not raw:
            raise ValueError("Kanal havolasi yoki username bo'sh bo'lishi mumkin emas.")

        invite_match = INVITE_PATTERN.search(raw)
        if invite_match:
            invite_hash = invite_match.group(1)
            try:
                checked = await self.client(CheckChatInviteRequest(invite_hash))
                if isinstance(checked, ChatInviteAlready):
                    entity = checked.chat
                else:
                    updates = await self.client(ImportChatInviteRequest(invite_hash))
                    entity = updates.chats[0]
            except UserAlreadyParticipantError:
                checked = await self.client(CheckChatInviteRequest(invite_hash))
                entity = checked.chat
            except (InviteHashExpiredError, InviteHashInvalidError) as e:
                raise ValueError(f"Taklif havolasi yaroqsiz yoki muddati tugagan: {e}") from e

            chat_id = self._normalize_chat_id(entity)
            title = getattr(entity, "title", "Noma'lum kanal")
            username = getattr(entity, "username", None)
            return chat_id, title, username, username is None

        user_match = USERNAME_PATTERN.search(raw)
        target: Any = user_match.group(1) if user_match else raw.lstrip("@")
        if isinstance(target, str) and (
            target.isdigit() or (target.startswith("-") and target[1:].isdigit())
        ):
            target = int(target)

        entity = await self.client.get_entity(target)
        chat_id = self._normalize_chat_id(entity)
        title = getattr(entity, "title", str(target))
        username = getattr(entity, "username", None)
        return chat_id, title, username, username is None

    @staticmethod
    def _normalize_chat_id(entity: Any) -> int:
        raw_id = entity.id
        if isinstance(entity, Channel):
            return int(f"-100{raw_id}")
        if isinstance(entity, Chat):
            return -raw_id
        return raw_id


# ==============================================================================
# 5. POST KO'CHIRISH VA ALBOM QAYTA ISHLASH
# ==============================================================================
class PostHandler:
    def __init__(self, userbot: UserbotManager, db: Database, cfg: Config):
        self.userbot = userbot
        self.db = db
        self.cfg = cfg
        self.client = userbot.client
        self._album_buffers: Dict[int, List[TelethonMessage]] = {}
        self._album_tasks: Dict[int, asyncio.Task] = {}
        self._inflight_messages: Set[Tuple[int, int]] = set()

    def register_handlers(self) -> None:
        self.client.add_event_handler(self._on_new_message, events.NewMessage())

    async def _on_new_message(self, event: events.NewMessage.Event) -> None:
        try:
            if await self.db.get_setting("monitoring_active", "1") != "1":
                return

            msg: TelethonMessage = event.message
            chat_id = event.chat_id
            if not chat_id or not msg:
                return

            key = (chat_id, msg.id)
            if key in self._inflight_messages:
                return

            source = await self.db.get_source_by_chat_id(chat_id)
            if not source or not source.get("is_active"):
                return

            target_chat_id = source.get("target_chat_id")
            if not target_chat_id:
                return

            if await self.db.is_post_processed(chat_id, msg.id):
                return

            if msg.grouped_id:
                gid = msg.grouped_id
                self._album_buffers.setdefault(gid, []).append(msg)
                if gid in self._album_tasks:
                    self._album_tasks[gid].cancel()
                self._album_tasks[gid] = asyncio.create_task(
                    self._flush_album_after_delay(gid, chat_id, target_chat_id)
                )
                return

            self._inflight_messages.add(key)
            try:
                await self._send_single_message(msg, chat_id, target_chat_id)
            finally:
                self._inflight_messages.discard(key)
        except Exception as e:
            logger.exception("Yangi xabarni qayta ishlashda xatolik: %s", e)

    async def _flush_album_after_delay(
        self, grouped_id: int, source_chat_id: int, target_chat_id: int
    ) -> None:
        try:
            await asyncio.sleep(self.cfg.album_delay)
            messages = self._album_buffers.pop(grouped_id, [])
            self._album_tasks.pop(grouped_id, None)
            if not messages:
                return

            unique_msgs = {m.id: m for m in messages}
            ordered = sorted(unique_msgs.values(), key=lambda m: m.id)
            keys = [(source_chat_id, m.id) for m in ordered]
            self._inflight_messages.update(keys)
            try:
                await self._send_album(ordered, source_chat_id, target_chat_id, grouped_id)
            finally:
                for k in keys:
                    self._inflight_messages.discard(k)
        except asyncio.CancelledError:
            pass
        except Exception as e:
            logger.exception("Albomni yuborishda xatolik: %s", e)

    async def _get_link_config(self) -> Tuple[List[Dict[str, Any]], bool, str, bool]:
        rules = await self.db.get_link_rules()
        replace_all = (await self.db.get_setting("replace_all_links", "0")) == "1"
        default_link = await self.db.get_setting("default_new_link", "")
        add_if_none = (await self.db.get_setting("add_link_if_none", "0")) == "1"
        return rules, replace_all, default_link, add_if_none

    @staticmethod
    def _detect_post_type(msg: TelethonMessage) -> str:
        if msg.photo:
            return "photo"
        if msg.gif:
            return "gif"
        if msg.video:
            return "video"
        if msg.audio:
            return "audio"
        if msg.document:
            return "document"
        return "text"

    async def _send_single_message(
        self, msg: TelethonMessage, source_chat_id: int, target_chat_id: int
    ) -> None:
        rules, replace_all, default_link, add_if_none = await self._get_link_config()
        raw_text = msg.message or ""
        new_text, new_entities = process_links(
            raw_text, msg.entities, rules, replace_all, default_link, add_if_none
        )
        post_type = self._detect_post_type(msg)

        for attempt in range(1, self.cfg.max_retries + 1):
            try:
                if post_type == "text":
                    if not new_text:
                        return
                    await self.client.send_message(
                        target_chat_id,
                        new_text,
                        formatting_entities=new_entities or None,
                        link_preview=bool(new_text),
                    )
                else:
                    await self.client.send_file(
                        target_chat_id,
                        file=msg.media,
                        caption=new_text or None,
                        formatting_entities=new_entities or None,
                    )
                await self.db.log_post(
                    source_chat_id, msg.id, target_chat_id, None, post_type, new_text, "success"
                )
                return
            except FloodWaitError as e:
                logger.warning("FloodWait %s soniya kutilmoqda...", e.seconds)
                await asyncio.sleep(e.seconds + 1)
            except Exception as e:
                logger.error(
                    "Post yuborishda xatolik (urinish %d/%d): %s",
                    attempt,
                    self.cfg.max_retries,
                    e,
                )
                if attempt == self.cfg.max_retries:
                    await self.db.log_post(
                        source_chat_id,
                        msg.id,
                        target_chat_id,
                        None,
                        post_type,
                        new_text,
                        "error",
                        str(e),
                    )

    async def _send_album(
        self,
        messages: List[TelethonMessage],
        source_chat_id: int,
        target_chat_id: int,
        grouped_id: int,
    ) -> None:
        rules, replace_all, default_link, add_if_none = await self._get_link_config()
        files = [m.media for m in messages if m.media]
        if not files:
            return

        caption_text = ""
        caption_entities: List[TypeMessageEntity] = []
        for m in messages:
            if m.message:
                caption_text, caption_entities = process_links(
                    m.message, m.entities, rules, replace_all, default_link, add_if_none
                )
                break

        for attempt in range(1, self.cfg.max_retries + 1):
            try:
                await self.client.send_file(
                    target_chat_id,
                    file=files,
                    caption=caption_text or None,
                    formatting_entities=caption_entities or None,
                )
                for m in messages:
                    await self.db.log_post(
                        source_chat_id,
                        m.id,
                        target_chat_id,
                        grouped_id,
                        "album",
                        caption_text,
                        "success",
                    )
                return
            except FloodWaitError as e:
                logger.warning("Albom FloodWait %s soniya...", e.seconds)
                await asyncio.sleep(e.seconds + 1)
            except Exception as e:
                logger.error(
                    "Albom yuborishda xatolik (urinish %d/%d): %s",
                    attempt,
                    self.cfg.max_retries,
                    e,
                )
                if attempt == self.cfg.max_retries:
                    for m in messages:
                        await self.db.log_post(
                            source_chat_id,
                            m.id,
                            target_chat_id,
                            grouped_id,
                            "album",
                            caption_text,
                            "error",
                            str(e),
                        )


# ==============================================================================
# 6. AIOGRAM 3 ADMIN PANEL
# ==============================================================================
class AdminStates(StatesGroup):
    waiting_source_link = State()
    waiting_target_link = State()
    waiting_link_rule = State()
    waiting_default_link = State()


def main_menu_kb(monitoring: bool) -> InlineKeyboardMarkup:
    mon_btn = (
        InlineKeyboardButton(text="⏸ Monitoringni to'xtatish", callback_data="mon_stop")
        if monitoring
        else InlineKeyboardButton(text="▶️ Monitoringni boshlash", callback_data="mon_start")
    )
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="📥 Manba kanallar", callback_data="sources"),
                InlineKeyboardButton(text="📤 Qabul qiluvchi kanallar", callback_data="targets"),
            ],
            [
                InlineKeyboardButton(text="🔗 Link sozlamalari", callback_data="links"),
                InlineKeyboardButton(text="⚙️ Bot sozlamalari", callback_data="settings"),
            ],
            [
                InlineKeyboardButton(text="📊 Statistika", callback_data="stats"),
                InlineKeyboardButton(text="📋 Oxirgi postlar", callback_data="recent"),
            ],
            [mon_btn],
        ]
    )


def back_home_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[[InlineKeyboardButton(text="🏠 BOSH SAHIFA", callback_data="home")]]
    )


async def safe_edit(
    call: CallbackQuery,
    text: str,
    reply_markup: Optional[InlineKeyboardMarkup] = None,
    parse_mode: str = "HTML",
) -> None:
    if not call.message:
        return
    try:
        await call.message.edit_text(text, reply_markup=reply_markup, parse_mode=parse_mode)
    except TelegramBadRequest as exc:
        if "message is not modified" not in str(exc).lower():
            raise


def create_admin_router(db: Database, userbot: UserbotManager, admin_id: int) -> Router:
    router = Router()

    def is_admin(user_id: Optional[int]) -> bool:
        return user_id == admin_id

    @router.message(CommandStart())
    async def cmd_start(message: Message, state: FSMContext) -> None:
        if not message.from_user or not is_admin(message.from_user.id):
            return
        await state.clear()
        monitoring = (await db.get_setting("monitoring_active", "1")) == "1"
        status_txt = "🟢 FAOL" if monitoring else "🔴 TO'XTATILGAN"
        await message.answer(
            f"<b>AUTO POST MANAGER</b>\n\nMonitoring holati: {status_txt}\nBoshqaruv panelidan kerakli bo'limni tanlang:",
            reply_markup=main_menu_kb(monitoring),
            parse_mode="HTML",
        )

    @router.callback_query(F.data == "home")
    async def cb_home(call: CallbackQuery, state: FSMContext) -> None:
        if not is_admin(call.from_user.id):
            return
        await state.clear()
        monitoring = (await db.get_setting("monitoring_active", "1")) == "1"
        status_txt = "🟢 FAOL" if monitoring else "🔴 TO'XTATILGAN"
        await safe_edit(
            call,
            f"<b>AUTO POST MANAGER</b>\n\nMonitoring holati: {status_txt}",
            reply_markup=main_menu_kb(monitoring),
        )
        await call.answer()

    @router.callback_query(F.data == "mon_start")
    async def cb_mon_start(call: CallbackQuery) -> None:
        if not is_admin(call.from_user.id):
            return
        await db.set_setting("monitoring_active", "1")
        await safe_edit(
            call,
            "<b>AUTO POST MANAGER</b>\n\nMonitoring holati: 🟢 FAOL",
            reply_markup=main_menu_kb(True),
        )
        await call.answer("Monitoring yoqildi")

    @router.callback_query(F.data == "mon_stop")
    async def cb_mon_stop(call: CallbackQuery) -> None:
        if not is_admin(call.from_user.id):
            return
        await db.set_setting("monitoring_active", "0")
        await safe_edit(
            call,
            "<b>AUTO POST MANAGER</b>\n\nMonitoring holati: 🔴 TO'XTATILGAN",
            reply_markup=main_menu_kb(False),
        )
        await call.answer("Monitoring to'xtatildi")

    @router.callback_query(F.data == "stats")
    async def cb_stats(call: CallbackQuery) -> None:
        if not is_admin(call.from_user.id):
            return
        st = await db.get_stats()
        text = (
            "<b>📊 STATISTIKA</b>\n\n"
            f"• Jami manba kanallar: <b>{st['sources']}</b>\n"
            f"• Jami qabul qiluvchi kanallar: <b>{st['targets']}</b>\n"
            f"• Ko'chirilgan postlar: <b>{st['success']}</b>\n"
            f"• Xatoliklar: <b>{st['errors']}</b>\n"
            f"• Oxirgi post vaqti: <code>{st['last_post']}</code>\n"
            f"• Monitoring: <b>{'FAOL' if st['monitoring'] else 'TOXTATILGAN'}</b>"
        )
        await safe_edit(call, text, reply_markup=back_home_kb())
        await call.answer()

    @router.callback_query(F.data == "recent")
    async def cb_recent(call: CallbackQuery) -> None:
        if not is_admin(call.from_user.id):
            return
        posts = await db.get_recent_posts(10)
        if not posts:
            txt = "📋 Hali ko'chirilgan postlar yo'q."
        else:
            lines = ["<b>📋 OXIRGI 10 TA POST</b>\n"]
            for p in posts:
                icon = "✅" if p["status"] == "success" else "❌"
                prev = (p["caption_preview"] or p["post_type"]).replace("<", "&lt;")
                lines.append(f"{icon} [{p['post_type']}] {prev} ({p['created_at']})")
            txt = "\n".join(lines)
        await safe_edit(call, txt, reply_markup=back_home_kb())
        await call.answer()

    @router.callback_query(F.data == "sources")
    async def cb_sources(call: CallbackQuery) -> None:
        if not is_admin(call.from_user.id):
            return
        sources = await db.get_source_channels()
        kb = InlineKeyboardBuilder()
        kb.button(text="➕ Manba kanal qo'shish", callback_data="add_source")
        for s in sources:
            vis = "🔒" if s["is_private"] else "🌐"
            kb.button(
                text=f"{vis} {s['title'][:25]}",
                callback_data=f"src_detail:{s['chat_id']}",
            )
        kb.button(text="🏠 BOSH SAHIFA", callback_data="home")
        kb.adjust(1)
        await safe_edit(
            call,
            f"<b>📥 MANBA KANALLAR ({len(sources)})</b>\nKanalni tanlab biriktirish yoki o'chirish mumkin:",
            reply_markup=kb.as_markup(),
        )
        await call.answer()

    @router.callback_query(F.data == "add_source")
    async def cb_add_source(call: CallbackQuery, state: FSMContext) -> None:
        if not is_admin(call.from_user.id):
            return
        await state.set_state(AdminStates.waiting_source_link)
        await safe_edit(
            call,
            "Manba kanal havolasini yuboring:\n• <code>https://t.me/channelname</code>\n• <code>https://t.me/+PRIVATE_CODE</code>",
            reply_markup=back_home_kb(),
        )
        await call.answer()

    @router.message(AdminStates.waiting_source_link)
    async def msg_add_source(message: Message, state: FSMContext) -> None:
        if not message.from_user or not is_admin(message.from_user.id):
            return
        raw_link = (message.text or "").strip()
        try:
            chat_id, title, username, is_private = await userbot.resolve_and_join_channel(
                raw_link
            )
            targets = await db.get_target_channels()
            default_target = targets[0]["chat_id"] if targets else None
            await db.add_source_channel(
                chat_id, title, username, raw_link, is_private, default_target
            )
            await state.clear()
            await message.answer(
                f"✅ Manba kanal qo'shildi!\n• Nomi: <b>{title}</b>\n• ID: <code>{chat_id}</code>\n• Turi: {'Yopiq' if is_private else 'Ochiq'}",
                reply_markup=back_home_kb(),
                parse_mode="HTML",
            )
        except Exception as e:
            await message.answer(f"❌ Xatolik: {e}", reply_markup=back_home_kb())

    @router.callback_query(F.data.startswith("src_detail:"))
    async def cb_src_detail(call: CallbackQuery) -> None:
        if not is_admin(call.from_user.id):
            return
        src_id = int(call.data.split(":")[1])
        src = await db.get_source_by_chat_id(src_id)
        if not src:
            await call.answer("Topilmadi", show_alert=True)
            return
        targets = await db.get_target_channels()
        kb = InlineKeyboardBuilder()
        for t in targets:
            mark = "✅ " if t["chat_id"] == src.get("target_chat_id") else ""
            kb.button(
                text=f"{mark}➡️ {t['title'][:22]}",
                callback_data=f"bind:{src_id}:{t['chat_id']}",
            )
        kb.button(text="❌ Kanalni o'chirish", callback_data=f"del_src:{src_id}")
        kb.button(text="⬅️ Orqaga", callback_data="sources")
        kb.adjust(1)
        await safe_edit(
            call,
            f"<b>{src['title']}</b>\nID: <code>{src_id}</code>\nTuri: {'Yopiq' if src['is_private'] else 'Ochiq'}\n\nQabul qiluvchi kanalga biriktiring:",
            reply_markup=kb.as_markup(),
        )
        await call.answer()

    @router.callback_query(F.data.startswith("bind:"))
    async def cb_bind(call: CallbackQuery) -> None:
        if not is_admin(call.from_user.id):
            return
        _, src_id, tgt_id = call.data.split(":")
        await db.bind_source_to_target(int(src_id), int(tgt_id))
        await call.answer("Biriktirildi!", show_alert=True)
        await cb_sources(call)

    @router.callback_query(F.data.startswith("del_src:"))
    async def cb_del_src(call: CallbackQuery) -> None:
        if not is_admin(call.from_user.id):
            return
        src_id = int(call.data.split(":")[1])
        await db.delete_source_channel(src_id)
        await call.answer("O'chirildi", show_alert=True)
        await cb_sources(call)

    @router.callback_query(F.data == "targets")
    async def cb_targets(call: CallbackQuery) -> None:
        if not is_admin(call.from_user.id):
            return
        targets = await db.get_target_channels()
        kb = InlineKeyboardBuilder()
        kb.button(text="➕ Qabul qiluvchi kanal qo'shish", callback_data="add_target")
        for t in targets:
            kb.button(text=f"❌ {t['title'][:25]}", callback_data=f"del_tgt:{t['chat_id']}")
        kb.button(text="🏠 BOSH SAHIFA", callback_data="home")
        kb.adjust(1)
        await safe_edit(
            call,
            f"<b>📤 QABUL QILUVCHI KANALLAR ({len(targets)})</b>",
            reply_markup=kb.as_markup(),
        )
        await call.answer()

    @router.callback_query(F.data == "add_target")
    async def cb_add_target(call: CallbackQuery, state: FSMContext) -> None:
        if not is_admin(call.from_user.id):
            return
        await state.set_state(AdminStates.waiting_target_link)
        await safe_edit(
            call,
            "Qabul qiluvchi kanal havolasini yuboring (userbot unda admin bo'lishi shart):",
            reply_markup=back_home_kb(),
            parse_mode="",
        )
        await call.answer()

    @router.message(AdminStates.waiting_target_link)
    async def msg_add_target(message: Message, state: FSMContext) -> None:
        if not message.from_user or not is_admin(message.from_user.id):
            return
        raw_link = (message.text or "").strip()
        try:
            chat_id, title, username, is_private = await userbot.resolve_and_join_channel(
                raw_link
            )
            await db.add_target_channel(chat_id, title, username, raw_link, is_private)
            await state.clear()
            await message.answer(
                f"✅ Qabul qiluvchi kanal qo'shildi: <b>{title}</b> (<code>{chat_id}</code>)",
                reply_markup=back_home_kb(),
                parse_mode="HTML",
            )
        except Exception as e:
            await message.answer(f"❌ Xatolik: {e}", reply_markup=back_home_kb())

    @router.callback_query(F.data.startswith("del_tgt:"))
    async def cb_del_tgt(call: CallbackQuery) -> None:
        if not is_admin(call.from_user.id):
            return
        tgt_id = int(call.data.split(":")[1])
        await db.delete_target_channel(tgt_id)
        await call.answer("O'chirildi", show_alert=True)
        await cb_targets(call)

    @router.callback_query(F.data == "links")
    async def cb_links(call: CallbackQuery) -> None:
        if not is_admin(call.from_user.id):
            return
        rules = await db.get_link_rules()
        kb = InlineKeyboardBuilder()
        kb.button(text="➕ Yangi link qoidasi", callback_data="add_rule")
        for r in rules:
            kb.button(
                text=f"❌ {r['old_url']} -> {r['new_url']}",
                callback_data=f"del_rule:{r['id']}",
            )
        kb.button(text="🏠 BOSH SAHIFA", callback_data="home")
        kb.adjust(1)
        await safe_edit(
            call,
            f"<b>🔗 LINK QOIDALARI ({len(rules)})</b>",
            reply_markup=kb.as_markup(),
        )
        await call.answer()

    @router.callback_query(F.data == "add_rule")
    async def cb_add_rule(call: CallbackQuery, state: FSMContext) -> None:
        if not is_admin(call.from_user.id):
            return
        await state.set_state(AdminStates.waiting_link_rule)
        await safe_edit(
            call,
            "Eski va yangi linkni bo'shliq yoki <code>|</code> bilan yuboring:\n<code>https://old-site.com | https://my-site.com</code>",
            reply_markup=back_home_kb(),
        )
        await call.answer()

    @router.message(AdminStates.waiting_link_rule)
    async def msg_add_rule(message: Message, state: FSMContext) -> None:
        if not message.from_user or not is_admin(message.from_user.id):
            return
        raw = (message.text or "").strip()
        if "|" in raw:
            old_u, new_u = [x.strip() for x in raw.split("|", 1)]
        else:
            parts = raw.split()
            if len(parts) != 2:
                await message.answer(
                    "❌ Format noto'g'ri. Masalan: https://old.com | https://new.com"
                )
                return
            old_u, new_u = parts
        await db.add_link_rule(old_u, new_u)
        await state.clear()
        await message.answer(
            f"✅ Qoida saqlandi: <code>{old_u}</code> ➡️ <code>{new_u}</code>",
            reply_markup=back_home_kb(),
            parse_mode="HTML",
        )

    @router.callback_query(F.data.startswith("del_rule:"))
    async def cb_del_rule(call: CallbackQuery) -> None:
        if not is_admin(call.from_user.id):
            return
        rule_id = int(call.data.split(":")[1])
        await db.delete_link_rule(rule_id)
        await call.answer("O'chirildi", show_alert=True)
        await cb_links(call)

    @router.callback_query(F.data == "settings")
    async def cb_settings(call: CallbackQuery) -> None:
        if not is_admin(call.from_user.id):
            return
        replace_all = (await db.get_setting("replace_all_links", "0")) == "1"
        add_if_none = (await db.get_setting("add_link_if_none", "0")) == "1"
        default_link = await db.get_setting("default_new_link", "")

        kb = InlineKeyboardMarkup(
            inline_keyboard=[
                [
                    InlineKeyboardButton(
                        text=f"Barcha linklarni almashtirish: {'ON' if replace_all else 'OFF'}",
                        callback_data="toggle_replace_all",
                    )
                ],
                [
                    InlineKeyboardButton(
                        text=f"Link bo'lmasa qo'shish: {'ON' if add_if_none else 'OFF'}",
                        callback_data="toggle_add_if_none",
                    )
                ],
                [
                    InlineKeyboardButton(
                        text="✏️ Standart yangi link", callback_data="set_default_link"
                    )
                ],
                [InlineKeyboardButton(text="🏠 BOSH SAHIFA", callback_data="home")],
            ]
        )
        await safe_edit(
            call,
            f"<b>⚙️ BOT SOZLAMALARI</b>\n\nStandart link: <code>{default_link or 'Belgilanmagan'}</code>",
            reply_markup=kb,
        )
        await call.answer()

    @router.callback_query(F.data == "toggle_replace_all")
    async def cb_toggle_replace_all(call: CallbackQuery) -> None:
        if not is_admin(call.from_user.id):
            return
        cur = await db.get_setting("replace_all_links", "0")
        await db.set_setting("replace_all_links", "0" if cur == "1" else "1")
        await cb_settings(call)

    @router.callback_query(F.data == "toggle_add_if_none")
    async def cb_toggle_add_if_none(call: CallbackQuery) -> None:
        if not is_admin(call.from_user.id):
            return
        cur = await db.get_setting("add_link_if_none", "0")
        await db.set_setting("add_link_if_none", "0" if cur == "1" else "1")
        await cb_settings(call)

    @router.callback_query(F.data == "set_default_link")
    async def cb_set_default_link(call: CallbackQuery, state: FSMContext) -> None:
        if not is_admin(call.from_user.id):
            return
        await state.set_state(AdminStates.waiting_default_link)
        await safe_edit(
            call,
            "Standart yangi linkni yuboring (masalan: https://my-site.com):",
            reply_markup=back_home_kb(),
            parse_mode="",
        )
        await call.answer()

    @router.message(AdminStates.waiting_default_link)
    async def msg_set_default_link(message: Message, state: FSMContext) -> None:
        if not message.from_user or not is_admin(message.from_user.id):
            return
        await db.set_setting("default_new_link", (message.text or "").strip())
        await state.clear()
        await message.answer("✅ Standart link saqlandi.", reply_markup=back_home_kb())

    return router


# ==============================================================================
# 7. ASOSIY ISHGA TUSHIRISH (Aiogram 3 + Telethon)
# ==============================================================================
async def login_userbot(cfg: Config) -> None:
    client = TelegramClient(cfg.session_name, cfg.api_id, cfg.api_hash)
    await client.start()
    me = await client.get_me()
    print(f"Avtorizatsiya muvaffaqiyatli: {me.first_name} (@{me.username})")
    await client.disconnect()


async def main() -> None:
    cfg = load_config()
    if "--login" in sys.argv:
        await login_userbot(cfg)
        return

    db = Database(cfg.db_path)
    await db.connect()

    userbot = UserbotManager(cfg.session_name, cfg.api_id, cfg.api_hash)
    await userbot.start()

    handler = PostHandler(userbot, db, cfg)
    handler.register_handlers()

    bot = Bot(token=cfg.bot_token)
    dp = Dispatcher(storage=MemoryStorage())
    dp.include_router(create_admin_router(db, userbot, cfg.admin_id))

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    logger.info("AUTO POST MANAGER (PRO) ishga tushdi.")
    polling_task = asyncio.create_task(dp.start_polling(bot))
    telethon_task = asyncio.create_task(userbot.client.run_until_disconnected())
    signal_task = asyncio.create_task(stop_event.wait())

    try:
        done, pending = await asyncio.wait(
            {polling_task, telethon_task, signal_task},
            return_when=asyncio.FIRST_COMPLETED,
        )
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
    finally:
        await dp.stop_polling()
        await bot.session.close()
        if userbot.client.is_connected():
            await userbot.client.disconnect()
        await db.close()
        logger.info("AUTO POST MANAGER xavfsiz to'xtatildi.")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass