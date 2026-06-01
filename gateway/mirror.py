"""
Session mirroring for cross-platform message delivery.

When a message is sent to a platform (via send_message or cron delivery),
this module appends a "delivery-mirror" record to the target session's
transcript so the receiving-side agent has context about what was sent.

Standalone -- works from CLI, cron, and gateway contexts without needing
the full SessionStore machinery.
"""

import json
import logging
import os
import tempfile
import uuid
from datetime import datetime
from typing import Optional

from hermes_cli.config import get_hermes_home
from utils import atomic_replace

logger = logging.getLogger(__name__)

_SESSIONS_DIR = get_hermes_home() / "sessions"
_SESSIONS_INDEX = _SESSIONS_DIR / "sessions.json"


def mirror_to_session(
    platform: str,
    chat_id: str,
    message_text: str,
    source_label: str = "cli",
    thread_id: Optional[str] = None,
    user_id: Optional[str] = None,
    create_if_missing: bool = False,
    platform_message_id: Optional[str] = None,
    metadata: Optional[dict] = None,
) -> bool:
    """
    Append a delivery-mirror message to the target session's transcript.

    Finds the gateway session that matches the given platform + chat_id,
    then writes a mirror entry to the SQLite DB.  If ``create_if_missing`` is
    true, creates a minimal gateway session entry first; this lets cron output
    delivered to a topic become context even when no user has spoken there yet.

    Returns True if mirrored successfully, False if no matching session or error.
    All errors are caught -- this is never fatal.
    """
    try:
        session_id = _find_session_id(
            platform,
            str(chat_id),
            thread_id=thread_id,
            user_id=user_id,
        )
        if not session_id and create_if_missing:
            session_id = _create_session_for_target(
                platform,
                str(chat_id),
                thread_id=thread_id,
                user_id=user_id,
            )

        if not session_id:
            logger.debug(
                "Mirror: no session found for %s:%s:%s:%s",
                platform,
                chat_id,
                thread_id,
                user_id,
            )
            return False

        mirror_msg = {
            "role": "assistant",
            "content": message_text,
            "timestamp": datetime.now().isoformat(),
            "mirror": True,
            "mirror_source": source_label,
        }
        if platform_message_id is not None:
            mirror_msg["platform_message_id"] = str(platform_message_id)
        if metadata:
            mirror_msg["metadata"] = metadata

        _append_to_sqlite(session_id, mirror_msg)

        logger.debug("Mirror: wrote to session %s (from %s)", session_id, source_label)
        return True

    except Exception as e:
        logger.debug(
            "Mirror failed for %s:%s:%s:%s: %s",
            platform,
            chat_id,
            thread_id,
            user_id,
            e,
        )
        return False


def _find_session_id(
    platform: str,
    chat_id: str,
    thread_id: Optional[str] = None,
    user_id: Optional[str] = None,
) -> Optional[str]:
    """
    Find the active session_id for a platform + chat_id pair.

    Scans sessions.json entries and matches where origin.chat_id == chat_id
    on the right platform.  DM session keys don't embed the chat_id
    (e.g. "agent:main:telegram:dm"), so we check the origin dict.

    When *user_id* is provided, prefer exact sender matches. If multiple
    same-chat candidates exist and none matches the user, return None instead
    of guessing and contaminating another participant's session.
    """
    if not _SESSIONS_INDEX.exists():
        return None

    try:
        with open(_SESSIONS_INDEX, encoding="utf-8") as f:
            data = json.load(f)
    except Exception:
        return None

    platform_lower = platform.lower()
    candidates = []

    for _key, entry in data.items():
        origin = entry.get("origin") or {}
        entry_platform = (origin.get("platform") or entry.get("platform", "")).lower()

        if entry_platform != platform_lower:
            continue

        origin_chat_id = str(origin.get("chat_id", ""))
        if origin_chat_id == str(chat_id):
            origin_thread_id = origin.get("thread_id")
            if thread_id is not None and str(origin_thread_id or "") != str(thread_id):
                continue
            candidates.append(entry)

    if not candidates:
        return None

    if user_id:
        exact_user_matches = [
            entry for entry in candidates
            if str((entry.get("origin") or {}).get("user_id") or "") == str(user_id)
        ]
        if exact_user_matches:
            candidates = exact_user_matches
        elif len(candidates) > 1:
            return None
    elif len(candidates) > 1:
        distinct_user_ids = {
            str((entry.get("origin") or {}).get("user_id") or "").strip()
            for entry in candidates
            if str((entry.get("origin") or {}).get("user_id") or "").strip()
        }
        if len(distinct_user_ids) > 1:
            return None

    best_entry = max(candidates, key=lambda entry: entry.get("updated_at", ""))
    return best_entry.get("session_id")


def _create_session_for_target(
    platform: str,
    chat_id: str,
    thread_id: Optional[str] = None,
    user_id: Optional[str] = None,
) -> Optional[str]:
    """Create a minimal gateway session for a delivery target.

    Cron can be the first actor in a Telegram topic. In that case there is no
    existing ``sessions.json`` entry for ``mirror_to_session`` to attach to yet;
    create the same lightweight index + SQLite session row that the gateway
    would create when the first user message arrives.
    """
    try:
        from gateway.config import Platform
        from gateway.session import SessionSource, build_session_key

        platform_obj = Platform(platform.lower())
        chat_type = "group" if thread_id or str(chat_id).startswith("-") else "dm"
        source = SessionSource(
            platform=platform_obj,
            chat_id=str(chat_id),
            chat_type=chat_type,
            user_id=str(user_id) if user_id is not None else None,
            thread_id=str(thread_id) if thread_id is not None else None,
        )
        session_key = build_session_key(source)

        _SESSIONS_DIR.mkdir(parents=True, exist_ok=True)
        data = {}
        if _SESSIONS_INDEX.exists():
            try:
                with open(_SESSIONS_INDEX, encoding="utf-8") as f:
                    loaded = json.load(f)
                    if isinstance(loaded, dict):
                        data = loaded
            except Exception:
                data = {}

        existing = data.get(session_key)
        if existing and existing.get("session_id"):
            return existing.get("session_id")

        now = datetime.now()
        session_id = f"{now.strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:8]}"
        data[session_key] = {
            "session_key": session_key,
            "session_id": session_id,
            "created_at": now.isoformat(),
            "updated_at": now.isoformat(),
            "display_name": None,
            "platform": platform_obj.value,
            "chat_type": chat_type,
            "input_tokens": 0,
            "output_tokens": 0,
            "cache_read_tokens": 0,
            "cache_write_tokens": 0,
            "total_tokens": 0,
            "last_prompt_tokens": 0,
            "estimated_cost_usd": 0.0,
            "cost_status": "unknown",
            "expiry_finalized": False,
            "suspended": False,
            "resume_pending": False,
            "resume_reason": None,
            "last_resume_marked_at": None,
            "is_fresh_reset": False,
            "was_auto_reset": False,
            "auto_reset_reason": None,
            "reset_had_activity": False,
            "origin": source.to_dict(),
        }

        fd, tmp_path = tempfile.mkstemp(
            dir=str(_SESSIONS_DIR), suffix=".tmp", prefix=".sessions_"
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=2)
                f.flush()
                os.fsync(f.fileno())
            atomic_replace(tmp_path, _SESSIONS_INDEX)
        except BaseException:
            try:
                os.unlink(tmp_path)
            except OSError as exc:
                logger.debug("Could not remove temp file %s: %s", tmp_path, exc)
            raise

        db = None
        try:
            from hermes_state import SessionDB

            db = SessionDB()
            db.create_session(session_id=session_id, source=platform_obj.value, user_id=user_id)
        finally:
            if db is not None:
                db.close()

        return session_id
    except Exception as e:
        logger.debug(
            "Mirror: failed to create session for %s:%s:%s:%s: %s",
            platform,
            chat_id,
            thread_id,
            user_id,
            e,
        )
        return None


def _append_to_sqlite(session_id: str, message: dict) -> None:
    """Append a message to the SQLite session database."""
    db = None
    try:
        from hermes_state import SessionDB
        db = SessionDB()
        append_kwargs = {
            "session_id": session_id,
            "role": message.get("role", "assistant"),
            "content": message.get("content"),
        }
        platform_message_id = message.get("platform_message_id")
        if platform_message_id is not None:
            append_kwargs["platform_message_id"] = str(platform_message_id)
        db.append_message(**append_kwargs)
    except Exception as e:
        logger.debug("Mirror SQLite write failed: %s", e)
    finally:
        if db is not None:
            db.close()
