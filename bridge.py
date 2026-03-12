#!/usr/bin/env python3
"""
Claude Telegram Bridge — Control Claude Code CLI from Telegram.

Receives messages from Telegram via long polling, runs them through
`claude -p` (Claude Code CLI), and sends the response back.

Features:
    - Sequential message queue (one task at a time, no pile-up)
    - Live streaming with edit-in-place (like a terminal)
    - Auto-split for responses > 4096 chars
    - Voice transcription via OpenAI Whisper
    - Photo and document analysis
    - Conversation memory (--continue mode)

Security:
    - Only responds to whitelisted TELEGRAM_CHAT_ID
    - No API keys in code (all from .env)
    - Subprocess timeout prevents zombie processes

Usage:
    python bridge.py              # run with default 1800s timeout
    python bridge.py -t 900       # 15 minute timeout per command
"""

import argparse
import json
import logging
import os
import queue
import signal
import subprocess
import sys
import tempfile
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

import httpx
from dotenv import load_dotenv

# ─── Configuration ───────────────────────────────────────────────

PROJECT_ROOT = Path(__file__).resolve().parent
load_dotenv(PROJECT_ROOT / ".env")

BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")
TELEGRAM_API = f"https://api.telegram.org/bot{BOT_TOKEN}"

# Claude runs from this directory. Set CLAUDE_CWD in .env to override.
# Using $HOME avoids loading heavy project-scoped CLAUDE.md / plugins.
CLAUDE_CWD = Path(os.getenv("CLAUDE_CWD", str(Path.home())))

MAX_MSG_LEN = 4096
STREAM_DISPLAY_LEN = 3900  # Leave margin for streaming prefix

# ─── Logging ─────────────────────────────────────────────────────

def _log_path() -> Path:
    """Cross-platform log path: ~/Library/Logs on macOS, ~/.local/state elsewhere."""
    if sys.platform == "darwin":
        p = Path.home() / "Library" / "Logs"
    else:
        p = Path(os.getenv("XDG_STATE_HOME", str(Path.home() / ".local" / "state")))
    p.mkdir(parents=True, exist_ok=True)
    return p / "claude-telegram-bridge.log"

LOG_FILE = _log_path()
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
        logging.StreamHandler(sys.stdout),
    ],
)
log = logging.getLogger("claude_telegram_bridge")
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)

# ─── State ───────────────────────────────────────────────────────

_running = True
_start_time = datetime.now(timezone.utc)
_has_session = False
_context_mode = True  # --continue by default (keeps conversation history)
_session_lock = threading.Lock()

_message_queue: queue.Queue = queue.Queue()
_queue_busy = False
_current_task_label = ""


def stop_bot(*_):
    global _running
    _running = False
    log.info("Shutting down...")


signal.signal(signal.SIGINT, stop_bot)
signal.signal(signal.SIGTERM, stop_bot)


# ─── Telegram helpers ───────────────────────────────────────────

def send_message(chat_id: str, text: str, parse_mode: str = "HTML") -> bool:
    """Send a message, auto-splitting if > 4096 chars. Falls back to plain text on parse error."""
    for chunk in _split_message(text):
        try:
            resp = httpx.post(
                f"{TELEGRAM_API}/sendMessage",
                json={"chat_id": chat_id, "text": chunk, "parse_mode": parse_mode, "disable_web_page_preview": True},
                timeout=15,
            )
            if resp.status_code != 200 or not resp.json().get("ok"):
                # Retry without parse_mode (broken HTML tags, etc.)
                resp = httpx.post(
                    f"{TELEGRAM_API}/sendMessage",
                    json={"chat_id": chat_id, "text": chunk, "disable_web_page_preview": True},
                    timeout=15,
                )
                if resp.status_code != 200:
                    log.error(f"Send error: {resp.status_code}")
                    return False
        except Exception as e:
            log.error(f"Send error: {e}")
            return False
    return True


def send_typing(chat_id: str):
    """Send typing indicator."""
    try:
        httpx.post(f"{TELEGRAM_API}/sendChatAction", json={"chat_id": chat_id, "action": "typing"}, timeout=5)
    except Exception:
        pass


def send_initial_message(chat_id: str, text: str) -> int | None:
    """Send a message and return message_id for future edits."""
    try:
        resp = httpx.post(
            f"{TELEGRAM_API}/sendMessage",
            json={"chat_id": chat_id, "text": text, "disable_web_page_preview": True},
            timeout=15,
        )
        data = resp.json()
        return data["result"]["message_id"] if data.get("ok") else None
    except Exception as e:
        log.warning(f"send_initial_message error: {e}")
        return None


def edit_message(chat_id: str, message_id: int, text: str) -> bool:
    """Edit an existing message. Handles rate limits and no-op edits gracefully."""
    try:
        resp = httpx.post(
            f"{TELEGRAM_API}/editMessageText",
            json={"chat_id": chat_id, "message_id": message_id, "text": text, "disable_web_page_preview": True},
            timeout=15,
        )
        data = resp.json()
        if not data.get("ok"):
            error_code = data.get("error_code", 0)
            description = data.get("description", "")
            if error_code == 400 and "not modified" in description:
                return True  # Text unchanged — harmless
            log.warning(f"editMessageText error: {error_code} {description}")
            if error_code == 429:
                retry_after = data.get("parameters", {}).get("retry_after", 1)
                time.sleep(retry_after)
            return False
        return True
    except Exception as e:
        log.warning(f"edit_message error: {e}")
        return False


def _split_message(text: str) -> list[str]:
    """Split text into chunks of <= 4096 chars, breaking at line boundaries."""
    if len(text) <= MAX_MSG_LEN:
        return [text]
    chunks = []
    current = ""
    for line in text.split("\n"):
        if len(line) > MAX_MSG_LEN:
            if current:
                chunks.append(current)
                current = ""
            for i in range(0, len(line), MAX_MSG_LEN):
                chunks.append(line[i : i + MAX_MSG_LEN])
            continue
        if len(current) + len(line) + 1 > MAX_MSG_LEN:
            chunks.append(current)
            current = line
        else:
            current = f"{current}\n{line}" if current else line
    if current:
        chunks.append(current)
    return chunks


def _truncate_for_display(text: str, max_len: int = STREAM_DISPLAY_LEN) -> str:
    """Truncate text for live streaming display, keeping the tail (most recent output) visible."""
    if len(text) <= max_len:
        return text
    truncated = text[-(max_len - 20):]
    newline_pos = truncated.find("\n")
    if 0 < newline_pos < 200:
        truncated = truncated[newline_pos + 1:]
    return f"[...]\n{truncated}"


# ─── Claude subprocess ──────────────────────────────────────────

def _build_cmd(message: str, streaming: bool = False, extra_args: list[str] | None = None) -> list[str]:
    """Build the claude CLI command."""
    fmt = "stream-json" if streaming else "text"
    cmd = ["claude", "-p", message, "--output-format", fmt]
    if streaming:
        cmd.append("--verbose")
    if extra_args:
        cmd.extend(extra_args)
    if _context_mode and _has_session:
        cmd.append("--continue")
    return cmd


def _run_subprocess(cmd: list[str], timeout: int) -> str:
    """Run claude CLI and return output. Thread-safe via session lock."""
    global _has_session
    env = os.environ.copy()
    env.pop("CLAUDECODE", None)

    got_lock = _session_lock.acquire(blocking=True, timeout=5)
    if not got_lock:
        cmd = [c for c in cmd if c != "--continue"]
        log.info("Lock timeout — running without --continue")

    try:
        log.info(f"Running: {' '.join(cmd[:6])}... (timeout={timeout}s)")
        start = time.time()
        try:
            result = subprocess.run(
                cmd, stdin=subprocess.DEVNULL, capture_output=True, text=True,
                timeout=timeout, cwd=str(CLAUDE_CWD), env=env,
            )
            elapsed = time.time() - start
            log.info(f"Finished in {elapsed:.1f}s, returncode={result.returncode}")

            output = result.stdout.strip()
            if result.returncode != 0 and result.stderr.strip():
                error = result.stderr.strip()
                log.warning(f"stderr: {error[:500]}")
                output = f"{output}\n\n[stderr]\n{error}" if output else f"Error: {error}"
            elif got_lock:
                _has_session = True
            return output or "(empty response)"

        except subprocess.TimeoutExpired:
            return f"Timeout after {timeout}s — task was too long."
        except FileNotFoundError:
            return "Error: `claude` CLI not found. Is Claude Code installed and in PATH?"
        except Exception as e:
            return f"Error: {e}"
    finally:
        if got_lock:
            _session_lock.release()


def _run_subprocess_streaming(cmd: list[str], timeout: int, on_update=None) -> str:
    """Run claude CLI with streaming output via temp file polling.

    Uses temp files instead of pipes because some process managers (PM2, etc.)
    block stdout pipes. Polls the file for new JSON lines and calls
    on_update(status_text) periodically for live Telegram message edits.
    """
    global _has_session
    env = os.environ.copy()
    env.pop("CLAUDECODE", None)

    got_lock = _session_lock.acquire(blocking=True, timeout=5)
    if not got_lock:
        cmd = [c for c in cmd if c != "--continue"]

    try:
        log.info(f"Streaming: {' '.join(cmd[:6])}... (timeout={timeout}s)")
        start = time.time()
        accumulated = ""
        final_result = None
        tools_used = []
        last_update_time = 0.0

        outfile = tempfile.NamedTemporaryFile(mode='w', suffix='.jsonl', delete=False, dir='/tmp', prefix='claude_stream_')
        errfile = tempfile.NamedTemporaryFile(mode='w', suffix='.err', delete=False, dir='/tmp', prefix='claude_stream_')

        try:
            proc = subprocess.Popen(
                cmd, stdin=subprocess.DEVNULL, stdout=outfile, stderr=errfile,
                cwd=str(CLAUDE_CWD), env=env,
            )
            outfile.close()
            errfile.close()
            last_file_pos = 0

            while proc.poll() is None:
                if time.time() - start > timeout:
                    proc.kill()
                    log.error(f"Streaming TIMEOUT after {time.time() - start:.1f}s")
                    break

                time.sleep(1.0)
                accumulated, final_result, tools_used, last_file_pos = _poll_stream_file(
                    outfile.name, last_file_pos, accumulated, final_result, tools_used
                )

                now = time.time()
                if on_update and tools_used and (now - last_update_time) >= 1.5:
                    status_lines = [f"done: {t}" for t in tools_used[:-1]]
                    status_lines.append(f"running: {tools_used[-1]}...")
                    on_update("\n".join(status_lines))
                    last_update_time = now

            # Read remaining output after process exits
            accumulated, final_result, tools_used, _ = _poll_stream_file(
                outfile.name, last_file_pos, accumulated, final_result, tools_used
            )
            proc.wait(timeout=10)
            elapsed = time.time() - start
            log.info(f"Streaming finished in {elapsed:.1f}s, returncode={proc.returncode}")

            if proc.returncode != 0:
                stderr = ""
                try:
                    with open(errfile.name, 'r') as f:
                        stderr = f.read().strip()
                except Exception:
                    pass
                if stderr:
                    log.warning(f"stderr: {stderr[:500]}")
                output = final_result or accumulated or ""
                if stderr:
                    output = f"{output}\n\n[stderr]\n{stderr}" if output else f"Error: {stderr}"
                return output or "(empty response)"

            if got_lock:
                _has_session = True
            return (final_result or accumulated) or "(empty response)"

        except FileNotFoundError:
            return "Error: `claude` CLI not found. Is Claude Code installed and in PATH?"
        except Exception as e:
            log.error(f"Streaming error: {e}")
            return accumulated or f"Error: {e}"
        finally:
            for f in (outfile, errfile):
                try:
                    os.unlink(f.name)
                except Exception:
                    pass
    finally:
        if got_lock:
            _session_lock.release()


def _poll_stream_file(path, pos, accumulated, final_result, tools_used):
    """Read new lines from the streaming temp file and parse events."""
    try:
        with open(path, 'r') as f:
            f.seek(pos)
            new_data = f.read()
            if not new_data:
                return accumulated, final_result, tools_used, pos
            pos = f.tell()
    except Exception:
        return accumulated, final_result, tools_used, pos

    for line in new_data.strip().split('\n'):
        line = line.strip()
        if not line:
            continue
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue

        text_delta = _extract_text_delta(event)
        if text_delta:
            accumulated += text_delta

        tool_name = _extract_tool_status(event)
        if tool_name and tool_name not in tools_used[-1:]:
            tools_used.append(tool_name)

        fr = _extract_final_result(event)
        if fr is not None:
            final_result = fr

    return accumulated, final_result, tools_used, pos


def _extract_text_delta(event: dict) -> str | None:
    """Extract text from a CLI stream-json event."""
    etype = event.get("type", "")
    if etype == "assistant" and isinstance(event.get("message"), dict):
        parts = []
        for block in event["message"].get("content", []):
            btype = block.get("type", "")
            if btype == "text" and block.get("text"):
                parts.append(block["text"])
            elif btype == "tool_use":
                parts.append(f"\n[using {block.get('name', 'unknown')}...]\n")
        return "".join(parts) if parts else None
    if etype == "content_block_delta":
        delta = event.get("delta", {})
        if delta.get("type") == "text_delta":
            return delta.get("text", "")
    return None


def _extract_final_result(event: dict) -> str | None:
    """Extract final result text from a stream-json 'result' event."""
    if event.get("type") == "result" and isinstance(event.get("result"), str):
        return event["result"]
    return None


def _extract_tool_status(event: dict) -> str | None:
    """Extract tool_use name from a stream-json event."""
    if event.get("type") == "assistant" and isinstance(event.get("message"), dict):
        for block in event["message"].get("content", []):
            if block.get("type") == "tool_use":
                return block.get("name", "unknown")
    return None


# ─── Queue-based task runner ─────────────────────────────────────

def _queue_worker(timeout: int):
    """Worker thread: processes messages from the queue one at a time."""
    global _queue_busy, _current_task_label

    while _running:
        try:
            task = _message_queue.get(timeout=1)
        except queue.Empty:
            continue

        _queue_busy = True
        chat_id = task["chat_id"]
        label = task.get("label", "task")
        _current_task_label = label

        try:
            task_type = task.get("type", "text")
            if task_type == "streaming":
                _process_streaming_task(task, timeout)
            elif task_type == "voice":
                _process_voice_task(task, timeout)
            else:
                _process_text_task(task, timeout)
        except Exception as e:
            log.error(f"Queue worker error: {e}")
            send_message(chat_id, f"Error: {e}")
        finally:
            _queue_busy = False
            _current_task_label = ""
            _message_queue.task_done()
            log.info(f"Task done: {label}. Queue size: {_message_queue.qsize()}")


def _process_streaming_task(task: dict, timeout: int):
    """Process a streaming task (text, photo, document)."""
    import re

    chat_id = task["chat_id"]
    message = task["message"]
    file_paths = task.get("file_paths")
    result_prefix = task.get("result_prefix", "")

    msg_id = send_initial_message(chat_id, "...")
    last_edit_text = "..."

    typing_active = True
    def _typing_loop():
        while typing_active and _running:
            send_typing(chat_id)
            time.sleep(4)
    threading.Thread(target=_typing_loop, daemon=True).start()

    try:
        if file_paths:
            dirs = list({str(Path(f).parent) for f in file_paths})
            extra_args = []
            for d in dirs:
                extra_args.extend(["--add-dir", d])
            file_list = "\n".join(f"- {f}" for f in file_paths)
            full_prompt = f"{message}\n\n[Files attached — use Read tool to view them]\n{file_list}"
            cmd = _build_cmd(full_prompt, streaming=True, extra_args=extra_args)
        else:
            cmd = _build_cmd(message, streaming=True)

        def on_update(text):
            nonlocal last_edit_text
            clean = re.sub(r"\n?\[using \w+\.\.\.\]\n?", "", text).strip()
            display = (result_prefix + clean) if result_prefix else clean
            if not display or not msg_id:
                return
            truncated = _truncate_for_display(display)
            if truncated != last_edit_text:
                if edit_message(chat_id, msg_id, truncated):
                    last_edit_text = truncated

        result = _run_subprocess_streaming(cmd, timeout, on_update=on_update)

        clean_result = re.sub(r"\n?\[using \w+\.\.\.\]\n?", "", result).strip()
        final_text = (result_prefix + clean_result) if result_prefix else clean_result
        if not final_text:
            final_text = "(task completed — no text output)"

        log.info(f"Response: {final_text[:200]}{'...' if len(final_text) > 200 else ''}")

        if len(final_text) <= MAX_MSG_LEN:
            if msg_id and final_text != last_edit_text:
                edit_message(chat_id, msg_id, final_text)
        else:
            chunks = _split_message(final_text)
            if msg_id:
                edit_message(chat_id, msg_id, chunks[0])
                for chunk in chunks[1:]:
                    send_message(chat_id, chunk)
            else:
                for chunk in chunks:
                    send_message(chat_id, chunk)
    finally:
        typing_active = False


def _process_voice_task(task: dict, timeout: int):
    """Process a voice message: transcribe then send to Claude."""
    chat_id = task["chat_id"]
    transcription = task["transcription"]
    cmd = _build_cmd(transcription)
    result = _run_subprocess(cmd, timeout)
    send_message(chat_id, f"[Voice] {transcription}\n\n{result}")


def _process_text_task(task: dict, timeout: int):
    """Process a plain text task (non-streaming fallback)."""
    chat_id = task["chat_id"]
    cmd = _build_cmd(task["message"])
    result = _run_subprocess(cmd, timeout)
    send_message(chat_id, result)


def enqueue_task(task: dict):
    """Add a task to the queue. Notifies user if queue is busy."""
    chat_id = task["chat_id"]
    label = task.get("label", "task")
    if _queue_busy:
        pos = _message_queue.qsize() + 1
        send_message(chat_id, f"In queue (position {pos}) — currently processing: {_current_task_label or 'a task'}")
    _message_queue.put(task)
    log.info(f"Queued: {label} (queue size: {_message_queue.qsize()})")


# ─── Telegram file handling ─────────────────────────────────────

def _download_telegram_file(file_id: str, suffix: str = "") -> str | None:
    """Download a file from Telegram. Returns local temp path or None."""
    try:
        resp = httpx.get(f"{TELEGRAM_API}/getFile", params={"file_id": file_id}, timeout=15)
        data = resp.json()
        if not data.get("ok"):
            log.error(f"getFile error: {data}")
            return None

        file_path = data["result"]["file_path"]
        dl_resp = httpx.get(f"https://api.telegram.org/file/bot{BOT_TOKEN}/{file_path}", timeout=30)
        if dl_resp.status_code != 200:
            log.error(f"Download error: {dl_resp.status_code}")
            return None

        ext = suffix or Path(file_path).suffix or ".bin"
        tmp = tempfile.NamedTemporaryFile(delete=False, suffix=ext, prefix="tg_", dir="/tmp")
        tmp.write(dl_resp.content)
        tmp.close()
        log.info(f"Downloaded: {tmp.name} ({len(dl_resp.content)} bytes)")
        return tmp.name
    except Exception as e:
        log.error(f"Download error: {e}")
        return None


def _transcribe_voice(file_path: str) -> str | None:
    """Transcribe audio via OpenAI Whisper API. Requires OPENAI_API_KEY in .env."""
    api_key = os.getenv("OPENAI_API_KEY", "")
    if not api_key:
        return None
    try:
        import openai
        client = openai.OpenAI(api_key=api_key)
        with open(file_path, "rb") as f:
            transcript = client.audio.transcriptions.create(model="whisper-1", file=f)
        text = transcript.text.strip()
        log.info(f"Transcription: {text[:100]}{'...' if len(text) > 100 else ''}")
        return text
    except Exception as e:
        log.error(f"Transcription error: {e}")
        return None


# ─── Status ─────────────────────────────────────────────────────

def _handle_status() -> str:
    """Return bot status info."""
    uptime = datetime.now(timezone.utc) - _start_time
    hours, remainder = divmod(int(uptime.total_seconds()), 3600)
    minutes, seconds = divmod(remainder, 60)
    ctx = "ON" if _context_mode else "OFF"
    session = "active (--continue)" if _has_session and _context_mode else "standalone"
    busy = f"processing: {_current_task_label}" if _queue_busy else "idle"
    return (
        f"<b>Claude Telegram Bridge</b>\n\n"
        f"Uptime: {hours}h {minutes}m {seconds}s\n"
        f"Context: {ctx} | Session: {session}\n"
        f"Status: {busy}\n"
        f"Queue: {_message_queue.qsize()} pending\n"
        f"CWD: <code>{CLAUDE_CWD}</code>\n"
        f"PID: {os.getpid()}"
    )


# ─── Message routing ────────────────────────────────────────────

def _process_update(update: dict, timeout: int):
    """Route a single Telegram update to the appropriate handler."""
    msg = update.get("message")
    if not msg:
        return

    chat_id = str(msg.get("chat", {}).get("id", ""))
    if chat_id != CHAT_ID:
        return

    text = msg.get("text", "").strip()
    caption = msg.get("caption", "").strip()

    # --- Photos ---
    if msg.get("photo"):
        photo = msg["photo"]
        local_path = _download_telegram_file(photo[-1]["file_id"], ".jpg")
        if not local_path:
            send_message(chat_id, "Failed to download image.")
            return
        enqueue_task({
            "type": "streaming", "chat_id": chat_id,
            "message": caption or "What do you see in this image? Describe it.",
            "file_paths": [local_path], "label": "image analysis",
        })
        return

    # --- Voice / Audio ---
    voice = msg.get("voice") or msg.get("audio")
    if voice:
        local_path = _download_telegram_file(voice["file_id"], ".ogg")
        if not local_path:
            send_message(chat_id, "Failed to download voice message.")
            return
        send_message(chat_id, "Transcribing...")
        transcription = _transcribe_voice(local_path)
        if not transcription:
            send_message(chat_id, "Transcription failed. Is OPENAI_API_KEY set in .env?")
            return
        enqueue_task({"type": "voice", "chat_id": chat_id, "transcription": transcription, "label": "voice message"})
        return

    # --- Documents ---
    document = msg.get("document")
    if document:
        file_name = document.get("file_name", "unknown")
        ext = Path(file_name).suffix if file_name else ".bin"
        local_path = _download_telegram_file(document["file_id"], ext)
        if not local_path:
            send_message(chat_id, "Failed to download document.")
            return
        enqueue_task({
            "type": "streaming", "chat_id": chat_id,
            "message": caption or f"Analyze this file: {file_name}",
            "file_paths": [local_path], "label": f"document: {file_name}",
        })
        return

    # --- Text commands ---
    if not text:
        return

    if text == "/start":
        send_message(chat_id, (
            "<b>Claude Telegram Bridge</b>\n\n"
            "Send any message to interact with Claude Code.\n\n"
            "/status — bot info and uptime\n"
            "/queue — see current task queue\n"
            "/context — toggle conversation memory\n"
            "/reset — start fresh conversation\n"
            "/stop — shut down the bot"
        ))
        return

    if text == "/status":
        send_message(chat_id, _handle_status())
        return

    if text in ("/queue", "/tasks"):
        if not _queue_busy and _message_queue.qsize() == 0:
            send_message(chat_id, "No tasks running or queued.")
        else:
            lines = []
            if _queue_busy:
                lines.append(f"Processing: {_current_task_label}")
            if _message_queue.qsize() > 0:
                lines.append(f"Queued: {_message_queue.qsize()} message(s)")
            send_message(chat_id, "\n".join(lines))
        return

    if text in ("/new", "/reset", "/fresh"):
        global _has_session
        _has_session = False
        send_message(chat_id, "Session reset — next message starts a fresh conversation.")
        return

    if text == "/context":
        global _context_mode
        _context_mode = not _context_mode
        if not _context_mode:
            _has_session = False
        state = "ON (keeps history)" if _context_mode else "OFF (standalone)"
        send_message(chat_id, f"Context mode: <b>{state}</b>")
        return

    if text == "/stop":
        send_message(chat_id, "Bot stopping.")
        stop_bot()
        return

    # All other text → Claude via streaming
    enqueue_task({"type": "streaming", "chat_id": chat_id, "message": text, "label": text[:60]})


# ─── Main loop ──────────────────────────────────────────────────

def _poll_updates(offset: int) -> tuple[list[dict], int]:
    """Long-poll Telegram for new updates."""
    try:
        resp = httpx.get(
            f"{TELEGRAM_API}/getUpdates",
            params={"offset": offset, "timeout": 30},
            timeout=40,
        )
        if resp.status_code != 200:
            log.error(f"Poll error: {resp.status_code}")
            time.sleep(3)
            return [], offset

        data = resp.json()
        if not data.get("ok"):
            if data.get("error_code") == 409:
                log.warning("409 conflict (another bot instance?) — retrying in 5s")
                time.sleep(5)
            return [], offset

        updates = data.get("result", [])
        if updates:
            offset = updates[-1]["update_id"] + 1
        return updates, offset

    except httpx.TimeoutException:
        return [], offset
    except Exception as e:
        log.error(f"Poll error: {e}")
        time.sleep(2)
        return [], offset


def main():
    global _running

    parser = argparse.ArgumentParser(description="Claude Telegram Bridge — control Claude Code from Telegram")
    parser.add_argument("-t", "--timeout", type=int, default=1800, help="Max seconds per Claude command (default: 1800)")
    args = parser.parse_args()

    if not BOT_TOKEN:
        print("Error: TELEGRAM_BOT_TOKEN not set. Copy .env.example to .env and fill in your values.")
        sys.exit(1)
    if not CHAT_ID:
        print("Error: TELEGRAM_CHAT_ID not set. Copy .env.example to .env and fill in your values.")
        sys.exit(1)

    log.info(f"Starting — timeout={args.timeout}s, cwd={CLAUDE_CWD}, pid={os.getpid()}")
    print(f"Claude Telegram Bridge started (timeout={args.timeout}s)")
    print(f"Log file: {LOG_FILE}")
    print("Waiting for messages...")

    worker = threading.Thread(target=_queue_worker, args=(args.timeout,), daemon=True)
    worker.start()

    offset = 0
    while _running:
        updates, offset = _poll_updates(offset)
        for update in updates:
            if not _running:
                break
            _process_update(update, args.timeout)

    if _queue_busy:
        print("Waiting for current task to finish...")
        _message_queue.join()

    print("Bot stopped.")


if __name__ == "__main__":
    main()
