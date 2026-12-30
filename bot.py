#!/usr/bin/env python3
"""
Telegram relay bot for the RPShotBot tweak.

Flow:
  1. You press "📸 Скриншот" (or send /shot) to this bot from your main phone.
  2. The bot queues a request in memory.
  3. The tweak on the game phone polls GET /agent/poll, gets the request,
     captures the game screen and uploads it to POST /agent/shot.
  4. The bot sends the photo back to the chat.

Required environment variables:
  BOT_TOKEN      token from @BotFather
  ADMIN_IDS      comma separated numeric Telegram user IDs allowed to use it
  RELAY_SECRET   shared secret, must match RP_RELAY_SECRET in the tweak
Optional:
  PORT           port to listen on (default 8080, Render/Koyeb set it)

Endpoint guard for the phone:
  GET  /agent/poll?secret=...&wait=20
  POST /agent/shot?secret=...&token=...&caption=...   body: raw image/jpeg
  POST /agent/fail?secret=...&token=...
"""

import asyncio
import logging
import os
import re
import time
import uuid

from aiohttp import ClientSession, ClientTimeout, FormData, web

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("rp-shotbot")

BOT_TOKEN = os.environ.get("BOT_TOKEN", "").strip()
RELAY_SECRET = os.environ.get("RELAY_SECRET", "").strip()
ADMIN_IDS = {
    int(x)
    for x in re.split(r"[,\s;]+", os.environ.get("ADMIN_IDS", ""))
    if x.strip().isdigit()
}
PORT = int(os.environ.get("PORT", "8080"))

API = f"https://api.telegram.org/bot{BOT_TOKEN}"

if not BOT_TOKEN:
    raise SystemExit("BOT_TOKEN is not set")
if not RELAY_SECRET:
    raise SystemExit("RELAY_SECRET is not set")
if not ADMIN_IDS:
    raise SystemExit("ADMIN_IDS is not set")

# Pending screenshot requests for the device (FIFO).
pending = asyncio.Queue()
# Tokens that were handed out to the device, token -> (chat_id, reply_to, created_at)
inflight = {}
# Latest update_id + 1 for Telegram long polling.
update_offset = 0

get_updates_lock = asyncio.Lock()
http = None  # type: ClientSession | None


async def tg_call(method: str, **params):
    """Call a Telegram Bot API method with JSON params."""
    try:
        async with http.post(f"{API}/{method}", json=params) as resp:
            data = await resp.json(content_type=None)
            if not data.get("ok"):
                log.warning("Telegram %s failed: %s", method, data)
            return data
    except Exception as exc:  # noqa: BLE001
        log.warning("Telegram %s error: %s", method, exc)
        return {"ok": False, "error": str(exc)}


def default_caption() -> str:
    now = time.localtime()
    offset = time.strftime("%z", now) or "+0000"
    sign = offset[0] if offset[:1] in "+-" else "+"
    digits = offset.lstrip("+-")
    hours = digits[:2] or "00"
    minutes = digits[2:4] or "00"
    return time.strftime("📸 %d.%m.%Y %H:%M:%S", now) + f" (UTC{sign}{hours}:{minutes})"


async def send_telegram_photo(chat_id: int, reply_to: int, jpeg: bytes, caption: str = "") -> bool:
    form = FormData()
    form.add_field("chat_id", str(chat_id))
    if reply_to:
        form.add_field("reply_to_message_id", str(reply_to))
    if caption:
        form.add_field("caption", caption[:1000])
    form.add_field("photo", jpeg, filename="shot.jpg", content_type="image/jpeg")
    try:
        async with http.post(f"{API}/sendPhoto", data=form) as resp:
            data = await resp.json(content_type=None)
            if not data.get("ok"):
                log.warning("sendPhoto failed: %s", data)
                return False
            return True
    except Exception as exc:  # noqa: BLE001
        log.warning("sendPhoto error: %s", exc)
        return False


async def send_message(chat_id: int, text: str, reply_to: int = 0, reply_markup=None):
    params = {"chat_id": chat_id, "text": text}
    if reply_to:
        params["reply_to_message_id"] = reply_to
    if reply_markup is not None:
        params["reply_markup"] = reply_markup
    await tg_call("sendMessage", **params)


async def enqueue_shot(chat_id: int, reply_to: int):
    token = uuid.uuid4().hex
    inflight[token] = (chat_id, reply_to, time.time())
    await pending.put({"chat_id": chat_id, "reply_to": reply_to, "token": token})
    log.info("queued screenshot for chat=%s reply_to=%s token=%s", chat_id, reply_to, token[:8])


def prune_inflight():
    cutoff = time.time() - 600
    for token in [t for t, v in inflight.items() if v[2] < cutoff]:
        inflight.pop(token, None)


async def handle_telegram_update(update: dict):
    callback = update.get("callback_query")
    if isinstance(callback, dict):
        callback_id = callback.get("id")
        user_id = (callback.get("from") or {}).get("id", 0)
        allowed = user_id in ADMIN_IDS
        await tg_call(
            "answerCallbackQuery",
            callback_query_id=callback_id,
            text="Снимаю…" if allowed else "Нет доступа",
        )
        if not allowed:
            return
        message = callback.get("message") or {}
        if callback.get("data") == "shot":
            chat_id = (message.get("chat") or {}).get("id", 0)
            if chat_id:
                await enqueue_shot(chat_id, message.get("message_id", 0) or 0)
        return

    message = update.get("message")
    if not isinstance(message, dict):
        return
    user_id = (message.get("from") or {}).get("id", 0)
    if user_id not in ADMIN_IDS:
        return

    chat_id = (message.get("chat") or {}).get("id", 0)
    if not chat_id:
        return
    message_id = message.get("message_id", 0) or 0
    text = (message.get("text") or "").strip()
    keyboard = {
        "inline_keyboard": [[{"text": "📸 Скриншот", "callback_data": "shot"}]]
    }

    if text.startswith("/start") or text.startswith("/help"):
        await send_message(
            chat_id,
            "Готов. Нажми кнопку ниже или отправь /shot.\n"
            "Скриншот делает телефон, на котором запущена игра с твиком.",
            reply_to=message_id,
            reply_markup=keyboard,
        )
    elif text.startswith("/shot") or text.startswith("/screenshot"):
        await send_message(chat_id, "📸 Снимаю…", reply_to=message_id)
        await enqueue_shot(chat_id, message_id)


async def poll_telegram():
    global update_offset
    backoff = 2.0
    try:
        me = await tg_call("getMe")
        if me.get("ok"):
            log.info("bot online: @%s", (me.get("result") or {}).get("username"))
    except Exception as exc:  # noqa: BLE001
        log.warning("getMe error: %s", exc)

    while True:
        try:
            async with get_updates_lock:
                async with http.get(
                    f"{API}/getUpdates",
                    params={
                        "timeout": 25,
                        "offset": update_offset,
                        "allowed_updates": '["message","callback_query"]',
                    },
                    timeout=ClientTimeout(total=40),
                ) as resp:
                    data = await resp.json(content_type=None)

            if not data.get("ok"):
                log.warning("getUpdates failed: %s", data)
                if data.get("error_code") == 409:
                    await asyncio.sleep(5)
                else:
                    await asyncio.sleep(backoff)
                    backoff = min(backoff * 2, 15)
                continue

            backoff = 2.0
            for update in data.get("result") or []:
                update_id = update.get("update_id", 0)
                if update_id >= update_offset:
                    update_offset = update_id + 1
                try:
                    await handle_telegram_update(update)
                except Exception:  # noqa: BLE001
                    log.exception("handle update failed")
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            log.warning("polling error: %s", exc)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 15)


# ----------------------------- HTTP endpoints -----------------------------


def check_secret(request: web.Request) -> bool:
    return request.query.get("secret", "") == RELAY_SECRET


async def health(_request: web.Request) -> web.Response:
    prune_inflight()
    return web.json_response(
        {
            "ok": True,
            "service": "rp-shotbot-relay",
            "pending": pending.qsize(),
            "inflight": len(inflight),
        }
    )


async def agent_poll(request: web.Request) -> web.Response:
    if not check_secret(request):
        return web.json_response({"error": "forbidden"}, status=403)
    try:
        wait = max(0, min(int(request.query.get("wait", "20")), 25))
    except ValueError:
        wait = 20

    try:
        item = await asyncio.wait_for(pending.get(), timeout=wait)
    except asyncio.TimeoutError:
        return web.json_response({})

    log.info("handed shot request token=%s to device", item["token"][:8])
    return web.json_response(item)


async def agent_shot(request: web.Request) -> web.Response:
    if not check_secret(request):
        return web.json_response({"error": "forbidden"}, status=403)
    token = request.query.get("token", "")
    info = inflight.pop(token, None)
    if info is None:
        return web.json_response({"error": "unknown token"}, status=404)

    try:
        jpeg = await request.read()
    except Exception:  # noqa: BLE001
        jpeg = b""
    if not jpeg:
        return web.json_response({"error": "empty body"}, status=400)

    chat_id, reply_to, _ = info
    caption = (request.query.get("caption") or "").strip() or default_caption()
    ok = await send_telegram_photo(chat_id, reply_to, jpeg, caption=caption)
    return web.json_response({"ok": ok}, status=200 if ok else 502)


async def agent_fail(request: web.Request) -> web.Response:
    if not check_secret(request):
        return web.json_response({"error": "forbidden"}, status=403)
    token = request.query.get("token", "")
    info = inflight.pop(token, None)
    if info is None:
        return web.json_response({"error": "unknown token"}, status=404)
    chat_id, reply_to, _ = info
    await send_message(chat_id, "Не удалось снять экран", reply_to=reply_to)
    return web.json_response({"ok": True})


def make_app() -> web.Application:
    app = web.Application(client_max_size=20 * 1024 * 1024)
    app.router.add_get("/", health)
    app.router.add_get("/agent/poll", agent_poll)
    app.router.add_post("/agent/shot", agent_shot)
    app.router.add_post("/agent/fail", agent_fail)
    return app


async def main():
    global http
    http = ClientSession(timeout=ClientTimeout(total=60))
    app = make_app()
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", PORT)
    await site.start()
    log.info("relay listening on 0.0.0.0:%d", PORT)

    poller = asyncio.create_task(poll_telegram())
    try:
        await asyncio.Event().wait()
    finally:
        poller.cancel()
        try:
            await poller
        except (asyncio.CancelledError, Exception):  # noqa: BLE001
            pass
        await http.close()
        await runner.cleanup()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
