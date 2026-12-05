"""
Сервер: Telegram-бот + приём кадров от C++ клиента + раздача страницы Mini App.

Переменные окружения (Railway -> Variables):
  BOT_TOKEN   токен бота от @BotFather
  PUBLIC_URL  публичный адрес сервиса, например https://name.up.railway.app
  DEVICES     привязка устройств: "токен1:telegram_id1,токен2:telegram_id2"
              (токен устройства придумайте сами и впишите его же в C++ клиент)
  PORT        задаёт Railway автоматически
"""
import asyncio
import hashlib
import hmac
import json
import os
import time
from urllib.parse import parse_qsl

from aiohttp import WSMsgType, web
from aiogram import Bot, Dispatcher
from aiogram.filters import Command
from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup, Message, WebAppInfo

BOT_TOKEN = os.environ["BOT_TOKEN"]
PUBLIC_URL = os.environ["PUBLIC_URL"].rstrip("/")
PORT = int(os.environ.get("PORT", "8080"))

# токен устройства -> Telegram ID владельца
DEVICES = dict(p.split(":", 1) for p in os.environ.get("DEVICES", "").split(",") if ":" in p)
OWNERS = {int(v) for v in DEVICES.values()}

clients = {}   # owner_id -> websocket C++ клиента
viewers = {}   # owner_id -> набор websocket зрителей (Mini App)

bot = Bot(BOT_TOKEN)
dp = Dispatcher()


# ------------------------------------------------------------ проверка Mini App
def check_init_data(init_data: str):
    """Проверяет подпись initData от Telegram. Возвращает user id или None."""
    data = dict(parse_qsl(init_data, keep_blank_values=True))
    received = data.pop("hash", None)
    if not received:
        return None
    check_string = "\n".join(f"{k}={v}" for k, v in sorted(data.items()))
    secret = hmac.new(b"WebAppData", BOT_TOKEN.encode(), hashlib.sha256).digest()
    calc = hmac.new(secret, check_string.encode(), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(calc, received):
        return None
    if time.time() - int(data.get("auth_date", "0")) > 86400:
        return None
    try:
        return int(json.loads(data["user"])["id"])
    except Exception:
        return None


# ------------------------------------------------------------ клиент (C++ программа)
async def ws_client(request: web.Request):
    token = request.query.get("token", "")
    owner = DEVICES.get(token)
    if owner is None:
        print(f"[client] ОТКЛОНЁН: токен не найден в DEVICES (длина токена: {len(token)})", flush=True)
        return web.Response(status=403)
    owner = int(owner)

    ws = web.WebSocketResponse(max_msg_size=8 * 1024 * 1024, heartbeat=20)
    await ws.prepare(request)
    clients[owner] = ws
    print(f"[client] подключён, владелец {owner}", flush=True)
    try:
        async for msg in ws:
            if msg.type == WSMsgType.BINARY:
                # кадр экрана -> всем зрителям этого владельца
                for v in list(viewers.get(owner, ())):
                    try:
                        await v.send_bytes(msg.data)
                    except Exception:
                        viewers[owner].discard(v)
            elif msg.type == WSMsgType.TEXT:
                try:
                    data = json.loads(msg.data)
                except ValueError:
                    continue
                await on_client_event(owner, data)
    finally:
        if clients.get(owner) is ws:
            del clients[owner]
    return ws


async def notify_viewers(owner: int, payload: dict):
    for v in list(viewers.get(owner, ())):
        try:
            await v.send_str(json.dumps(payload))
        except Exception:
            pass


async def on_client_event(owner: int, data: dict):
    t = data.get("type")
    if t == "denied":
        what = "управление" if data.get("for") == "control" else "демонстрацию экрана"
        await bot.send_message(owner, f"Пользователь на компьютере отклонил запрос: {what}.")
        if data.get("for") == "control":
            await notify_viewers(owner, {"type": "control", "on": False})
    elif t == "control_started":
        await notify_viewers(owner, {"type": "control", "on": True})
    elif t == "control_stopped":
        await notify_viewers(owner, {"type": "control", "on": False})
    elif t == "stream_started":
        await bot.send_message(owner, "Трансляция началась.")
    elif t == "stream_stopped":
        for v in list(viewers.get(owner, ())):
            try:
                await v.send_str(json.dumps({"type": "stopped"}))
            except Exception:
                pass
        await bot.send_message(owner, "Трансляция остановлена.")


# ------------------------------------------------------------ зритель (Mini App)
ALLOWED_KEYS = {"enter", "backspace", "escape", "tab", "delete", "left", "right", "up", "down"}


def clean_input(d: dict):
    """Пропускает к клиенту только известные поля ввода с безопасными значениями."""
    kind = d.get("kind")
    if kind not in {"move", "down", "up", "wheel", "text", "key"}:
        return None
    out = {"type": "input", "kind": kind}
    try:
        for k in ("x", "y"):
            v = d.get(k)
            if isinstance(v, (int, float)):
                out[k] = min(1.0, max(0.0, float(v)))
        if kind in ("down", "up"):
            out["button"] = 2 if d.get("button") == 2 else 0
        elif kind == "wheel":
            out["steps"] = max(-5, min(5, int(d.get("steps", 0))))
        elif kind == "text":
            out["text"] = str(d.get("text", ""))[:200]
        elif kind == "key":
            if d.get("key") not in ALLOWED_KEYS:
                return None
            out["key"] = d["key"]
    except (TypeError, ValueError):
        return None
    return out


async def ws_viewer(request: web.Request):
    ws = web.WebSocketResponse(heartbeat=20)
    await ws.prepare(request)

    # первое сообщение должно содержать initData
    try:
        first = await asyncio.wait_for(ws.receive_str(), 10)
        user_id = check_init_data(json.loads(first).get("initData", ""))
    except Exception:
        user_id = None

    if user_id is None or user_id not in OWNERS:
        await ws.close(code=4403)
        return ws

    viewers.setdefault(user_id, set()).add(ws)
    try:
        async for msg in ws:
            if msg.type == WSMsgType.TEXT:
                try:
                    data = json.loads(msg.data)
                except ValueError:
                    continue
                client_ws = clients.get(user_id)
                if client_ws is None or client_ws.closed:
                    continue
                t = data.get("type")
                if t == "stop":
                    await client_ws.send_str(json.dumps({"type": "stop_stream"}))
                elif t in ("request_control", "stop_control"):
                    await client_ws.send_str(json.dumps({"type": t}))
                elif t == "input":
                    cmd = clean_input(data)
                    if cmd:
                        await client_ws.send_str(json.dumps(cmd))
    finally:
        viewers[user_id].discard(ws)
    return ws


async def viewer_page(request: web.Request):
    return web.FileResponse(os.path.join(os.path.dirname(__file__), "viewer.html"))


# ------------------------------------------------------------ бот
@dp.message(Command("start"))
async def cmd_start(m: Message):
    await m.answer("Команда /screen запрашивает демонстрацию экрана вашего компьютера.")


@dp.message(Command("screen"))
async def cmd_screen(m: Message):
    uid = m.from_user.id
    if uid not in OWNERS:
        await m.answer("К вашему аккаунту не привязано ни одного устройства.")
        return
    ws = clients.get(uid)
    if ws is None or ws.closed:
        print(f"[bot] /screen от {uid}: клиент не подключён, подключены владельцы: {list(clients)}", flush=True)
        await m.answer("Компьютер не в сети. Запустите клиент на ПК.")
        return

    await ws.send_str(json.dumps({"type": "start_stream", "fps": 2}))
    kb = InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="📺 Смотреть", web_app=WebAppInfo(url=f"{PUBLIC_URL}/viewer"))
    ]])
    await m.answer(
        "Запрос отправлен. Подтвердите его в окне на компьютере, затем откройте просмотр.",
        reply_markup=kb,
    )


# ------------------------------------------------------------ запуск
async def main():
    print(f"[start] устройств в DEVICES: {len(DEVICES)}, владельцы: {sorted(OWNERS)}", flush=True)
    app = web.Application()
    app.add_routes([
        web.get("/ws/client", ws_client),
        web.get("/ws/viewer", ws_viewer),
        web.get("/viewer", viewer_page),
        web.get("/healthz", lambda r: web.Response(text="ok")),
    ])
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", PORT).start()
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())
