# -*- coding: utf-8 -*-
"""Маяк (сигнальный сервер) Orbit — «упор и верёвка» для P2P.

ВАЖНО: маяк НИКОГДА не пересылает контент (текст, фото, файлы, видео, звонки).
Весь контент идёт напрямую между компьютерами по P2P (WebRTC). Маяк только:

- видит, кто онлайн: ник + публичный IP (со стороны маяка) + порт приложения;
- держит пульс абонентов (heartbeat) — по нему приложение понимает, что маяк жив,
  и маяк понимает, кто ещё онлайн (просроченных вычёркивает сам);
- передаёт крошечные JSON-сообщения offer/answer — этого хватает, чтобы два
  компьютера в разных сетях установили прямое P2P-соединение;
- по запросу /api/net-locate отдаёт последний известный IP:порт собеседника —
  приложение использует их, чтобы «намертво» переподключить оборвавшийся канал.

Файл используется двумя способами:
  1) standalone: orbit-server/server.py — маленький сервис для бесплатного
     хостинга (Render и т.п.) или своей машины/VPS;
  2) внутри EXE: pyapp/app.py подмешивает класс NetRoutes в свой HTTP-сервер,
     поэтому любая копия Orbit тоже может быть маяком (для локальной сети).
"""

import json
import threading
import time

NET_PORT = 19100          # порт standalone-сервера (Render переопределит через PORT)
NET_STALE = 45            # сек — после этого абонент без пульса считается оффлайн
NET_POLL_WAIT = 25        # сек — максимум, сколько long-poll ждёт сообщения
NET_NICK_MAX = 24

NET_USERS = {}            # nick.lower() -> {nick, ip, port, lastSeen}
NET_QUEUES = {}           # nick.lower() -> [{type, from, data, ts}]
NET_LOCK = threading.Lock()
NET_COND = threading.Condition(NET_LOCK)


def _clean_nick(raw):
    s = "".join(ch for ch in str(raw or "") if ch.isprintable())[:NET_NICK_MAX]
    return s.strip()


def _prune(now=None):
    now = now or time.time()
    with NET_LOCK:
        dead = [k for k, v in NET_USERS.items() if now - v.get("lastSeen", 0) > NET_STALE]
        for k in dead:
            NET_USERS.pop(k, None)
            NET_QUEUES.pop(k, None)


def net_prune_loop():
    """Фоновый поток: вычёркивает тех, кто перестал слать пульс."""
    while True:
        time.sleep(15)
        try:
            _prune()
        except Exception:
            pass


class NetRoutes:
    """POST-эндпоинты маяка. Ожидает, что хост-обработчик даёт:
       self._json(obj, code) и self._read_body() -> dict.
       Публичный IP абонента берём из X-Forwarded-For (прокси/Render)
       или из client_address."""

    def _net_client_ip(self):
        try:
            fwd = (self.headers.get("X-Forwarded-For") or "").strip()
            if fwd:
                return fwd.split(",")[0].strip()
        except Exception:
            pass
        try:
            return self.client_address[0]
        except Exception:
            return ""

    # ——— присутствие и пульс ———

    def net_announce(self, body):
        nick = _clean_nick(body.get("nick"))
        if not nick:
            return self._json({"ok": False, "error": "пустой ник"})
        try:
            port = int(body.get("port") or 0)
        except Exception:
            port = 0
        ip = self._net_client_ip()
        with NET_LOCK:
            NET_USERS[nick.lower()] = {
                "nick": nick, "ip": ip, "port": port,
                "lastSeen": time.time(),
            }
        # свой публичный адрес возвращаем абоненту: «твой IP такой-то, порт такой-то»
        return self._json({"ok": True, "ip": ip, "port": port, "stale": NET_STALE})

    def net_heartbeat(self, body):
        nick = _clean_nick(body.get("nick"))
        if not nick:
            return self._json({"ok": False})
        with NET_LOCK:
            u = NET_USERS.get(nick.lower())
            if u:
                u["lastSeen"] = time.time()
            else:
                return self._json({"ok": False, "error": "сначала announce"})
        return self._json({"ok": True, "now": time.time()})

    # ——— кто онлайн ———

    def net_peers(self, body=None):
        now = time.time()
        _prune(now)
        with NET_LOCK:
            peers = [{"nick": u["nick"], "ip": u["ip"], "port": u["port"]}
                     for u in NET_USERS.values() if now - u.get("lastSeen", 0) <= NET_STALE]
        return self._json({"ok": True, "peers": peers})

    def net_locate(self, body):
        nick = _clean_nick(body.get("nick"))
        if not nick:
            return self._json({"ok": False, "error": "пустой ник"})
        _prune()
        with NET_LOCK:
            u = NET_USERS.get(nick.lower())
            if not u:
                return self._json({"ok": False, "error": "абонент не в сети"})
            info = {"nick": u["nick"], "ip": u["ip"], "port": u["port"],
                    "lastSeen": u.get("lastSeen", 0)}
        return self._json({"ok": True, **info})

    # ——— передача offer/answer (store-and-forward, без контента) ———

    def net_send(self, body):
        to = _clean_nick(body.get("to"))
        typ = str(body.get("type") or "")
        frm = _clean_nick(body.get("from"))
        if not to or not typ:
            return self._json({"ok": False, "error": "нужны to и type"})
        data = body.get("data")
        if data is None:
            data = {}
        with NET_COND:
            NET_QUEUES.setdefault(to.lower(), []).append({
                "type": typ, "from": frm, "data": data, "ts": time.time(),
            })
            NET_COND.notify_all()
        return self._json({"ok": True})

    def net_poll(self, body):
        """Long-poll: отвечает сразу, если в очереди абонента есть сообщения,
        иначе держит запрос до NET_POLL_WAIT секунд (спит на condition — без
        лишней нагрузки на бесплатный сервер)."""
        nick = _clean_nick(body.get("nick"))
        if not nick:
            return self._json({"ok": False, "error": "пустой ник"})
        _prune()
        with NET_COND:
            q = NET_QUEUES.setdefault(nick.lower(), [])
            if q:
                out = q
                NET_QUEUES[nick.lower()] = []
                return self._json({"ok": True, "msgs": out})
            NET_COND.wait(timeout=NET_POLL_WAIT)
            q = NET_QUEUES.setdefault(nick.lower(), [])
            out = q
            NET_QUEUES[nick.lower()] = []
        return self._json({"ok": True, "msgs": out})

    def net_status(self):
        _prune()
        with NET_LOCK:
            online = len(NET_USERS)
        return self._json({
            "ok": True, "service": "orbit-mayak", "online": online,
            "note": "контент всегда P2P — маяк передаёт только offer/answer и пульс",
        })
