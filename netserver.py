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
NET_LAST_KEEP = 7*24*3600 # сек — сколько храним lastSeen офлайн-абонентов для метки «видел(а) недавно»

NET_USERS = {}            # nick.lower() -> {nick, ip, port, lastSeen} — только онлайн
NET_LAST = {}             # nick.lower() -> {nick, lastSeen} — история офлайн (для «в сети N мин назад»)
NET_QUEUES = {}           # nick.lower() -> [{type, from, data, ts}]
NET_LOCK = threading.Lock()
# ——— комнаты звонков (mesh до 10 человек) ———
# room_id -> {name, owner, participants: {nick.lower(): nick}, createdAt}
# Маяк хранит ТОЛЬКО состав комнаты (кто в ней). Медиа/текст звонка по-прежнему
# идут P2P — маяк передаёт крошечные offer/answer/ice между участниками через
# обычный net-send/net-poll (типы call-offer/call-answer/call-ice).
NET_CALLS = {}
CALL_MAX_PARTICIPANTS = 10
CALL_TTL = 4 * 3600        # сек — комната без действий вымирает сама
# ——— серверы (реестр участников) ———
# server_id -> {id, name, icon, grad, ownerNick, members: {nick.lower(): {nick, joinedAt}},
#               createdAt, lastAct}
# Маяк хранит ТОЛЬКО состав сервера (кто на нём) и его имя/значок. Сообщения
# каналов, роли и файлы остаются у клиентов — как и в звонках, контент не
# пересылается. Онлайн/офлайн участника маяк вычисляет по своему пульсу
# (NET_USERS) в момент запроса — то же, что и для списка друзей.
NET_SERVERS = {}
SERV_TTL = 90 * 24 * 3600   # сек — сервер без единого запроса умирает сам (90 дней)


def _clean_sid(raw):
    """id сервера — латиница/цифры/дефис/подчёркивание, до 40 символов."""
    return "".join(ch for ch in str(raw or "") if ch.isalnum() or ch in "-_")[:40]


def _srv_member_online(nick_lower, now):
    """Участник онлайн, если он сейчас на пульсе маяка (в NET_USERS)."""
    u = NET_USERS.get(nick_lower)
    return bool(u and now - u.get("lastSeen", 0) <= NET_STALE)


def _call_room_id():
    import random
    import string
    return "".join(random.choice(string.ascii_uppercase + string.digits) for _ in range(6))
# по одному Condition на ник (общий lock NET_LOCK): net_send будит только
# long-poll цели, а не всех абонентов сразу — без «thundering herd».
NET_CONDS = {}


def _cond(nick):
    """Condition для ника. Вызывать, держа NET_LOCK (создание — под тем же локом)."""
    c = NET_CONDS.get(nick)
    if c is None:
        c = threading.Condition(NET_LOCK)
        NET_CONDS[nick] = c
    return c


def _clean_nick(raw):
    s = "".join(ch for ch in str(raw or "") if ch.isprintable())[:NET_NICK_MAX]
    return s.strip()


def _prune(now=None):
    """Вычёркивает тех, кто перестал слать пульс. Их lastSeen НЕ выбрасывается —
    уходит в NET_LAST (история офлайн), чтобы метка «в сети N мин назад»
    пережила перезапуск приложения у обеих сторон."""
    now = now or time.time()
    with NET_LOCK:
        dead = [k for k, v in NET_USERS.items() if now - v.get("lastSeen", 0) > NET_STALE]
        for k in dead:
            u = NET_USERS.pop(k, None)
            if u:
                NET_LAST[k] = {"nick": u["nick"], "lastSeen": u.get("lastSeen", now)}
            NET_QUEUES.pop(k, None)
            NET_CONDS.pop(k, None)
        # историю офлайн тоже чистим, но по большому сроку (7 суток)
        old = [k for k, v in NET_LAST.items() if now - v.get("lastSeen", 0) > NET_LAST_KEEP]
        for k in old:
            NET_LAST.pop(k, None)
        # комнаты звонков без действий — вымирают сами
        dead_calls = [r for r, c in NET_CALLS.items() if now - c.get("lastAct", 0) > CALL_TTL]
        for r in dead_calls:
            NET_CALLS.pop(r, None)
        # серверы без единого запроса 90 дней — тоже (состав у клиентов остаётся)
        dead_srv = [s for s, v in NET_SERVERS.items() if now - v.get("lastAct", 0) > SERV_TTL]
        for s in dead_srv:
            NET_SERVERS.pop(s, None)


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
                "game": body.get("game") or None,
                "gameSince": body.get("gameSince") or 0,
                "status_text": body.get("status_text") or None,
                "away": bool(body.get("away")),
                "awaySince": body.get("awaySince") or 0,
                "avatar": body.get("avatar") or None,
                "tag": body.get("tag") or None,
                "tagColor": body.get("tagColor") or None,
                "dnd": bool(body.get("dnd")),
                "in_call": bool(body.get("in_call")),
            }
            NET_LAST[nick.lower()] = {"nick": nick, "lastSeen": time.time()}
        # свой публичный адрес возвращаем абоненту: «твой IP такой-то, порт такой-то»
        return self._json({"ok": True, "ip": ip, "port": port, "stale": NET_STALE})

    def net_bye(self, body):
        """Абонент закрыл приложение — сразу помечаем оффлайн, и другие получают
        честный ответ (последний известный lastSeen остаётся в NET_LAST для
        метки «в сети N мин назад»)."""
        nick = _clean_nick(body.get("nick"))
        if not nick:
            return self._json({"ok": False})
        now = time.time()
        with NET_LOCK:
            u = NET_USERS.pop(nick.lower(), None)
            if u:
                NET_LAST[nick.lower()] = {"nick": nick, "lastSeen": now}
            NET_QUEUES.pop(nick.lower(), None)
            NET_CONDS.pop(nick.lower(), None)
            # выходим из всех комнат звонков, где был абонент
            for rid in list(NET_CALLS.keys()):
                c = NET_CALLS[rid]
                if nick.lower() in c["participants"]:
                    c["participants"].pop(nick.lower(), None)
                    if not c["participants"]:
                        NET_CALLS.pop(rid, None)
        return self._json({"ok": True, "now": now})

    def net_heartbeat(self, body):
        nick = _clean_nick(body.get("nick"))
        if not nick:
            return self._json({"ok": False})
        with NET_LOCK:
            u = NET_USERS.get(nick.lower())
            if u:
                u["lastSeen"] = time.time()
                NET_LAST[nick.lower()] = {"nick": nick, "lastSeen": u["lastSeen"]}
            else:
                return self._json({"ok": False, "error": "сначала announce"})
        return self._json({"ok": True, "now": time.time()})

    # ——— кто онлайн ———

    def net_peers(self, body=None):
        now = time.time()
        # запросные хендлеры не гоняют O(n) _prune: фильтр по lastSeen ниже уже
        # отсекает просроченных, а уборку делает фоновый цикл каждые 15с
        with NET_LOCK:
            peers = [{"nick": u["nick"], "ip": u["ip"], "port": u["port"],
                      "lastSeen": u.get("lastSeen", now),
                      "game": u.get("game"), "gameSince": u.get("gameSince", 0),
                      "status_text": u.get("status_text"), "away": u.get("away", False),
                      "awaySince": u.get("awaySince", 0),
                      "avatar": u.get("avatar"), "tag": u.get("tag"),
                      "tagColor": u.get("tagColor"),
                      "dnd": u.get("dnd", False),
                      "in_call": u.get("in_call", False)}
                     for u in NET_USERS.values() if now - u.get("lastSeen", 0) <= NET_STALE]
            # офлайн-история: кто был в сети за последние 7 суток — для метки
            # «в сети N мин назад» даже после перезапуска приложения
            offline = [{"nick": v["nick"], "lastSeen": v["lastSeen"]}
                       for v in NET_LAST.values() if now - v.get("lastSeen", 0) <= NET_LAST_KEEP]
        return self._json({"ok": True, "peers": peers, "offline": offline})

    def net_locate(self, body):
        nick = _clean_nick(body.get("nick"))
        if not nick:
            return self._json({"ok": False, "error": "пустой ник"})
        now = time.time()
        with NET_LOCK:
            u = NET_USERS.get(nick.lower())
            if u and now - u.get("lastSeen", 0) <= NET_STALE:
                return self._json({"ok": True, "nick": u["nick"], "ip": u["ip"], "port": u["port"],
                                   "lastSeen": u.get("lastSeen", 0), "online": True})
            # офлайн: последний известный адрес и время — приложение поднимет
            # канал, как только абонент вернётся, а метка «в сети N мин назад»
            # будет точной сразу после перезапуска
            last = NET_LAST.get(nick.lower())
            if last and now - last.get("lastSeen", 0) <= NET_LAST_KEEP:
                return self._json({"ok": True, "nick": last["nick"],
                                   "lastSeen": last["lastSeen"], "online": False})
            return self._json({"ok": False, "error": "абонент не в сети"})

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
        key = to.lower()
        with NET_LOCK:
            NET_QUEUES.setdefault(key, []).append({
                "type": typ, "from": frm, "data": data, "ts": time.time(),
            })
            cond = _cond(key)
        with cond:
            # будим только long-poll цели (условие её ника), а не всех абонентов
            cond.notify_all()
        return self._json({"ok": True})

    def net_poll(self, body):
        """Long-poll: отвечает сразу, если в очереди абонента есть сообщения,
        иначе держит запрос до NET_POLL_WAIT секунд (спит на своём Condition —
        без лишней нагрузки на бесплатный сервер)."""
        nick = _clean_nick(body.get("nick"))
        if not nick:
            return self._json({"ok": False, "error": "пустой ник"})
        key = nick.lower()
        with NET_LOCK:
            cond = _cond(key)
            q = NET_QUEUES.setdefault(key, [])
            if q:
                NET_QUEUES[key] = []
                return self._json({"ok": True, "msgs": q})
            cond.wait(timeout=NET_POLL_WAIT)
            q = NET_QUEUES.setdefault(key, [])
            NET_QUEUES[key] = []
        return self._json({"ok": True, "msgs": q})

    # ——— комнаты звонков (состав комнаты на маяке, медиа P2P) ———

    def call_create(self, body):
        nick = _clean_nick(body.get("nick"))
        if not nick:
            return self._json({"ok": False, "error": "пустой ник"})
        name = str(body.get("name") or "Звонок")[:40]
        now = time.time()
        with NET_LOCK:
            for _ in range(20):
                room = _call_room_id()
                if room not in NET_CALLS:
                    break
            NET_CALLS[room] = {
                "name": name, "owner": nick.lower(),
                "participants": {nick.lower(): nick},
                "createdAt": now, "lastAct": now,
            }
        return self._json({"ok": True, "room": room, "name": name})

    def call_join(self, body):
        nick = _clean_nick(body.get("nick"))
        room = str(body.get("room") or "")
        if not nick or not room:
            return self._json({"ok": False, "error": "нужны nick и room"})
        now = time.time()
        with NET_LOCK:
            c = NET_CALLS.get(room)
            if not c:
                return self._json({"ok": False, "error": "комнаты нет или она закрылась"})
            c["lastAct"] = now
            c["participants"][nick.lower()] = nick
            if len(c["participants"]) > CALL_MAX_PARTICIPANTS:
                c["participants"].pop(nick.lower(), None)
                return self._json({"ok": False, "error": "комната заполнена (%d мест)" % CALL_MAX_PARTICIPANTS})
            parts = list(c["participants"].values())
            others = [n for n in parts if n.lower() != nick.lower()]
        # сообщаем остальным, что зашёл новый участник — они поднимут с ним P2P
        for o in others:
            self._queue_raw(o, "call-join", nick, {"room": room, "name": c["name"], "participants": parts})
        return self._json({"ok": True, "room": room, "name": c["name"], "participants": parts})

    def call_leave(self, body):
        nick = _clean_nick(body.get("nick"))
        room = str(body.get("room") or "")
        if not nick or not room:
            return self._json({"ok": False, "error": "нужны nick и room"})
        now = time.time()
        with NET_LOCK:
            c = NET_CALLS.get(room)
            if not c:
                return self._json({"ok": True})
            c["participants"].pop(nick.lower(), None)
            if not c["participants"]:
                NET_CALLS.pop(room, None)
                return self._json({"ok": True, "closed": True})
            parts = list(c["participants"].values())
            others = [n for n in parts if n.lower() != nick.lower()]
        for o in others:
            self._queue_raw(o, "call-leave", nick, {"room": room, "participants": parts})
        return self._json({"ok": True})

    def call_participants(self, body):
        room = str(body.get("room") or "")
        with NET_LOCK:
            c = NET_CALLS.get(room)
            if not c:
                return self._json({"ok": False, "error": "комнаты нет"})
            parts = list(c["participants"].values())
        return self._json({"ok": True, "room": room, "name": c.get("name", "Звонок"), "participants": parts})

    def _queue_raw(self, to, typ, frm, data):
        """Положить сообщение в очередь абонента (внутренняя рассылка комнат)."""
        key = to.lower()
        with NET_LOCK:
            NET_QUEUES.setdefault(key, []).append({
                "type": typ, "from": frm, "data": data or {}, "ts": time.time(),
            })
            cond = _cond(key)
        with cond:
            cond.notify_all()

    # ——— серверы: реестр участников на маяке ———

    def _srv_inv_ok(self, s, now):
        """Проверка ссылки-приглашения: не истекла и не исчерпана.
        Возвращает (ok, error) — error: 'expired' | 'limit'."""
        inv_exp = s.get("invExp", 0)
        if inv_exp and now > inv_exp:
            return False, "expired"
        inv_max = s.get("invMax", 0)
        if inv_max and s.get("invUsed", 0) >= inv_max:
            return False, "limit"
        return True, ""

    def _srv_push_update(self, sid, exclude_nick="", deleted=False, members=None):
        """Уведомить всех участников сервера (кроме exclude), что состав/имя
        изменились — клиенты сразу обновят список участников (update_user_list).
        deleted=True — владелец удалил сервер, клиенты уберут его локально.
        При удалении сервера реестр уже пуст — участников передаём явно."""
        with NET_LOCK:
            s = NET_SERVERS.get(sid)
            if s is not None:
                nicks = [k for k in s["members"]]
            else:
                nicks = [k for k in (members or [])]
        ex = (exclude_nick or "").lower()
        for k in nicks:
            if k == ex:
                continue
            with NET_LOCK:
                NET_QUEUES.setdefault(k, []).append({
                    "type": "srv-update", "from": "",
                    "data": {"sid": sid, "del": bool(deleted)}, "ts": time.time(),
                })
                cond = _cond(k)
            with cond:
                cond.notify_all()

    def net_srv_create(self, body):
        """Владелец регистрирует сервер (или обновляет имя/значок/приглашение)."""
        sid = _clean_sid(body.get("sid"))
        nick = _clean_nick(body.get("nick"))
        if not sid or not nick:
            return self._json({"ok": False, "error": "пустой sid/nick"})
        now = time.time()
        try: inv_max = max(0, int(body.get("invMax") or 0))
        except (TypeError, ValueError): inv_max = 0
        try: inv_exp = max(0, int(body.get("invExp") or 0))
        except (TypeError, ValueError): inv_exp = 0
        with NET_LOCK:
            s = NET_SERVERS.get(sid)
            if s is None:
                s = {"id": sid,
                     "name": str(body.get("name") or "Сервер")[:40],
                     "icon": str(body.get("icon") or "S")[:4],
                     "grad": body.get("grad") or ["#6366f1", "#8b5cf6"],
                     "ownerNick": nick,
                     "members": {},
                     "invMax": inv_max, "invExp": inv_exp, "invUsed": 0,
                     "createdAt": now, "lastAct": now}
                NET_SERVERS[sid] = s
            if s.get("ownerNick") == nick:
                if body.get("name"): s["name"] = str(body["name"])[:40]
                if body.get("icon"): s["icon"] = str(body["icon"])[:4]
                if body.get("grad"): s["grad"] = body["grad"]
                if "invMax" in body: s["invMax"] = inv_max
                if "invExp" in body: s["invExp"] = inv_exp
            s["lastAct"] = now
            s["members"][nick.lower()] = {"nick": nick,
                                          "joinedAt": s["members"].get(nick.lower(), {}).get("joinedAt", now)}
        self._srv_push_update(sid, exclude_nick=nick)
        return self._json({"ok": True, "sid": sid})

    def net_srv_join(self, body):
        """Участник вступает по ссылке-приглашению (с проверкой срока и лимита)."""
        sid = _clean_sid(body.get("sid"))
        nick = _clean_nick(body.get("nick"))
        if not sid or not nick:
            return self._json({"ok": False, "error": "пустой sid/nick"})
        now = time.time()
        with NET_LOCK:
            s = NET_SERVERS.get(sid)
            if s is None:
                return self._json({"ok": False, "error": "сервер не найден"})
            s["lastAct"] = now
            is_owner = s.get("ownerNick") == nick
            if not is_owner:
                ok, err = self._srv_inv_ok(s, now)
                if not ok:
                    return self._json({"ok": False, "error": err})
            is_new = nick.lower() not in s["members"]
            if is_new and not is_owner:
                s["invUsed"] = s.get("invUsed", 0) + 1
            s["members"][nick.lower()] = {"nick": nick,
                                          "joinedAt": s["members"].get(nick.lower(), {}).get("joinedAt", now)}
        self._srv_push_update(sid, exclude_nick=nick)
        return self._json({"ok": True, "sid": sid})

    def net_srv_leave(self, body):
        """Участник покинул сервер — маяк убирает его из состава."""
        sid = _clean_sid(body.get("sid"))
        nick = _clean_nick(body.get("nick"))
        with NET_LOCK:
            s = NET_SERVERS.get(sid)
            if s:
                s["lastAct"] = time.time()
                s["members"].pop(nick.lower(), None)
        self._srv_push_update(sid, exclude_nick=nick)
        return self._json({"ok": True})

    def net_srv_delete(self, body):
        """Владелец удаляет сервер целиком."""
        sid = _clean_sid(body.get("sid"))
        nick = _clean_nick(body.get("nick"))
        with NET_LOCK:
            s = NET_SERVERS.get(sid)
            if s and s.get("ownerNick") == nick:
                # участников запоминаем ДО удаления — чтобы все получили srv-update del
                members = list(s["members"].keys())
                NET_SERVERS.pop(sid, None)
        self._srv_push_update(sid, deleted=True, members=members)
        return self._json({"ok": True})

    def net_srv_get(self, body):
        """Состав сервера: участники с онлайн/офлайн прямо сейчас."""
        sid = _clean_sid(body.get("sid"))
        now = time.time()
        with NET_LOCK:
            s = NET_SERVERS.get(sid)
            if s is None:
                return self._json({"ok": False, "error": "сервер не найден"})
            s["lastAct"] = now
            members = [{"nick": m["nick"], "joinedAt": m.get("joinedAt", 0),
                        "online": _srv_member_online(k, now)}
                       for k, m in sorted(s["members"].items())]
            return self._json({"ok": True, "srv": {
                "id": s["id"], "name": s["name"], "icon": s["icon"],
                "grad": s["grad"], "ownerNick": s.get("ownerNick"),
                "members": members, "createdAt": s.get("createdAt", 0),
                "invMax": s.get("invMax", 0), "invExp": s.get("invExp", 0),
                "invUsed": s.get("invUsed", 0)}})

    def net_srv_list(self, body):
        """Серверы, в которых состоит ник (для возврата списка с кэша после сна маяка)."""
        nick = _clean_nick(body.get("nick"))
        now = time.time()
        with NET_LOCK:
            out = []
            for sid, s in NET_SERVERS.items():
                if not nick or nick.lower() not in s["members"]:
                    continue
                out.append({"id": s["id"], "name": s["name"], "icon": s["icon"],
                            "grad": s["grad"], "ownerNick": s.get("ownerNick"),
                            "memberCount": len(s["members"]),
                            "onlineCount": sum(1 for k in s["members"] if _srv_member_online(k, now))})
        return self._json({"ok": True, "servers": out})

    def net_status(self):
        with NET_LOCK:
            online = len(NET_USERS)
            rooms = len(NET_CALLS)
        return self._json({
            "ok": True, "service": "orbit-mayak", "online": online, "rooms": rooms,
            "note": "контент всегда P2P — маяк передаёт только offer/answer и пульс",
        })
