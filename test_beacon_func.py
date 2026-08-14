# -*- coding: utf-8 -*-
"""Функциональный тест маяка: announce/heartbeat/peers/locate/send/poll/prune.

Проверяет корректность, а не скорость: изоляция очередей по никам, доставка
через пер-ник Condition, locate с IP, истёкшие абоненты вычищаются вместе с
своими условиями и очередями.
"""
import sys
import time

sys.path.insert(0, ".")

 import netserver  # noqa: E402


class FakeHost(netserver.NetRoutes):
    def __init__(self, ip="10.0.0.5"):
        self.headers = {}
        self.client_address = (ip, 12345)
        self.last = None

    def _json(self, obj, code=200):
        self.last = (code, obj)
        return obj

    def _read_body(self):
        return {}


def reset():
    netserver.NET_USERS.clear()
    netserver.NET_QUEUES.clear()
    netserver.NET_CONDS.clear()


def call(h, method, body):
    h.last = None
    getattr(h, method)(body or {})
    return h.last[1]


def main():
    reset()
    a = FakeHost("10.0.0.1")
    b = FakeHost("10.0.0.2")

    # announce + peers
    r = call(a, "net_announce", {"nick": "Алиса", "port": 18991})
    assert r["ok"] and r["ip"] == "10.0.0.1" and r["port"] == 18991, r
    call(b, "net_announce", {"nick": "Boris", "port": 19000})
    r = call(a, "net_peers", None)
    nicks = sorted(p["nick"] for p in r["peers"])
    assert nicks == ["Boris", "Алиса"], nicks  # sorted(): латиница раньше кириллицы
    print("[ok] announce + peers (кириллица, 2 абонента)")

    # heartbeat
    r = call(a, "net_heartbeat", {"nick": "Алиса"})
    assert r["ok"], r
    r = call(a, "net_heartbeat", {"nick": "неттакого"})
    assert not r["ok"] and r.get("error") == "сначала announce", r
    print("[ok] heartbeat: живой обновляет, неизвестный — отказ")

    # send -> poll: доставка только цели, изоляция от других
    call(a, "net_send", {"to": "Алиса", "type": "offer", "from": "Boris", "data": {"x": 1}})
    ra = call(a, "net_poll", {"nick": "Алиса"})
    assert ra["ok"] and len(ra["msgs"]) == 1 and ra["msgs"][0]["from"] == "Boris" and ra["msgs"][0]["data"] == {"x": 1}, ra
    rb = call(b, "net_poll", {"nick": "Boris"})
    assert rb["ok"] and rb["msgs"] == [], rb
    print("[ok] send->poll: цель получила, другой ник — пусто (изоляция)")

    # poll с ожиданием: сообщение будит спящий long-poll цели
    old_wait = netserver.NET_POLL_WAIT
    netserver.NET_POLL_WAIT = 4
    results = []

    def delayed():
        time.sleep(0.3)
        call(a, "net_send", {"to": "Алиса", "type": "offer", "from": "Boris", "data": {"y": 2}})

    import threading
    t = threading.Thread(target=delayed)
    t.start()
    r = call(a, "net_poll", {"nick": "Алиса"})
    t.join()
    assert len(r["msgs"]) == 1 and r["msgs"][0]["data"] == {"y": 2}, r
    netserver.NET_POLL_WAIT = old_wait
    print("[ok] long-poll разбужен пер-ник Condition'ом")

    # locate
    r = call(a, "net_locate", {"nick": "Boris"})
    assert r["ok"] and r["ip"] == "10.0.0.2" and r["port"] == 19000, r
    r = call(a, "net_locate", {"nick": "никого"})
    assert not r["ok"], r
    print("[ok] locate: адрес абонента, неизвестный — отказ")

    # prune: просроченный без пульса вычищается вместе с очередью и условием,
    # но его lastSeen остаётся в NET_LAST — метка «в сети N мин назад»
    netserver.NET_STALE = 1
    time.sleep(1.2)
    call(a, "net_heartbeat", {"nick": "Алиса"})  # свежий пульс — переживёт prune
    netserver._prune()
    r = call(a, "net_peers", None)
    assert [p["nick"] for p in r["peers"]] == ["Алиса"], r  # Boris не слал пульс — выпал
    assert "boris" not in netserver.NET_CONDS and "boris" not in netserver.NET_QUEUES
    # Boris больше не онлайн, но его lastSeen маяк помнит
    off = {p["nick"]: p["lastSeen"] for p in r.get("offline", [])}
    assert "Boris" in off and off["Boris"] > 0, r
    r = call(a, "net_locate", {"nick": "Boris"})
    assert r["ok"] and r["online"] is False and r["lastSeen"] > 0, r
    netserver.NET_STALE = 45
    print("[ok] prune: просроченный выпал из peers, но lastSeen остался в offline/locate")

    # статус (без body)
    a.last = None
    a.net_status()
    r = a.last[1]
    assert r["ok"] and r["online"] == 1, r
    print("[ok] net_status")

    print("\nALL BEACON FUNCTIONAL TESTS PASSED")


if __name__ == "__main__":
    main()
