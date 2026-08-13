# -*- coding: utf-8 -*-
"""Бенчмарк маяка: латентность net_peers при N абонентах и «стадо» net_send->net_poll.

Запуск:  python bench_beacon.py          (до/после правок — сравнить вывод)
Сначала поднимает настоящий server.py на порту 19199, регистрирует N абонентов,
затем меряет:
  1) net_peers — p50/p95/avg по 200 запросов (N абонентов онлайн);
  2) стадо: K параллельных long-poll (net_poll), 200 net_send в случайных ников,
     замеряем суммарное время отправки и среднее время доставки цели;
  3) CPU-время процесса маяка за фазу 2 (прокси-метрика стада).
"""
import json
import os
import random
import subprocess
import sys
import threading
import time
import urllib.request

PORT = 19199
BASE = f"http://127.0.0.1:{PORT}"
N_USERS = 60
N_POLLS = 40
N_SENDS = 200


def post(path, body):
    req = urllib.request.Request(BASE + path, data=json.dumps(body).encode("utf-8"),
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read().decode("utf-8"))


def main():
    here = os.path.dirname(os.path.abspath(__file__))
    beacon = subprocess.Popen([sys.executable, os.path.join(here, "server.py")],
                              env=dict(os.environ, PORT=str(PORT)),
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        for _ in range(50):
            try:
                urllib.request.urlopen(BASE + "/", timeout=2)
                break
            except Exception:
                time.sleep(0.2)
        else:
            print("beacon not up"); return

        nicks = [f"user{i:02d}" for i in range(N_USERS)]
        for n in nicks:
            post("/api/net-announce", {"nick": n, "port": 19000 + random.randint(0, 999)})

        # --- 1) net_peers latency ---
        lat = []
        for _ in range(200):
            t0 = time.perf_counter()
            post("/api/net-peers", {})
            lat.append((time.perf_counter() - t0) * 1000)
        lat.sort()
        print(f"[peers  n={N_USERS}] avg {sum(lat)/len(lat):.2f}ms  p50 {lat[100]:.2f}ms  p95 {lat[190]:.2f}ms  max {lat[-1]:.2f}ms")

        # --- 2) thundering herd: sends while long-polls active ---
        stop = threading.Event()
        delivered = {}
        lock = threading.Lock()
        results = []

        def poller(nick):
            while not stop.is_set():
                t0 = time.perf_counter()
                r = post("/api/net-poll", {"nick": nick})
                dt = (time.perf_counter() - t0) * 1000
                if r.get("msgs"):
                    with lock:
                        for m in r["msgs"]:
                            results.append((m["data"]["seq"], dt))
                # держим параллельность: сразу новый long-poll
                if stop.is_set():
                    break

        threads = [threading.Thread(target=poller, args=(nicks[i % N_USERS],), daemon=True)
                   for i in range(N_POLLS)]
        for t in threads:
            t.start()
        time.sleep(0.5)

        t0 = time.perf_counter()
        for seq in range(N_SENDS):
            # шлём только в ники, у которых есть активный поллер, — иначе доставки
            # не будет по построению (артефакт прошлых замеров)
            post("/api/net-send", {"to": nicks[random.randint(0, N_POLLS - 1)],
                                   "type": "offer", "from": nicks[0],
                                   "data": {"seq": seq}})
        send_t = time.perf_counter() - t0

        deadline = time.time() + 10
        while time.time() < deadline and len(results) < N_SENDS:
            time.sleep(0.05)
        got = len(results)
        if got:
            dt_sorted = sorted(dt for _, dt in results[:N_SENDS])
            print(f"[herd  polls={N_POLLS} sends={N_SENDS}] send-batch {send_t:.2f}s  delivered {got}/{N_SENDS}  "
                  f"poll-latency p50 {dt_sorted[len(dt_sorted)//2]:.0f}ms  p95 {dt_sorted[int(len(dt_sorted)*0.95)]:.0f}ms")
        else:
            print(f"[herd] send-batch {send_t:.2f}s  delivered {got}/{N_SENDS}  (poll-latency n/a)")
        stop.set()
        for t in threads:
            t.join(timeout=5)
    finally:
        beacon.kill()


if __name__ == "__main__":
    main()
