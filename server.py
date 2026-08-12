# -*- coding: utf-8 -*-
"""Standalone-версия маяка Orbit — маленький HTTP-сервис только для сигналинга.

Контент он НЕ пересылает: только присутствие (ник+IP+порт), пульс и offer/answer.
Запуск:  python server.py        (порт 19100, или PORT из окружения — так делает Render)
Проверка: curl http://127.0.0.1:19100/
"""

import http.server
import json
import os
import socketserver
import threading

from netserver import NetRoutes, NET_PORT, net_prune_loop


class MayakHandler(NetRoutes, http.server.BaseHTTPRequestHandler):
    def _json(self, obj, code=200):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_body(self):
        try:
            n = int(self.headers.get("Content-Length") or 0)
        except Exception:
            n = 0
        if n <= 0:
            return {}
        try:
            return json.loads(self.rfile.read(n).decode("utf-8"))
        except Exception:
            return {}

    def log_message(self, *args):
        pass

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.end_headers()

    def do_GET(self):
        return self._json({
            "ok": True,
            "service": "orbit-mayak",
            "usage": [
                "POST /api/net-announce  {nick, port}",
                "POST /api/net-heartbeat {nick}",
                "POST /api/net-peers",
                "POST /api/net-locate   {nick}",
                "POST /api/net-send     {to, type, from, data}",
                "POST /api/net-poll     {nick}",
            ],
            "note": "контент всегда P2P — маяк передаёт только offer/answer и пульс",
        })

    def do_POST(self):
        p = self.path.split("?")[0]
        b = self._read_body()
        routes = {
            "/api/net-announce": lambda: self.net_announce(b),
            "/api/net-heartbeat": lambda: self.net_heartbeat(b),
            "/api/net-peers": lambda: self.net_peers(b),
            "/api/net-locate": lambda: self.net_locate(b),
            "/api/net-send": lambda: self.net_send(b),
            "/api/net-poll": lambda: self.net_poll(b),
        }
        if p == "/":
            return self.do_GET()
        fn = routes.get(p)
        if not fn:
            return self._json({"ok": False, "error": "unknown endpoint"}, 404)
        return fn()


class MayakServer(socketserver.ThreadingTCPServer):
    daemon_threads = True
    allow_reuse_address = True


def main():
    port = int(os.environ.get("PORT") or NET_PORT)
    httpd = MayakServer(("0.0.0.0", port), MayakHandler)
    threading.Thread(target=net_prune_loop, daemon=True).start()
    print(f"Orbit-маяк запущен на 0.0.0.0:{port} (контент НЕ пересылает — только сигналинг)", flush=True)
    httpd.serve_forever()


if __name__ == "__main__":
    main()
