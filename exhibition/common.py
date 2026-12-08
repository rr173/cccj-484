"""共享工具：规范化 JSON、哈希、HTTP 客户端与极简 JSON 微框架、SQLite 连接。"""
from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import urllib.error
import urllib.request
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse


def canon(obj) -> bytes:
    """规范化 JSON（键排序、紧凑分隔符、UTF-8），用于哈希与传输。"""
    return json.dumps(obj, ensure_ascii=False, sort_keys=True,
                      separators=(",", ":")).encode("utf-8")


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def hash_obj(obj) -> str:
    return sha256_hex(canon(obj))


def hash_text(s: str) -> str:
    return sha256_hex(s.encode("utf-8"))


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class HttpError(Exception):
    def __init__(self, status: int, message: str):
        super().__init__(f"HTTP {status}: {message}")
        self.status = status
        self.message = message


def http_json(method: str, url: str, body=None, timeout: float = 10.0):
    """JSON HTTP 客户端；非 2xx 抛 HttpError。"""
    data = None if body is None else canon(body)
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            return resp.status, (json.loads(raw.decode("utf-8")) if raw else None)
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            payload = json.loads(raw.decode("utf-8")) if raw else {}
        except Exception:
            payload = {}
        msg = payload.get("error") if isinstance(payload, dict) else None
        raise HttpError(e.code, msg or raw.decode("utf-8", "replace")[:200])


def connect(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


def rowdict(row) -> dict:
    return {k: row[k] for k in row.keys()}


class App:
    """极简 JSON HTTP 微框架：路由 = 方法 + 路径正则（支持 (?P<name>...)）。"""

    def __init__(self, name: str):
        self.name = name
        self.routes = []

    def route(self, method: str, pattern: str):
        rx = re.compile("^" + pattern + "$")

        def deco(fn):
            self.routes.append((method, rx, fn))
            return fn
        return deco

    def _handler_class(self):
        app = self

        class H(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            server_version = "ExhibitionDemo/1.0"

            def log_message(self, *args):
                pass  # 静默访问日志

            def _send(self, status, obj):
                raw = canon(obj)
                self.send_response(status)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def _dispatch(self, method):
                parsed = urlparse(self.path)
                query = {k: v[0] for k, v in parse_qs(parsed.query).items()}
                body = None
                if method == "POST":
                    n = int(self.headers.get("Content-Length") or 0)
                    raw = self.rfile.read(n) if n else b""
                    if raw:
                        try:
                            body = json.loads(raw.decode("utf-8"))
                        except Exception:
                            return self._send(400, {"error": "请求体不是合法 JSON"})
                for m, rx, fn in app.routes:
                    if m != method:
                        continue
                    mt = rx.match(parsed.path)
                    if not mt:
                        continue
                    try:
                        status, obj = fn(self, body, query, **mt.groupdict())
                    except HttpError as e:
                        status, obj = e.status, {"error": e.message}
                    except BrokenPipeError:
                        return
                    except Exception as e:  # noqa: BLE001
                        import traceback
                        traceback.print_exc()
                        status, obj = 500, {"error": f"内部错误: {type(e).__name__}: {e}"}
                    return self._send(status, obj)
                self._send(404, {"error": "路径不存在"})

            def do_GET(self):
                self._dispatch("GET")

            def do_POST(self):
                self._dispatch("POST")

        return H

    def serve(self, port: int):
        httpd = ThreadingHTTPServer(("127.0.0.1", port), self._handler_class())
        print(f"[{self.name}] 监听 http://127.0.0.1:{port}", flush=True)
        httpd.serve_forever()
