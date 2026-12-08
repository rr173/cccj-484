#!/usr/bin/env python3
"""档案馆服务：独立启动，发布单调递增的底稿版本、跨版区间对应更正与逐段公开决定。

用法: python3 archive_server.py --id a1 --port 9101 --db /path/a1.sqlite

区间对应（correction）条目格式：
  {"old": {"segment": "s", "start": 0, "end": 12},
   "new":  [{"segment": "s1", "start": 0, "end": 6}, ...]}        # 一变多/多变一均可
  或带多义候选：
  {"old": {...}, "alternatives": [[{...目标...}], [{...目标...}]]}
公开决定（disclosure）按馆内单调递增 seq 追加，status ∈ {public, withdrawn}。
"""
import argparse
import json
import os

from common import App, HttpError, connect, hash_text, now_iso

SCHEMA = """
CREATE TABLE IF NOT EXISTS versions(
  version INTEGER PRIMARY KEY,
  note TEXT NOT NULL DEFAULT '',
  published_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS segments(
  version INTEGER NOT NULL,
  segment_id TEXT NOT NULL,
  ord INTEGER NOT NULL,
  text TEXT NOT NULL,
  PRIMARY KEY(version, segment_id)
);
CREATE TABLE IF NOT EXISTS corrections(
  from_version INTEGER NOT NULL,
  to_version INTEGER NOT NULL,
  entries TEXT NOT NULL,
  published_at TEXT NOT NULL,
  PRIMARY KEY(from_version, to_version)
);
CREATE TABLE IF NOT EXISTS disclosures(
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  segment_id TEXT NOT NULL,
  version INTEGER NOT NULL,
  status TEXT NOT NULL,
  decided_at TEXT NOT NULL
);
"""


def build(archive_id: str, db_path: str) -> App:
    app = App(f"archive-{archive_id}")

    def db():
        return connect(db_path)

    @app.route("GET", "/health")
    def health(h, body, q):
        return 200, {"ok": True, "archive": archive_id}

    @app.route("GET", "/state")
    def state(h, body, q):
        conn = db()
        v = conn.execute("SELECT COALESCE(MAX(version),0) AS m FROM versions").fetchone()["m"]
        s = conn.execute("SELECT COALESCE(MAX(seq),0) AS m FROM disclosures").fetchone()["m"]
        conn.close()
        return 200, {"archive": archive_id, "latest_version": v, "disclosure_seq": s}

    @app.route("POST", "/versions")
    def post_version(h, body, q):
        version = int(body["version"])
        segs = body.get("segments") or []
        if not segs:
            raise HttpError(400, "版本至少包含一个段")
        conn = db()
        with conn:
            latest = conn.execute("SELECT COALESCE(MAX(version),0) AS m FROM versions").fetchone()["m"]
            if version != latest + 1:
                raise HttpError(409, f"版本必须单调递增：当前最新 v{latest}，收到 v{version}")
            conn.execute("INSERT INTO versions(version,note,published_at) VALUES(?,?,?)",
                         (version, body.get("note", ""), now_iso()))
            seen = set()
            for i, s in enumerate(segs):
                sid = s.get("segment_id")
                if not sid or not isinstance(s.get("text"), str):
                    raise HttpError(400, "每段需要 segment_id 与 text")
                if sid in seen:
                    raise HttpError(400, f"段号重复: {sid}")
                seen.add(sid)
                conn.execute("INSERT INTO segments(version,segment_id,ord,text) VALUES(?,?,?,?)",
                             (version, sid, i, s["text"]))
        conn.close()
        return 201, {"archive": archive_id, "version": version, "segments": len(segs)}

    @app.route("GET", r"/versions/(?P<v>\d+)")
    def get_version(h, body, q, v):
        conn = db()
        row = conn.execute("SELECT * FROM versions WHERE version=?", (int(v),)).fetchone()
        if not row:
            conn.close()
            raise HttpError(404, "版本不存在")
        segs = conn.execute(
            "SELECT segment_id, ord, text FROM segments WHERE version=? ORDER BY ord",
            (int(v),)).fetchall()
        conn.close()
        return 200, {"archive": archive_id, "version": row["version"], "note": row["note"],
                     "published_at": row["published_at"],
                     "segments": [{"segment_id": s["segment_id"], "ord": s["ord"],
                                   "text": s["text"], "sha256": hash_text(s["text"])}
                                  for s in segs]}

    @app.route("POST", "/corrections")
    def post_correction(h, body, q):
        fv, tv = int(body["from_version"]), int(body["to_version"])
        entries = body.get("entries") or []
        if tv != fv + 1:
            raise HttpError(400, "更正必须作用于相邻版本（to = from + 1）")
        conn = db()
        for v in (fv, tv):
            if not conn.execute("SELECT 1 FROM versions WHERE version=?", (v,)).fetchone():
                conn.close()
                raise HttpError(400, f"版本 v{v} 不存在")

        def seg_text(v, sid):
            r = conn.execute("SELECT text FROM segments WHERE version=? AND segment_id=?",
                             (v, sid)).fetchone()
            return None if r is None else r["text"]

        def check_targets(targets, i):
            if not isinstance(targets, list) or not targets:
                raise HttpError(400, f"第{i}条：目标列表为空")
            for n in targets:
                t = seg_text(tv, n.get("segment", ""))
                if t is None:
                    raise HttpError(400, f"第{i}条：新段 {n.get('segment')} 在 v{tv} 不存在")
                if not (0 <= int(n.get("start", -1)) < int(n.get("end", -1)) <= len(t)):
                    raise HttpError(400, f"第{i}条：新区间越界")

        for i, e in enumerate(entries):
            o = e.get("old") or {}
            t = seg_text(fv, o.get("segment", ""))
            if t is None:
                conn.close()
                raise HttpError(400, f"第{i}条：旧段 {o.get('segment')} 在 v{fv} 不存在")
            if not (0 <= int(o.get("start", -1)) < int(o.get("end", -1)) <= len(t)):
                conn.close()
                raise HttpError(400, f"第{i}条：旧区间越界")
            if e.get("alternatives"):
                for alt in e["alternatives"]:
                    check_targets(alt, i)
            else:
                check_targets(e.get("new"), i)
        with conn:
            conn.execute(
                "INSERT OR REPLACE INTO corrections(from_version,to_version,entries,published_at)"
                " VALUES(?,?,?,?)",
                (fv, tv, json.dumps(entries, ensure_ascii=False), now_iso()))
        conn.close()
        return 201, {"archive": archive_id, "from_version": fv, "to_version": tv,
                     "entries": len(entries)}

    @app.route("GET", r"/corrections/(?P<fv>\d+)/(?P<tv>\d+)")
    def get_correction(h, body, q, fv, tv):
        conn = db()
        row = conn.execute("SELECT * FROM corrections WHERE from_version=? AND to_version=?",
                           (int(fv), int(tv))).fetchone()
        conn.close()
        if not row:
            raise HttpError(404, "无此区间对应")
        return 200, {"archive": archive_id, "from_version": row["from_version"],
                     "to_version": row["to_version"],
                     "entries": json.loads(row["entries"]),
                     "published_at": row["published_at"]}

    @app.route("POST", "/disclosures")
    def post_disclosure(h, body, q):
        sid, version, status = body.get("segment_id"), int(body["version"]), body.get("status")
        if status not in ("public", "withdrawn"):
            raise HttpError(400, "status 须为 public 或 withdrawn")
        conn = db()
        if not conn.execute("SELECT 1 FROM segments WHERE version=? AND segment_id=?",
                            (version, sid)).fetchone():
            conn.close()
            raise HttpError(400, f"段 {sid} 在 v{version} 不存在")
        with conn:
            cur = conn.execute(
                "INSERT INTO disclosures(segment_id,version,status,decided_at) VALUES(?,?,?,?)",
                (sid, version, status, now_iso()))
            seq = cur.lastrowid
        conn.close()
        return 201, {"archive": archive_id, "seq": seq, "segment_id": sid, "status": status}

    @app.route("GET", "/disclosures")
    def get_disclosures(h, body, q):
        since = int(q.get("since", "0"))
        conn = db()
        rows = conn.execute(
            "SELECT seq, segment_id, version, status, decided_at FROM disclosures"
            " WHERE seq>? ORDER BY seq", (since,)).fetchall()
        conn.close()
        return 200, {"archive": archive_id,
                     "decisions": [{"seq": r["seq"], "segment_id": r["segment_id"],
                                    "version": r["version"], "status": r["status"],
                                    "decided_at": r["decided_at"]} for r in rows]}

    return app


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--id", required=True, help="档案馆标识，如 a1")
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--db", required=True, help="SQLite 文件路径")
    args = ap.parse_args()
    os.makedirs(os.path.dirname(os.path.abspath(args.db)), exist_ok=True)
    conn = connect(args.db)
    conn.executescript(SCHEMA)
    conn.close()
    build(args.id, args.db).serve(args.port)


if __name__ == "__main__":
    main()
