#!/usr/bin/env python3
"""联展平台：组合引文、版本包生成、跨版本迁移、授权撤回执行与编辑审定。

用法:
  python3 platform_server.py --port 9200 --db /path/platform.sqlite \
      --archive a1=http://127.0.0.1:9101 --archive a2=... （重启时可省略 --archive，档案源已入库）

要点：
  * 公共端点在服务任何请求前，先应用当前已获的授权/撤回决定（apply_all_pending）。
  * 授权按 (档案源, 段号) 生效；公开决定带馆内单调 seq，迟报旧决定一律跳过，不覆盖新授权。
  * 迁移只沿"保持原引文文字与顺序的唯一对应"进行；正文改写/多义 → 编辑审定；
    重新排版（拆段/并段但文字不变）沿字符偏移直接迁移。
  * 展签可服务性实时计算：任一切片被撤 → 整条展签及其所有版本包立即停止公开服务（410）。
"""
import argparse
import json
import os
import threading
import uuid

from common import (App, HttpError, connect, hash_obj, hash_text, http_json,
                    now_iso, rowdict)

SCHEMA = """
CREATE TABLE IF NOT EXISTS archives(
  archive_id TEXT PRIMARY KEY,
  base_url TEXT NOT NULL,
  latest_version INTEGER NOT NULL DEFAULT 0,
  last_disclosure_seq INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS segments(
  archive_id TEXT NOT NULL,
  version INTEGER NOT NULL,
  segment_id TEXT NOT NULL,
  ord INTEGER NOT NULL,
  text TEXT NOT NULL,
  PRIMARY KEY(archive_id, version, segment_id)
);
CREATE TABLE IF NOT EXISTS corrections(
  archive_id TEXT NOT NULL,
  from_version INTEGER NOT NULL,
  to_version INTEGER NOT NULL,
  entries TEXT,                -- JSON；NULL 表示档案源尚未提供对应
  PRIMARY KEY(archive_id, from_version, to_version)
);
CREATE TABLE IF NOT EXISTS disclosures(
  archive_id TEXT NOT NULL,
  seq INTEGER NOT NULL,
  segment_id TEXT NOT NULL,
  version INTEGER NOT NULL,
  status TEXT NOT NULL,
  decided_at TEXT NOT NULL,
  applied_at TEXT NOT NULL,
  PRIMARY KEY(archive_id, seq)
);
CREATE TABLE IF NOT EXISTS auth_state(
  archive_id TEXT NOT NULL,
  segment_id TEXT NOT NULL,
  status TEXT NOT NULL,
  seq INTEGER NOT NULL,
  PRIMARY KEY(archive_id, segment_id)
);
CREATE TABLE IF NOT EXISTS labels(
  label_id TEXT PRIMARY KEY,
  title TEXT NOT NULL,
  editorial TEXT NOT NULL DEFAULT 'active',   -- active / suppressed
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS paragraphs(
  paragraph_id TEXT PRIMARY KEY,
  label_id TEXT NOT NULL,
  ord INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS slices(
  slice_id TEXT PRIMARY KEY,
  paragraph_id TEXT NOT NULL,
  ord INTEGER NOT NULL,
  archive_id TEXT NOT NULL,
  version INTEGER NOT NULL,
  segment_id TEXT NOT NULL,
  char_start INTEGER NOT NULL,
  char_end INTEGER NOT NULL,
  role TEXT NOT NULL,                          -- display / attribution
  text TEXT NOT NULL,
  text_hash TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_slices_para ON slices(paragraph_id, ord);
CREATE TABLE IF NOT EXISTS packages(
  package_id TEXT PRIMARY KEY,
  label_id TEXT NOT NULL,
  created_at TEXT NOT NULL,
  manifest TEXT NOT NULL,
  manifest_hash TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_packages_label ON packages(label_id);
CREATE TABLE IF NOT EXISTS review_items(
  review_id TEXT PRIMARY KEY,
  label_id TEXT NOT NULL,
  reason TEXT NOT NULL,
  details TEXT NOT NULL,
  status TEXT NOT NULL,                        -- open / resolved
  resolution TEXT,                             -- stay / suppress / accept_new
  created_at TEXT NOT NULL,
  resolved_at TEXT
);
"""

LOCK = threading.RLock()


def new_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:12]}"


class ReviewNeeded(Exception):
    """迁移无法自动完成，需编辑审定。"""

    def __init__(self, reason, details=None):
        super().__init__(reason)
        self.reason = reason
        self.details = details or {}


def build(db_path: str) -> App:
    app = App("platform")

    def db():
        return connect(db_path)

    # ---------------- 基础读取 ----------------

    def get_archives(conn):
        return [rowdict(r) for r in
                conn.execute("SELECT * FROM archives ORDER BY archive_id").fetchall()]

    def segment_text(conn, aid, version, sid):
        r = conn.execute(
            "SELECT text FROM segments WHERE archive_id=? AND version=? AND segment_id=?",
            (aid, version, sid)).fetchone()
        return None if r is None else r["text"]

    def latest_version(conn, aid):
        r = conn.execute("SELECT latest_version AS v FROM archives WHERE archive_id=?",
                         (aid,)).fetchone()
        return r["v"] if r else 0

    # ---------------- 同步与授权应用 ----------------

    def apply_disclosures(conn, arch, full=False):
        """应用档案源公开决定。seq 单调递增；迟报的旧决定（seq<=已应用）一律跳过，
        因此旧版公开决定不会覆盖更新的授权/撤回。"""
        aid, base = arch["archive_id"], arch["base_url"]
        since = 0 if full else arch["last_disclosure_seq"]
        _, payload = http_json("GET", f"{base}/disclosures?since={since}")
        applied = skipped = 0
        last = arch["last_disclosure_seq"]
        for d in payload["decisions"]:
            seq = int(d["seq"])
            if seq <= last:
                skipped += 1
                continue
            conn.execute(
                "INSERT OR IGNORE INTO disclosures"
                "(archive_id,seq,segment_id,version,status,decided_at,applied_at)"
                " VALUES(?,?,?,?,?,?,?)",
                (aid, seq, d["segment_id"], d["version"], d["status"],
                 d["decided_at"], now_iso()))
            conn.execute(
                "INSERT INTO auth_state(archive_id,segment_id,status,seq) VALUES(?,?,?,?)"
                " ON CONFLICT(archive_id,segment_id) DO UPDATE SET"
                " status=excluded.status, seq=excluded.seq",
                (aid, d["segment_id"], d["status"], seq))
            last = seq
            applied += 1
        conn.execute("UPDATE archives SET last_disclosure_seq=? WHERE archive_id=?",
                     (last, aid))
        arch["last_disclosure_seq"] = last
        return {"applied": applied, "skipped_stale": skipped}

    def sync_archive(conn, arch, full=False):
        """拉取新版本、区间对应与公开决定。已知最新版只增不减（迟报旧版不覆盖）。"""
        aid, base = arch["archive_id"], arch["base_url"]
        _, st = http_json("GET", f"{base}/state")
        reported = int(st["latest_version"])
        latest = max(arch["latest_version"], reported)
        new_versions = []
        for v in range(arch["latest_version"] + 1, latest + 1):
            _, payload = http_json("GET", f"{base}/versions/{v}")
            for s in payload["segments"]:
                conn.execute(
                    "INSERT OR REPLACE INTO segments(archive_id,version,segment_id,ord,text)"
                    " VALUES(?,?,?,?,?)",
                    (aid, v, s["segment_id"], s["ord"], s["text"]))
            new_versions.append(v)
        for v in range(1, latest):
            row = conn.execute(
                "SELECT entries FROM corrections WHERE archive_id=? AND from_version=?"
                " AND to_version=?", (aid, v, v + 1)).fetchone()
            if row and row["entries"] is not None:
                continue
            try:
                _, payload = http_json("GET", f"{base}/corrections/{v}/{v + 1}")
                entries = json.dumps(payload["entries"], ensure_ascii=False)
            except HttpError as e:
                if e.status == 404:
                    entries = None
                else:
                    raise
            conn.execute(
                "INSERT OR REPLACE INTO corrections(archive_id,from_version,to_version,entries)"
                " VALUES(?,?,?,?)", (aid, v, v + 1, entries))
        conn.execute("UPDATE archives SET latest_version=? WHERE archive_id=?", (latest, aid))
        arch["latest_version"] = latest
        disc = apply_disclosures(conn, arch, full=full)
        return {"reported_latest": reported, "latest_version": latest,
                "new_versions": new_versions, **disc}

    def apply_all_pending(full=False):
        """公共请求服务前：先应用当前已获授权/撤回依据。档案源暂不可达时沿用已应用状态。"""
        with LOCK:
            conn = db()
            try:
                with conn:
                    for arch in get_archives(conn):
                        try:
                            apply_disclosures(conn, arch, full=full)
                        except Exception as e:  # noqa: BLE001
                            print(f"[platform] 应用 {arch['archive_id']} 公开决定失败"
                                  f"（沿用已应用依据）: {e}", flush=True)
            finally:
                conn.close()

    # ---------------- 可服务性（撤回执行核心） ----------------

    def label_status(conn, lid):
        row = conn.execute("SELECT * FROM labels WHERE label_id=?", (lid,)).fetchone()
        if not row:
            raise HttpError(404, "展签不存在")
        if row["editorial"] == "suppressed":
            return {"servable": False, "reason": "展签已被编辑下架"}
        refs = conn.execute(
            "SELECT DISTINCT s.archive_id, s.segment_id FROM slices s"
            " JOIN paragraphs p ON p.paragraph_id=s.paragraph_id WHERE p.label_id=?",
            (lid,)).fetchall()
        for r in refs:
            a = conn.execute(
                "SELECT status FROM auth_state WHERE archive_id=? AND segment_id=?",
                (r["archive_id"], r["segment_id"])).fetchone()
            st = a["status"] if a else None
            if st != "public":
                return {"servable": False,
                        "reason": f"引用段 {r['archive_id']}/{r['segment_id']} "
                                  f"授权状态: {st or '未授权'}"}
        return {"servable": True, "reason": ""}

    # ---------------- 跨版本迁移 ----------------

    def slice_step(conn, sl, to_version, force=False, alternative=None):
        """把切片沿 (sl.version → to_version) 的区间对应迁移一步，返回新切片列表。
        仅当对应唯一且保持原引文文字与顺序时成功；否则抛 ReviewNeeded。"""
        aid, v = sl["archive_id"], sl["version"]
        row = conn.execute(
            "SELECT entries FROM corrections WHERE archive_id=? AND from_version=?"
            " AND to_version=?", (aid, v, to_version)).fetchone()
        if row is None or row["entries"] is None:
            raise ReviewNeeded("缺少区间对应",
                               {"archive": aid, "from": v, "to": to_version})
        entries = [e for e in json.loads(row["entries"])
                   if e["old"]["segment"] == sl["segment_id"]]
        entries.sort(key=lambda e: (e["old"]["start"], e["old"]["end"]))
        for a, b in zip(entries, entries[1:]):
            if b["old"]["start"] < a["old"]["end"]:
                raise ReviewNeeded("多义对应：旧区间重叠",
                                   {"archive": aid, "segment": sl["segment_id"]})
        old_text = segment_text(conn, aid, v, sl["segment_id"])
        if old_text is None:
            raise ReviewNeeded("旧版本段落缺失",
                               {"archive": aid, "version": v, "segment": sl["segment_id"]})
        pieces = []  # (segment, start, end)，按顺序拼接即迁移后引文

        def emit_identity(a, b):
            nt = segment_text(conn, aid, to_version, sl["segment_id"])
            if nt is None:
                raise ReviewNeeded("目标版本缺少段落",
                                   {"segment": sl["segment_id"], "to": to_version})
            if nt[a:b] != old_text[a:b]:
                raise ReviewNeeded("正文改写且无区间对应",
                                   {"segment": sl["segment_id"], "range": [a, b]})
            pieces.append((sl["segment_id"], a, b))

        def emit_mapped(e, a, b):
            o = e["old"]
            old_frag = old_text[o["start"]:o["end"]]
            if e.get("alternatives"):
                if not force:
                    raise ReviewNeeded("多义对应：存在多个候选目标", {"entry": e})
                idx = 0 if alternative is None else int(alternative)
                if not (0 <= idx < len(e["alternatives"])):
                    raise ReviewNeeded("编辑指定的候选序号无效", {"alternative": idx})
                targets = e["alternatives"][idx]
            else:
                targets = e["new"]
            spans, concat = [], ""
            for n in targets:
                t = segment_text(conn, aid, to_version, n["segment"])
                if t is None:
                    raise ReviewNeeded("目标版本缺少段落",
                                       {"segment": n["segment"], "to": to_version})
                frag = t[n["start"]:n["end"]]
                spans.append((n, len(concat), len(concat) + len(frag)))
                concat += frag
            if concat != old_frag:
                # 正文改写：仅当编辑审定且引用完整覆盖该条目旧区间时，整体替换
                if not force:
                    raise ReviewNeeded("正文改写：对应两侧文字不一致",
                                       {"old": old_frag, "new": concat})
                if not (a == o["start"] and b == o["end"]):
                    raise ReviewNeeded("正文改写需整条替换：引用区间小于对应条目",
                                       {"entry": e})
                for n, _s0, _s1 in spans:
                    pieces.append((n["segment"], n["start"], n["end"]))
                return
            # 文字保持 ⇒ 字符偏移对齐，重新排版（拆/并）直接迁移
            ra, rb = a - o["start"], b - o["start"]
            for n, s0, s1 in spans:
                lo, hi = max(ra, s0), min(rb, s1)
                if lo < hi:
                    pieces.append((n["segment"], n["start"] + (lo - s0),
                                   n["start"] + (hi - s0)))

        pos, ei = sl["start"], 0
        s_end = sl["end"]
        while pos < s_end:
            while ei < len(entries) and entries[ei]["old"]["end"] <= pos:
                ei += 1
            if ei < len(entries) and entries[ei]["old"]["start"] <= pos:
                e = entries[ei]
                emit_mapped(e, pos, min(e["old"]["end"], s_end))
                pos = min(e["old"]["end"], s_end)
            else:
                nxt = entries[ei]["old"]["start"] if ei < len(entries) else s_end
                emit_identity(pos, min(nxt, s_end))
                pos = min(nxt, s_end)
        got = "".join(segment_text(conn, aid, to_version, s)[a:b] for s, a, b in pieces)
        if not force and got != sl["text"]:
            raise ReviewNeeded("迁移后文字或顺序不一致",
                               {"old": sl["text"], "new": got})
        out = []
        for s, a, b in pieces:
            t = segment_text(conn, aid, to_version, s)[a:b]
            out.append({"archive_id": aid, "version": to_version, "segment_id": s,
                        "start": a, "end": b, "role": sl["role"],
                        "text": t, "text_hash": hash_text(t)})
        return out

    def migrate_label(conn, lid, force=False, alternative=None):
        """把整条展签的所有切片逐步迁移到各档案源最新版（展签级原子）。"""
        paras = conn.execute(
            "SELECT * FROM paragraphs WHERE label_id=? ORDER BY ord", (lid,)).fetchall()
        plan = []
        changed = False
        for p in paras:
            rows = conn.execute(
                "SELECT * FROM slices WHERE paragraph_id=? ORDER BY ord",
                (p["paragraph_id"],)).fetchall()
            out = []
            for r in rows:
                sl = {"archive_id": r["archive_id"], "version": r["version"],
                      "segment_id": r["segment_id"], "start": r["char_start"],
                      "end": r["char_end"], "role": r["role"], "text": r["text"],
                      "text_hash": r["text_hash"]}
                cur = [sl]
                latest = latest_version(conn, sl["archive_id"])
                v = sl["version"]
                while v < latest:
                    nxt = []
                    for c in cur:
                        nxt.extend(slice_step(conn, c, v + 1,
                                              force=force, alternative=alternative))
                    cur, v = nxt, v + 1
                if (len(cur) != 1 or
                        any(cur[0][k] != sl[k] for k in ("version", "segment_id",
                                                         "start", "end"))):
                    changed = True
                out.extend(cur)
            plan.append((p["paragraph_id"], out))
        if not changed:
            return False
        for pid, slices in plan:
            conn.execute("DELETE FROM slices WHERE paragraph_id=?", (pid,))
            for i, s in enumerate(slices):
                conn.execute(
                    "INSERT INTO slices(slice_id,paragraph_id,ord,archive_id,version,"
                    "segment_id,char_start,char_end,role,text,text_hash)"
                    " VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                    (new_id("S"), pid, i, s["archive_id"], s["version"], s["segment_id"],
                     s["start"], s["end"], s["role"], s["text"], s["text_hash"]))
        conn.execute("UPDATE labels SET updated_at=? WHERE label_id=?", (now_iso(), lid))
        return True

    def ensure_review(conn, lid, reason, details):
        dup = conn.execute(
            "SELECT 1 FROM review_items WHERE label_id=? AND reason=?"
            " AND (status='open' OR resolution='stay')", (lid, reason)).fetchone()
        if dup:
            return None
        rid = new_id("R")
        conn.execute(
            "INSERT INTO review_items(review_id,label_id,reason,details,status,resolution,"
            "created_at,resolved_at) VALUES(?,?,?,?,'open',NULL,?,NULL)",
            (rid, lid, reason, json.dumps(details, ensure_ascii=False), now_iso()))
        return rid

    def auto_migrate(conn):
        report = {"migrated": [], "review": []}
        lids = [r["label_id"] for r in conn.execute(
            "SELECT label_id FROM labels WHERE editorial='active'").fetchall()]
        for lid in lids:
            try:
                if migrate_label(conn, lid):
                    report["migrated"].append(lid)
            except ReviewNeeded as e:
                rid = ensure_review(conn, lid, e.reason, e.details)
                report["review"].append({"label_id": lid, "reason": e.reason,
                                         "review_id": rid})
        return report

    # ---------------- 版本包 ----------------

    def build_manifest(conn, lid):
        label = conn.execute("SELECT * FROM labels WHERE label_id=?", (lid,)).fetchone()
        paras = conn.execute(
            "SELECT * FROM paragraphs WHERE label_id=? ORDER BY ord", (lid,)).fetchall()
        out_paras, sources, refs, exact = [], {}, {}, {}
        for p in paras:
            rows = conn.execute(
                "SELECT * FROM slices WHERE paragraph_id=? ORDER BY ord",
                (p["paragraph_id"],)).fetchall()
            slices_out, display_parts, attr_parts = [], [], []
            for i, s in enumerate(rows):
                aid, v, sid = s["archive_id"], s["version"], s["segment_id"]
                src = segment_text(conn, aid, v, sid)
                src_hash = hash_text(src)
                sources.setdefault(aid, {}).setdefault(str(v), {})[sid] = \
                    {"text": src, "sha256": src_hash}
                refs[(aid, sid)] = True
                exact.setdefault(aid, set()).add(v)
                slices_out.append({
                    "ord": i, "archive": aid, "version": v, "segment": sid,
                    "start": s["char_start"], "end": s["char_end"], "role": s["role"],
                    "text": s["text"], "text_hash": s["text_hash"],
                    "source_segment_hash": src_hash})
                (display_parts if s["role"] == "display" else attr_parts).append(s["text"])
            display = "".join(display_parts)
            attr = "".join(attr_parts)
            out_paras.append({"ord": p["ord"], "display_text": display,
                              "display_hash": hash_text(display),
                              "attribution_hash": hash_text(attr),
                              "slices": slices_out})
        basis = []
        for (aid, sid) in sorted(refs):
            d = conn.execute(
                "SELECT * FROM disclosures WHERE archive_id=? AND segment_id=?"
                " ORDER BY seq DESC LIMIT 1", (aid, sid)).fetchone()
            if not d or d["status"] != "public":
                raise HttpError(409, f"引用段 {aid}/{sid} 当前无公开授权，不能生成版本包")
            rec = {"archive": aid, "seq": d["seq"], "segment": sid,
                   "version": d["version"], "status": d["status"],
                   "decided_at": d["decided_at"]}
            rec["decision_hash"] = hash_obj(rec)
            basis.append(rec)
        pid = new_id("P")
        manifest = {
            "format": "exhibition-package/1",
            "package_id": pid,
            "label_id": lid,
            "title": label["title"],
            "created_at": now_iso(),
            "paragraphs": out_paras,                       # 段落明细
            "exact_versions": {a: sorted(vs) for a, vs in sorted(exact.items())},
            "sources": sources,                            # 来源段全文，供离线校验
            "authorization_basis": basis,                  # 发布时授权依据（证据）
        }
        return pid, manifest

    # ================= 路由 =================

    @app.route("GET", "/health")
    def health(h, body, q):
        return 200, {"ok": True, "service": "platform"}

    # ---------- 档案源注册与同步 ----------

    @app.route("POST", "/admin/archives")
    def add_archive(h, body, q):
        aid, base = body["archive_id"], body["base_url"].rstrip("/")
        with LOCK:
            conn = db()
            with conn:
                conn.execute(
                    "INSERT INTO archives(archive_id,base_url) VALUES(?,?)"
                    " ON CONFLICT(archive_id) DO UPDATE SET base_url=excluded.base_url",
                    (aid, base))
            conn.close()
        return 201, {"archive_id": aid, "base_url": base}

    @app.route("POST", "/admin/sync")
    def admin_sync(h, body, q):
        full = q.get("full") == "1"
        report = {"archives": {}, "migration": None}
        with LOCK:
            conn = db()
            with conn:
                for arch in get_archives(conn):
                    try:
                        report["archives"][arch["archive_id"]] = \
                            sync_archive(conn, arch, full=full)
                    except Exception as e:  # noqa: BLE001
                        report["archives"][arch["archive_id"]] = {"error": str(e)}
                report["migration"] = auto_migrate(conn)
            conn.close()
        return 200, report

    # ---------- 展签作者 ----------

    @app.route("POST", "/labels")
    def create_label(h, body, q):
        title = (body or {}).get("title")
        paras = (body or {}).get("paragraphs")
        if not title or not isinstance(paras, list) or not paras:
            raise HttpError(400, "需要 title 与非空 paragraphs")
        with LOCK:
            conn = db()
            try:
                with conn:
                    for pi, p in enumerate(paras):
                        for si, s in enumerate(p.get("slices") or []):
                            for k in ("archive", "version", "segment", "start", "end"):
                                if k not in s:
                                    raise HttpError(
                                        400, f"第{pi}段第{si}片缺少字段 {k}")
                    aids = {s["archive"] for p in paras for s in p.get("slices") or []}
                    archs = {a["archive_id"]: a for a in get_archives(conn)}
                    for aid in aids:
                        if aid not in archs:
                            raise HttpError(400, f"未知档案源: {aid}")
                        sync_archive(conn, archs[aid])  # 先取得最新版本与授权依据
                    lid = new_id("L")
                    conn.execute(
                        "INSERT INTO labels(label_id,title,editorial,created_at,updated_at)"
                        " VALUES(?,?,'active',?,?)", (lid, title, now_iso(), now_iso()))
                    for pi, p in enumerate(paras):
                        slices = p.get("slices") or []
                        if not slices:
                            raise HttpError(400, f"第{pi}段无切片")
                        pid = new_id("PG")
                        conn.execute(
                            "INSERT INTO paragraphs(paragraph_id,label_id,ord)"
                            " VALUES(?,?,?)", (pid, lid, pi))
                        for si, s in enumerate(slices):
                            role = s.get("role", "display")
                            if role not in ("display", "attribution"):
                                raise HttpError(400, "role 须为 display 或 attribution")
                            aid, v, sid = s["archive"], int(s["version"]), s["segment"]
                            a, b = int(s["start"]), int(s["end"])
                            text = segment_text(conn, aid, v, sid)
                            if text is None:
                                raise HttpError(400, f"段落不存在: {aid} v{v} {sid}")
                            if not (0 <= a < b <= len(text)):
                                raise HttpError(
                                    400, f"字符区间越界: {aid} v{v} {sid} "
                                         f"[{a},{b})，段长 {len(text)}")
                            auth = conn.execute(
                                "SELECT status FROM auth_state WHERE archive_id=?"
                                " AND segment_id=?", (aid, sid)).fetchone()
                            if not auth or auth["status"] != "public":
                                raise HttpError(409, f"段落未获公开授权: {aid}/{sid}")
                            frag = text[a:b]
                            conn.execute(
                                "INSERT INTO slices(slice_id,paragraph_id,ord,archive_id,"
                                "version,segment_id,char_start,char_end,role,text,text_hash)"
                                " VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                                (new_id("S"), pid, si, aid, v, sid, a, b, role,
                                 frag, hash_text(frag)))
            finally:
                conn.close()
        return 201, {"label_id": lid, "title": title}

    @app.route("POST", r"/labels/(?P<lid>[^/]+)/packages")
    def gen_package(h, body, q, lid):
        apply_all_pending()  # 先应用撤回依据
        with LOCK:
            conn = db()
            try:
                with conn:
                    st = label_status(conn, lid)
                    if not st["servable"]:
                        raise HttpError(409, "展签当前不可公开服务：" + st["reason"])
                    pid, manifest = build_manifest(conn, lid)
                    mh = hash_obj(manifest)
                    conn.execute(
                        "INSERT INTO packages(package_id,label_id,created_at,manifest,"
                        "manifest_hash) VALUES(?,?,?,?,?)",
                        (pid, lid, manifest["created_at"],
                         json.dumps(manifest, ensure_ascii=False), mh))
            finally:
                conn.close()
        return 201, {"package_id": pid, "manifest_hash": mh, "url": f"/packages/{pid}"}

    # ---------- 公共端点（服务前先应用撤回依据） ----------

    @app.route("GET", "/public/labels")
    def public_labels(h, body, q):
        apply_all_pending()
        with LOCK:
            conn = db()
            out = []
            for r in conn.execute(
                    "SELECT label_id, title FROM labels ORDER BY created_at").fetchall():
                st = label_status(conn, r["label_id"])
                if st["servable"]:
                    out.append({"label_id": r["label_id"], "title": r["title"],
                                "url": f"/public/labels/{r['label_id']}"})
            conn.close()
        return 200, {"labels": out}

    @app.route("GET", r"/public/labels/(?P<lid>[^/]+)")
    def public_label_detail(h, body, q, lid):
        apply_all_pending()
        with LOCK:
            conn = db()
            st = label_status(conn, lid)
            if not st["servable"]:
                conn.close()
                raise HttpError(410, "展签已停止公开服务：" + st["reason"])
            label = conn.execute("SELECT * FROM labels WHERE label_id=?", (lid,)).fetchone()
            paras = []
            for p in conn.execute(
                    "SELECT * FROM paragraphs WHERE label_id=? ORDER BY ord",
                    (lid,)).fetchall():
                rows = conn.execute(
                    "SELECT * FROM slices WHERE paragraph_id=? ORDER BY ord",
                    (p["paragraph_id"],)).fetchall()
                display = "".join(s["text"] for s in rows if s["role"] == "display")
                refs = [{"archive": s["archive_id"], "version": s["version"],
                         "segment": s["segment_id"], "start": s["char_start"],
                         "end": s["char_end"], "role": s["role"],
                         "text_hash": s["text_hash"]} for s in rows]
                paras.append({"ord": p["ord"], "display_text": display,
                              "references": refs})
            exact = {}
            for p in paras:
                for r in p["references"]:
                    exact.setdefault(r["archive"], set()).add(r["version"])
            conn.close()
        return 200, {"label_id": lid, "title": label["title"], "paragraphs": paras,
                     "exact_versions": {a: sorted(v) for a, v in exact.items()}}

    @app.route("GET", r"/public/labels/(?P<lid>[^/]+)/packages")
    def public_label_packages(h, body, q, lid):
        apply_all_pending()
        with LOCK:
            conn = db()
            st = label_status(conn, lid)
            if not st["servable"]:
                conn.close()
                raise HttpError(410, "展签已停止公开服务：" + st["reason"])
            rows = conn.execute(
                "SELECT package_id, created_at, manifest_hash FROM packages"
                " WHERE label_id=? ORDER BY created_at", (lid,)).fetchall()
            conn.close()
        return 200, {"label_id": lid, "packages": [
            {"package_id": r["package_id"], "created_at": r["created_at"],
             "manifest_hash": r["manifest_hash"],
             "url": f"/packages/{r['package_id']}"} for r in rows]}

    def serve_package(pid):
        apply_all_pending()
        with LOCK:
            conn = db()
            row = conn.execute("SELECT * FROM packages WHERE package_id=?",
                               (pid,)).fetchone()
            if not row:
                conn.close()
                raise HttpError(404, "版本包不存在")
            st = label_status(conn, row["label_id"])
            if not st["servable"]:
                conn.close()
                raise HttpError(410, "版本包已停止公开服务：" + st["reason"])
            payload = {"manifest": json.loads(row["manifest"]),
                       "manifest_hash": row["manifest_hash"]}
            conn.close()
        return 200, payload

    @app.route("GET", r"/packages/(?P<pid>[^/]+)")
    def get_package(h, body, q, pid):
        return serve_package(pid)

    @app.route("GET", r"/packages/(?P<pid>[^/]+)/file")
    def get_package_file(h, body, q, pid):
        return serve_package(pid)

    # ---------- 编辑端 ----------

    @app.route("GET", "/admin/labels")
    def admin_labels(h, body, q):
        apply_all_pending()
        with LOCK:
            conn = db()
            out = []
            for r in conn.execute("SELECT * FROM labels ORDER BY created_at").fetchall():
                st = label_status(conn, r["label_id"])
                vers = conn.execute(
                    "SELECT DISTINCT s.archive_id, s.version FROM slices s"
                    " JOIN paragraphs p ON p.paragraph_id=s.paragraph_id"
                    " WHERE p.label_id=? ORDER BY s.archive_id, s.version",
                    (r["label_id"],)).fetchall()
                out.append({"label_id": r["label_id"], "title": r["title"],
                            "editorial": r["editorial"], "servable": st["servable"],
                            "reason": st["reason"],
                            "references": [{"archive": x["archive_id"],
                                            "version": x["version"]} for x in vers]})
            conn.close()
        return 200, {"labels": out}

    @app.route("GET", "/admin/review")
    def admin_review(h, body, q):
        with LOCK:
            conn = db()
            rows = conn.execute(
                "SELECT * FROM review_items WHERE status='open'"
                " ORDER BY created_at").fetchall()
            out = [{"review_id": r["review_id"], "label_id": r["label_id"],
                    "reason": r["reason"], "details": json.loads(r["details"]),
                    "created_at": r["created_at"]} for r in rows]
            conn.close()
        return 200, {"open": out}

    @app.route("POST", r"/admin/review/(?P<rid>[^/]+)/resolve")
    def admin_resolve(h, body, q, rid):
        action = (body or {}).get("action")
        alternative = (body or {}).get("alternative")
        with LOCK:
            conn = db()
            try:
                with conn:
                    item = conn.execute(
                        "SELECT * FROM review_items WHERE review_id=?", (rid,)).fetchone()
                    if not item:
                        raise HttpError(404, "审定项不存在")
                    if item["status"] != "open":
                        raise HttpError(409, "审定项已处理")
                    lid = item["label_id"]
                    if action == "stay":
                        resolution = "stay"          # 维持旧版引用
                    elif action == "suppress":
                        conn.execute(
                            "UPDATE labels SET editorial='suppressed', updated_at=?"
                            " WHERE label_id=?", (now_iso(), lid))
                        resolution = "suppress"
                    elif action == "accept_new":
                        try:
                            migrate_label(conn, lid, force=True,
                                          alternative=alternative)
                        except ReviewNeeded as e:
                            raise HttpError(
                                409, f"仍无法迁移: {e.reason} "
                                     f"{json.dumps(e.details, ensure_ascii=False)}")
                        resolution = "accept_new"
                    else:
                        raise HttpError(400, "action 须为 stay / suppress / accept_new")
                    conn.execute(
                        "UPDATE review_items SET status='resolved', resolution=?,"
                        " resolved_at=? WHERE review_id=?",
                        (resolution, now_iso(), rid))
            finally:
                conn.close()
        return 200, {"review_id": rid, "resolution": resolution}

    @app.route("GET", r"/admin/packages/(?P<pid>[^/]+)")
    def admin_package(h, body, q, pid):
        """编辑端证据查看：即使已撤回也可查看，但 public 字段标明当前不视为公开。"""
        apply_all_pending()
        with LOCK:
            conn = db()
            row = conn.execute("SELECT * FROM packages WHERE package_id=?",
                               (pid,)).fetchone()
            if not row:
                conn.close()
                raise HttpError(404, "版本包不存在")
            st = label_status(conn, row["label_id"])
            payload = {"package_id": pid, "label_id": row["label_id"],
                       "public": st["servable"],
                       "note": "编辑端证据查看；public 为当前公开状态",
                       "reason": st["reason"],
                       "manifest": json.loads(row["manifest"]),
                       "manifest_hash": row["manifest_hash"]}
            conn.close()
        return 200, payload

    @app.route("GET", "/admin/auth")
    def admin_auth(h, body, q):
        apply_all_pending()
        with LOCK:
            conn = db()
            rows = conn.execute(
                "SELECT * FROM auth_state ORDER BY archive_id, segment_id").fetchall()
            conn.close()
        return 200, {"auth": [rowdict(r) for r in rows]}

    return app


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--db", required=True, help="SQLite 文件路径")
    ap.add_argument("--archive", action="append", default=[],
                    help="aid=base_url，可重复；重启时可省略（档案源已入库）")
    args = ap.parse_args()
    os.makedirs(os.path.dirname(os.path.abspath(args.db)), exist_ok=True)
    conn = connect(args.db)
    conn.executescript(SCHEMA)
    for spec in args.archive:
        aid, _, base = spec.partition("=")
        if not aid or not base:
            raise SystemExit(f"--archive 格式应为 aid=base_url，收到: {spec}")
        conn.execute(
            "INSERT INTO archives(archive_id,base_url) VALUES(?,?)"
            " ON CONFLICT(archive_id) DO UPDATE SET base_url=excluded.base_url",
            (aid, base.rstrip("/")))
    conn.commit()
    conn.close()
    build(args.db).serve(args.port)


if __name__ == "__main__":
    main()
