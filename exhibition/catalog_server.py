#!/usr/bin/env python3
"""图录订单与装订作业后端（联展纸质图录交付）。

在现有 Python 标准库 + SQLite HTTP 后端（common.py 的 App 微框架）上新增：
  * 图录版式登记——引用联展平台已有的展签包号（packages.package_id），
    登记每本需要的印件规格（每种各一张）；不同版式可共用同一规格；
  * 印件入库——按批号 + 规格 + 张数入库，批号是隔离与追溯的最小单位；
  * 订单受理——申报本数与可接受版式，整单同一版式；按接单 seq 先后贪心
    保住能同时配齐的整单；新单只有在保住当前可配齐旧单的同时自身可配齐
    才受理，否则 409（订单不落库）；
  * 版式改排——首张工单发料前可在可接受版式内改选；发料后版式永久固定；
  * 工单发料——一单同时至多一张未结工单；从在库良品按批次发料，可一次
    配齐尚欠本数的全部或一部分；发出料由工单独占；发料前后做整单保住
    校验，会使当前可配齐旧单掉出配齐集的发料一律 409 回滚；
  * 结单——逐本登记唯一书号与各规格实际用掉的批号，同时报剩料退回与
    废料；按 (工单,规格,批号) 强制 发出 = 用掉 + 退回 + 废料；如实记录
    低产量；
  * 批次永久隔离——未用该批料（含工单内、已退回）立即不算良品；已装订
    成书按实际用料判定：未交付的转瑕疵不可交付、缺本回原单重制；已交付
    的进召回清单并保留交付记录；隔离后仍可按实结单；
  * 交付——整单合格成书凑齐（== 申报本数）才能一次交付；书号可查实际
    用料与当前状态；批号可反查受影响书号与召回清单。

并发与重试：所有写操作在进程内全局 LOCK + 单个 SQLite 事务中完成，
并发办理等价于某个逐笔顺序；每个写请求可带 idem_key（body 字段或
X-Idempotency-Key 头），同编号同内容重放只生效一次并返回原响应，
同编号异内容 409；幂等记录随事务落库，进程重启后仍可接着办理。

用法:
  python3 catalog_server.py --port 9300 --db /data/catalog.sqlite \
      --platform-db /data/platform.sqlite          # 直接读平台库核验展签包号
  # 或 --platform-url http://127.0.0.1:9200 经 HTTP 核验
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import threading

from common import (App, HttpError, canon, connect, hash_obj, http_json,
                    now_iso, rowdict)

SCHEMA = """
CREATE TABLE IF NOT EXISTS cat_specs(
  spec_id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  note TEXT NOT NULL DEFAULT '',
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS cat_layouts(
  layout_id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  package_id TEXT NOT NULL,
  package_hash TEXT,
  package_verified INTEGER NOT NULL DEFAULT 0,
  package_source TEXT NOT NULL DEFAULT '',
  note TEXT NOT NULL DEFAULT '',
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS cat_layout_specs(
  layout_id TEXT NOT NULL,
  spec_id TEXT NOT NULL,
  qty INTEGER NOT NULL DEFAULT 1,
  ord INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY(layout_id, spec_id)
);
CREATE TABLE IF NOT EXISTS cat_batches(
  batch_id TEXT PRIMARY KEY,
  spec_id TEXT NOT NULL,
  received_qty INTEGER NOT NULL DEFAULT 0,
  status TEXT NOT NULL DEFAULT 'good',          -- good / quarantined（永久）
  quarantine_reason TEXT,
  quarantined_at TEXT,
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS cat_stock_ins(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  batch_id TEXT NOT NULL,
  spec_id TEXT NOT NULL,
  qty INTEGER NOT NULL,
  idem_key TEXT,
  created_at TEXT NOT NULL
);
-- 材料流水：入库 +q；发料 -q（自由库存→工单占用）；结单退料 +q。
-- 用掉/废料在发料时已从自由库存扣减，结单只做去向核对，不再动流水。
CREATE TABLE IF NOT EXISTS cat_ledger(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  batch_id TEXT NOT NULL,
  spec_id TEXT NOT NULL,
  delta INTEGER NOT NULL,
  reason TEXT NOT NULL,                          -- inbound / issue / return
  ref TEXT,
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS cat_orders(
  order_id TEXT PRIMARY KEY,
  seq INTEGER NOT NULL UNIQUE,                  -- 接单先后（受理顺序）
  title TEXT NOT NULL DEFAULT '',
  copies INTEGER NOT NULL,
  current_layout_id TEXT NOT NULL,
  locked_layout_id TEXT,                        -- 首张料发出后固定
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS cat_order_layouts(
  order_id TEXT NOT NULL,
  layout_id TEXT NOT NULL,
  ord INTEGER NOT NULL,
  PRIMARY KEY(order_id, layout_id)
);
CREATE TABLE IF NOT EXISTS cat_jobs(
  job_id TEXT PRIMARY KEY,
  order_id TEXT NOT NULL,
  layout_id TEXT NOT NULL,                      -- 开工时版式快照
  status TEXT NOT NULL,                          -- open / closed
  created_at TEXT NOT NULL,
  closed_at TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_cat_jobs_open
  ON cat_jobs(order_id) WHERE status='open';
CREATE INDEX IF NOT EXISTS idx_cat_jobs_order ON cat_jobs(order_id);
CREATE TABLE IF NOT EXISTS cat_job_issues(
  issue_id TEXT PRIMARY KEY,
  job_id TEXT NOT NULL,
  order_id TEXT NOT NULL,
  batch_id TEXT NOT NULL,
  spec_id TEXT NOT NULL,
  qty INTEGER NOT NULL,
  idem_key TEXT,
  created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_cat_issues_job ON cat_job_issues(job_id);
CREATE INDEX IF NOT EXISTS idx_cat_issues_batch ON cat_job_issues(batch_id);
CREATE TABLE IF NOT EXISTS cat_books(
  serial TEXT PRIMARY KEY,                      -- 每本成书唯一编号
  order_id TEXT NOT NULL,
  job_id TEXT NOT NULL,
  status TEXT NOT NULL,                         -- good / bad / delivered / recall
  produced_at TEXT NOT NULL,
  closed_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_cat_books_order ON cat_books(order_id);
CREATE INDEX IF NOT EXISTS idx_cat_books_status ON cat_books(status);
CREATE TABLE IF NOT EXISTS cat_book_materials(
  serial TEXT NOT NULL,
  spec_id TEXT NOT NULL,
  batch_id TEXT NOT NULL,
  qty INTEGER NOT NULL DEFAULT 1,
  PRIMARY KEY(serial, spec_id)
);
CREATE INDEX IF NOT EXISTS idx_cat_book_mat_batch ON cat_book_materials(batch_id);
CREATE TABLE IF NOT EXISTS cat_book_events(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  serial TEXT NOT NULL,
  event TEXT NOT NULL,                          -- produced / defective / recall / delivered
  detail TEXT NOT NULL DEFAULT '',
  created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_cat_book_events_serial ON cat_book_events(serial);
CREATE TABLE IF NOT EXISTS cat_job_returns(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  job_id TEXT NOT NULL,
  spec_id TEXT NOT NULL,
  batch_id TEXT NOT NULL,
  qty INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS cat_job_waste(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  job_id TEXT NOT NULL,
  spec_id TEXT NOT NULL,
  batch_id TEXT NOT NULL,
  qty INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS cat_deliveries(
  delivery_id TEXT PRIMARY KEY,
  order_id TEXT NOT NULL UNIQUE,
  serials TEXT NOT NULL,                        -- JSON array
  note TEXT NOT NULL DEFAULT '',
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS cat_quarantine_events(
  qid TEXT PRIMARY KEY,
  batch_id TEXT NOT NULL,
  reason TEXT NOT NULL DEFAULT '',
  summary TEXT NOT NULL,                        -- JSON 影响快照
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS cat_idem(
  idem_key TEXT PRIMARY KEY,
  method TEXT NOT NULL,
  path TEXT NOT NULL,
  request_hash TEXT NOT NULL,
  status INTEGER NOT NULL,
  response TEXT NOT NULL,
  created_at TEXT NOT NULL
);
"""

LOCK = threading.RLock()


def new_id(prefix: str) -> str:
    import uuid
    return f"{prefix}-{uuid.uuid4().hex[:12]}"


# ---------------------------------------------------------------------------
# 纯计算：当前供货能力与贪心配料规划
# ---------------------------------------------------------------------------

def layout_requirements(conn, layout_id: str):
    """返回版式每本所需规格 [(spec_id, qty, ord)]，按登记顺序。"""
    rows = conn.execute(
        "SELECT ls.spec_id, ls.qty, ls.ord, s.name AS spec_name"
        " FROM cat_layout_specs ls JOIN cat_specs s ON s.spec_id=ls.spec_id"
        " WHERE ls.layout_id=? ORDER BY ls.ord, ls.spec_id",
        (layout_id,)).fetchall()
    return [{"spec_id": r["spec_id"], "qty": int(r["qty"]),
             "ord": r["ord"], "spec_name": r["spec_name"]} for r in rows]


def ledger_free(conn) -> dict:
    """每个批号当前自由库存（流水代数和；发料为负、退料为正）。"""
    out = {}
    for r in conn.execute(
            "SELECT batch_id, SUM(delta) AS q FROM cat_ledger GROUP BY batch_id"):
        out[r["batch_id"]] = int(r["q"])
    return out


def order_good_books(conn, oid: str) -> int:
    return int(conn.execute(
        "SELECT COUNT(*) AS c FROM cat_books WHERE order_id=? AND status='good'",
        (oid,)).fetchone()["c"])


def open_job(conn, oid: str):
    return conn.execute(
        "SELECT * FROM cat_jobs WHERE order_id=? AND status='open'",
        (oid,)).fetchone()


def plan_all(conn) -> dict:
    """按接单 seq 先后的贪心整单配齐规划。

    资源 = 在库良品自由库存（流水余额且批次未隔离）+ 未结工单所持良品
    （工单独占，只服务本单）+ 已合格成书。已交付订单不再占用规划。
    对每张订单使用其当前版式（发料后锁定），按批号确定性顺序（入库时间、
    批号）贪心取料；前序订单的虚拟配料从资源池扣减，体现接单先后保住。
    返回 {order_id: plan}。同一状态若有多解，本函数只给出其中一套。
    """
    batches = {r["batch_id"]: rowdict(r) for r in
               conn.execute("SELECT * FROM cat_batches").fetchall()}
    pool = {bid: q for bid, q in ledger_free(conn).items()}
    orders = conn.execute(
        "SELECT * FROM cat_orders ORDER BY seq").fetchall()
    plans = {}
    for o in orders:
        oid = o["order_id"]
        delivery = conn.execute(
            "SELECT * FROM cat_deliveries WHERE order_id=?", (oid,)).fetchone()
        base = {
            "order_id": oid, "seq": o["seq"], "title": o["title"],
            "copies": o["copies"],
            "acceptable_layout_ids": [r["layout_id"] for r in conn.execute(
                "SELECT layout_id FROM cat_order_layouts WHERE order_id=?"
                " ORDER BY ord", (oid,))],
            "current_layout_id": o["current_layout_id"],
            "locked": bool(o["locked_layout_id"]),
        }
        if delivery:
            serials = json.loads(delivery["serials"])
            plans[oid] = {**base, "phase": "delivered", "securable": True,
                          "owed_copies": 0, "good_books": 0,
                          "delivered_books": len(serials),
                          "defective_books": 0, "recall_books": 0,
                          "open_job_id": None,
                          "held_assemblable_copies": 0,
                          "stock_copies_needed": 0,
                          "arrangement": [], "shortfalls": [],
                          "reason": "订单已一次交付"}
            continue

        good = order_good_books(conn, oid)
        bad = int(conn.execute(
            "SELECT COUNT(*) AS c FROM cat_books WHERE order_id=? AND status='bad'",
            (oid,)).fetchone()["c"])
        recall = int(conn.execute(
            "SELECT COUNT(*) AS c FROM cat_books WHERE order_id=? AND status='recall'",
            (oid,)).fetchone()["c"])
        owed = max(0, int(o["copies"]) - good)
        job = open_job(conn, oid)
        open_jid = job["job_id"] if job else None

        reqs = layout_requirements(conn, o["current_layout_id"])
        # 未结工单所持【良品】（隔离批次内的料不算良品），按规格汇总
        held_by_spec = {r["spec_id"]: 0 for r in reqs}
        held_detail = []
        if job:
            rows = conn.execute(
                "SELECT i.spec_id, i.batch_id, SUM(i.qty) AS q"
                " FROM cat_job_issues i JOIN cat_batches b ON b.batch_id=i.batch_id"
                " WHERE i.job_id=? AND b.status='good'"
                " GROUP BY i.spec_id, i.batch_id ORDER BY i.spec_id, i.batch_id",
                (job["job_id"],)).fetchall()
            for r in rows:
                held_by_spec[r["spec_id"]] = held_by_spec.get(r["spec_id"], 0) + int(r["q"])
                held_detail.append({"spec_id": r["spec_id"],
                                    "batch_id": r["batch_id"], "qty": int(r["q"])})
        # 先扣已合格成书，再扣工单所持良品能完整装成的本数（瓶颈规格）
        k_held = 0
        if owed > 0 and reqs:
            k_held = min(held_by_spec.get(r["spec_id"], 0) // int(r["qty"])
                         for r in reqs)
            k_held = min(k_held, owed)
        stock_copies = max(0, owed - k_held)

        need_qty = {r["spec_id"]: stock_copies * int(r["qty"]) for r in reqs}
        arrangement, shortfalls = [], []
        for r in reqs:
            sid, qper = r["spec_id"], int(r["qty"])
            remain = need_qty[sid]
            if remain <= 0:
                continue
            cands = [b for b in batches.values()
                     if b["spec_id"] == sid and b["status"] == "good"
                     and pool.get(b["batch_id"], 0) > 0]
            cands.sort(key=lambda b: (b["created_at"], b["batch_id"]))
            for b in cands:
                if remain <= 0:
                    break
                take = min(remain, pool.get(b["batch_id"], 0))
                if take <= 0:
                    continue
                arrangement.append({"spec_id": sid, "spec_name": r["spec_name"],
                                    "batch_id": b["batch_id"],
                                    "batch_status": "good", "qty": take})
                pool[b["batch_id"]] = pool.get(b["batch_id"], 0) - take
                remain -= take
            if remain > 0:
                avail = sum(pool.get(b["batch_id"], 0) for b in batches.values()
                            if b["spec_id"] == sid and b["status"] == "good")
                shortfalls.append({"spec_id": sid, "spec_name": r["spec_name"],
                                   "need_qty": need_qty[sid],
                                   "available_free_qty": avail,
                                   "missing_qty": remain})
        securable = not shortfalls and owed >= 0 and bool(reqs)
        if owed == 0:
            phase = "ready"
            reason = "合格成书已凑齐整单，可一次交付"
        elif job:
            phase = "binding" if securable else "waiting"
            reason = ("未结工单已持料，剩余配料可配齐" if securable
                      else "未结工单持料之外仍缺良品印件")
        elif securable:
            phase = "planned"
            reason = "当前库存可按所列配料安排配齐"
        else:
            phase = "waiting"
            reason = "当前良品库存不足以按当前版式配齐，显示待补；可在发料前改排可接受版式"
        plans[oid] = {**base, "phase": phase, "securable": securable,
                      "reason": reason, "owed_copies": owed,
                      "good_books": good, "delivered_books": 0,
                      "defective_books": bad, "recall_books": recall,
                      "open_job_id": open_jid,
                      "held_by_spec": held_by_spec,
                      "held_detail": held_detail,
                      "held_assemblable_copies": k_held,
                      "stock_copies_needed": stock_copies,
                      "arrangement": arrangement, "shortfalls": shortfalls}
    return plans


def secured_set(plans: dict) -> set:
    return {oid for oid, p in plans.items() if p["securable"]}


# ---------------------------------------------------------------------------
# 服务装配
# ---------------------------------------------------------------------------

def build(db_path: str, platform_db: str | None = None,
          platform_url: str | None = None) -> App:
    app = App("catalog")

    def db():
        return connect(db_path)

    # ---------- 展签包号核验（引用现有联展平台产物） ----------

    def verify_package(pid: str) -> dict:
        if not pid or not isinstance(pid, str):
            raise HttpError(400, "layout.package_id 必须是非空字符串（已有展签包号）")
        if platform_db:
            path = os.path.abspath(platform_db)
            if not os.path.exists(path):
                raise HttpError(503, f"平台数据库不存在，无法核验展签包: {path}")
            pconn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=10)
            try:
                r = pconn.execute(
                    "SELECT package_id, manifest_hash FROM packages WHERE package_id=?",
                    (pid,)).fetchone()
            finally:
                pconn.close()
            if not r:
                raise HttpError(404, f"展签包号在联展平台库中不存在: {pid}")
            return {"verified": True, "package_hash": r[1],
                    "source": "platform-db"}
        if platform_url:
            try:
                st, payload = http_json(
                    "GET", f"{platform_url.rstrip('/')}/packages/{pid}", timeout=8)
            except HttpError as e:
                if e.status == 404:
                    raise HttpError(404, f"展签包号在联展平台不存在: {pid}")
                raise HttpError(502, f"核验展签包失败: {e.message}")
            if st != 200 or not payload:
                raise HttpError(404, f"展签包号在联展平台不存在: {pid}")
            return {"verified": True,
                    "package_hash": payload.get("manifest_hash"),
                    "source": "platform-url"}
        # 未配置平台来源：不阻断本地登记，但明确标注未核验
        return {"verified": False, "package_hash": None, "source": "none"}

    # ---------- 写操作统一入口：全局锁 + 单事务 + 幂等 ----------

    def mutate(h, body, q, fn):
        """fn(conn) -> (status, obj)。幂等键来自 body.idem_key 或请求头。"""
        body = body if isinstance(body, dict) else {}
        key = (body.get("idem_key")
               or h.headers.get("Idempotency-Key")
               or h.headers.get("X-Idempotency-Key"))
        key = str(key) if key else None
        path = h.path.split("?", 1)[0]
        fp = hash_obj({"method": h.command, "path": path, "body": body})
        with LOCK:
            conn = db()
            try:
                with conn:
                    if key:
                        row = conn.execute(
                            "SELECT status,response,request_hash FROM cat_idem"
                            " WHERE idem_key=?", (key,)).fetchone()
                        if row:
                            if row["request_hash"] != fp:
                                raise HttpError(
                                    409, f"幂等编号 {key} 已以不同内容提交，拒绝同号异内容")
                            return int(row["status"]), json.loads(row["response"])
                    status, obj = fn(conn)
                    if key:
                        conn.execute(
                            "INSERT INTO cat_idem(idem_key,method,path,request_hash,"
                            "status,response,created_at) VALUES(?,?,?,?,?,?,?)",
                            (key, h.command, path, fp, status,
                             json.dumps(obj, ensure_ascii=False), now_iso()))
                    return status, obj
            finally:
                conn.close()

    # ---------- 读取装配 ----------

    def spec_out(conn, r) -> dict:
        d = rowdict(r)
        d["free_good_qty"] = conn.execute(
            "SELECT COALESCE(SUM(l.delta),0) AS q FROM cat_ledger l"
            " JOIN cat_batches b ON b.batch_id=l.batch_id"
            " WHERE l.spec_id=? AND b.status='good'", (r["spec_id"],)).fetchone()["q"]
        return d

    def layout_out(conn, lid: str) -> dict:
        row = conn.execute("SELECT * FROM cat_layouts WHERE layout_id=?",
                           (lid,)).fetchone()
        if not row:
            raise HttpError(404, "版式不存在")
        d = rowdict(row)
        d["specs"] = layout_requirements(conn, lid)
        return d

    def book_out(conn, serial: str) -> dict:
        b = conn.execute("SELECT * FROM cat_books WHERE serial=?",
                         (serial,)).fetchone()
        if not b:
            raise HttpError(404, f"书号不存在: {serial}")
        mats = []
        for m in conn.execute(
                "SELECT m.spec_id, m.batch_id, m.qty, s.name AS spec_name,"
                " b.status AS batch_status, b.quarantine_reason"
                " FROM cat_book_materials m"
                " JOIN cat_specs s ON s.spec_id=m.spec_id"
                " JOIN cat_batches b ON b.batch_id=m.batch_id"
                " WHERE m.serial=? ORDER BY m.spec_id", (serial,)).fetchall():
            mats.append(rowdict(m))
        events = [rowdict(e) for e in conn.execute(
            "SELECT event,detail,created_at FROM cat_book_events"
            " WHERE serial=? ORDER BY id", (serial,)).fetchall()]
        order = conn.execute("SELECT order_id,title,copies FROM cat_orders"
                             " WHERE order_id=?", (b["order_id"],)).fetchone()
        delivery = conn.execute(
            "SELECT * FROM cat_deliveries WHERE order_id=?",
            (b["order_id"],)).fetchone()
        d = rowdict(b)
        d["materials"] = mats
        d["events"] = events
        d["order"] = rowdict(order) if order else None
        d["delivery"] = {
            "delivery_id": delivery["delivery_id"],
            "created_at": delivery["created_at"],
            "note": delivery["note"]} if delivery else None
        return d

    def job_out(conn, jid: str) -> dict:
        j = conn.execute("SELECT * FROM cat_jobs WHERE job_id=?", (jid,)).fetchone()
        if not j:
            raise HttpError(404, "工单不存在")
        d = rowdict(j)
        d["issued"] = [rowdict(r) for r in conn.execute(
            "SELECT issue_id,batch_id,spec_id,qty,created_at"
            " FROM cat_job_issues WHERE job_id=? ORDER BY rowid", (jid,)).fetchall()]
        d["returns"] = [rowdict(r) for r in conn.execute(
            "SELECT spec_id,batch_id,qty FROM cat_job_returns"
            " WHERE job_id=? ORDER BY id", (jid,)).fetchall()]
        d["waste"] = [rowdict(r) for r in conn.execute(
            "SELECT spec_id,batch_id,qty FROM cat_job_waste"
            " WHERE job_id=? ORDER BY id", (jid,)).fetchall()]
        d["books"] = [book_out(conn, r["serial"]) for r in conn.execute(
            "SELECT serial FROM cat_books WHERE job_id=? ORDER BY serial",
            (jid,)).fetchall()]
        return d

    def order_detail(conn, oid: str, plans: dict | None = None) -> dict:
        o = conn.execute("SELECT * FROM cat_orders WHERE order_id=?", (oid,)).fetchone()
        if not o:
            raise HttpError(404, "订单不存在")
        p = (plans or plan_all(conn)).get(oid)
        d = rowdict(o)
        d["plan"] = p
        d["jobs"] = [job_out(conn, r["job_id"]) for r in conn.execute(
            "SELECT job_id FROM cat_jobs WHERE order_id=? ORDER BY created_at,rowid",
            (oid,)).fetchall()]
        dlv = conn.execute("SELECT * FROM cat_deliveries WHERE order_id=?",
                           (oid,)).fetchone()
        if dlv:
            d["delivery"] = rowdict(dlv)
            d["delivery"]["serials"] = json.loads(dlv["serials"])
        else:
            d["delivery"] = None
        return d

    # ================= 路由：基础 =================

    @app.route("GET", "/health")
    def health(h, body, q):
        return 200, {"ok": True, "service": "catalog",
                     "platform_db": bool(platform_db),
                     "platform_url": platform_url or ""}

    # ---------- 印件规格 ----------

    @app.route("POST", "/specs")
    def create_spec(h, body, q):
        def work(conn):
            sid = body.get("spec_id") or new_id("SP")
            name = body.get("name")
            if not name or not isinstance(name, str):
                raise HttpError(400, "需要规格 name")
            if conn.execute("SELECT 1 FROM cat_specs WHERE spec_id=?", (sid,)).fetchone():
                if conn.execute("SELECT name FROM cat_specs WHERE spec_id=?",
                                 (sid,)).fetchone()["name"] != name:
                    raise HttpError(409, f"规格号 {sid} 已存在且内容不同")
                return 200, {"spec_id": sid, "name": name, "existed": True}
            conn.execute("INSERT INTO cat_specs(spec_id,name,note,created_at)"
                         " VALUES(?,?,?,?)",
                         (sid, name, body.get("note", ""), now_iso()))
            return 201, {"spec_id": sid, "name": name}
        return mutate(h, body, q, work)

    @app.route("GET", "/specs")
    def list_specs(h, body, q):
        conn = db()
        try:
            rows = conn.execute("SELECT * FROM cat_specs ORDER BY created_at,spec_id").fetchall()
            return 200, {"specs": [spec_out(conn, r) for r in rows]}
        finally:
            conn.close()

    # ---------- 图录版式（引用展签包号） ----------

    @app.route("POST", "/layouts")
    def create_layout(h, body, q):
        def work(conn):
            lid = body.get("layout_id") or new_id("LAY")
            name = body.get("name")
            pid = body.get("package_id")
            specs = body.get("specs")
            if not name:
                raise HttpError(400, "需要版式 name")
            if not isinstance(specs, list) or not specs:
                raise HttpError(400, "需要非空 specs（每本所需印件规格，每种各一张）")
            pkg = verify_package(pid)
            existing = conn.execute("SELECT * FROM cat_layouts WHERE layout_id=?",
                                    (lid,)).fetchone()
            if existing:
                if existing["package_id"] != pid or existing["name"] != name:
                    raise HttpError(409, f"版式号 {lid} 已存在且内容不同")
                return 200, {**layout_out(conn, lid), "existed": True}
            conn.execute(
                "INSERT INTO cat_layouts(layout_id,name,package_id,package_hash,"
                "package_verified,package_source,note,created_at)"
                " VALUES(?,?,?,?,?,?,?,?)",
                (lid, name, pid, pkg["package_hash"], 1 if pkg["verified"] else 0,
                 pkg["source"], body.get("note", ""), now_iso()))
            seen = set()
            for i, item in enumerate(specs):
                sid = item.get("spec_id") if isinstance(item, dict) else item
                qty = int(item.get("qty", 1)) if isinstance(item, dict) else 1
                if not sid:
                    raise HttpError(400, f"第{i}个规格缺少 spec_id")
                if qty < 1:
                    raise HttpError(400, f"规格 {sid} 每本用量须 >=1（图录为每种各一张）")
                if sid in seen:
                    raise HttpError(400, f"版式内规格重复: {sid}")
                seen.add(sid)
                if not conn.execute("SELECT 1 FROM cat_specs WHERE spec_id=?",
                                    (sid,)).fetchone():
                    raise HttpError(400, f"未知印件规格: {sid}（请先 POST /specs）")
                conn.execute(
                    "INSERT INTO cat_layout_specs(layout_id,spec_id,qty,ord)"
                    " VALUES(?,?,?,?)", (lid, sid, qty, i))
            return 201, layout_out(conn, lid)
        return mutate(h, body, q, work)

    @app.route("GET", "/layouts")
    def list_layouts(h, body, q):
        conn = db()
        try:
            rows = conn.execute("SELECT layout_id FROM cat_layouts"
                                " ORDER BY created_at,layout_id").fetchall()
            return 200, {"layouts": [layout_out(conn, r["layout_id"]) for r in rows]}
        finally:
            conn.close()

    @app.route("GET", r"/layouts/(?P<lid>[^/]+)")
    def get_layout(h, body, q, lid):
        conn = db()
        try:
            return 200, layout_out(conn, lid)
        finally:
            conn.close()

    # ---------- 批号入库 ----------

    @app.route("POST", "/batches")
    def create_batch(h, body, q):
        def work(conn):
            bid = body.get("batch_id") or new_id("B")
            sid = body.get("spec_id")
            qty = int(body.get("qty") or 0)
            if not sid:
                raise HttpError(400, "需要 spec_id")
            if qty <= 0:
                raise HttpError(400, "入库张数 qty 须为正整数")
            spec = conn.execute("SELECT * FROM cat_specs WHERE spec_id=?", (sid,)).fetchone()
            if not spec:
                raise HttpError(400, f"未知印件规格: {sid}")
            b = conn.execute("SELECT * FROM cat_batches WHERE batch_id=?", (bid,)).fetchone()
            if b:
                if b["spec_id"] != sid:
                    raise HttpError(409, f"批号 {bid} 已属于规格 {b['spec_id']}，"
                                         f"不能改挂 {sid}")
                if b["status"] == "quarantined":
                    raise HttpError(409, f"批号 {bid} 已永久隔离，不能再入库")
                conn.execute("UPDATE cat_batches SET received_qty=received_qty+?"
                             " WHERE batch_id=?", (qty, bid))
            else:
                conn.execute(
                    "INSERT INTO cat_batches(batch_id,spec_id,received_qty,status,"
                    "created_at) VALUES(?,?,?, 'good',?)",
                    (bid, sid, qty, now_iso()))
            conn.execute(
                "INSERT INTO cat_stock_ins(batch_id,spec_id,qty,idem_key,created_at)"
                " VALUES(?,?,?,?,?)", (bid, sid, qty, body.get("idem_key"), now_iso()))
            conn.execute(
                "INSERT INTO cat_ledger(batch_id,spec_id,delta,reason,ref,created_at)"
                " VALUES(?,?,?,'inbound',?,?)",
                (bid, sid, qty, body.get("idem_key"), now_iso()))
            row = conn.execute("SELECT * FROM cat_batches WHERE batch_id=?",
                               (bid,)).fetchone()
            return 201 if not b else 200, {"batch": rowdict(row),
                                            "inbound_qty": qty}
        return mutate(h, body, q, work)

    @app.route("POST", "/stock-in")
    def stock_in(h, body, q):
        return create_batch(h, body, q)

    @app.route("GET", "/batches")
    def list_batches(h, body, q):
        conn = db()
        try:
            free = ledger_free(conn)
            out = []
            for r in conn.execute(
                    "SELECT b.*, s.name AS spec_name FROM cat_batches b"
                    " JOIN cat_specs s ON s.spec_id=b.spec_id"
                    " ORDER BY b.created_at,b.batch_id").fetchall():
                d = rowdict(r)
                d["free_qty"] = free.get(r["batch_id"], 0)
                d["free_good_qty"] = free.get(r["batch_id"], 0) if r["status"] == "good" else 0
                out.append(d)
            return 200, {"batches": out}
        finally:
            conn.close()

    @app.route("GET", r"/batches/(?P<bid>[^/]+)")
    def get_batch(h, body, q, bid):
        conn = db()
        try:
            r = conn.execute(
                "SELECT b.*, s.name AS spec_name FROM cat_batches b"
                " JOIN cat_specs s ON s.spec_id=b.spec_id WHERE b.batch_id=?",
                (bid,)).fetchone()
            if not r:
                raise HttpError(404, "批号不存在")
            d = rowdict(r)
            free = ledger_free(conn).get(bid, 0)
            d["ledger_free_qty"] = free
            d["free_good_qty"] = free if r["status"] == "good" else 0
            d["books"] = [book_out(conn, x["serial"]) for x in conn.execute(
                "SELECT DISTINCT m.serial FROM cat_book_materials m"
                " WHERE m.batch_id=? ORDER BY m.serial", (bid,)).fetchall()]
            d["open_jobs_holding"] = [rowdict(x) for x in conn.execute(
                "SELECT i.job_id, i.order_id, i.spec_id, SUM(i.qty) AS qty"
                " FROM cat_job_issues i JOIN cat_jobs j ON j.job_id=i.job_id"
                " WHERE i.batch_id=? AND j.status='open'"
                " GROUP BY i.job_id,i.spec_id", (bid,)).fetchall()]
            ev = conn.execute("SELECT * FROM cat_quarantine_events WHERE batch_id=?",
                              (bid,)).fetchone()
            if ev:
                d["quarantine_event"] = {"qid": ev["qid"], "batch_id": ev["batch_id"],
                                         "reason": ev["reason"],
                                         "created_at": ev["created_at"],
                                         "impact": json.loads(ev["summary"])}
            else:
                d["quarantine_event"] = None
            return 200, d
        finally:
            conn.close()

    # ---------- 批次永久隔离 ----------

    @app.route("POST", r"/batches/(?P<bid>[^/]+)/quarantine")
    def quarantine_batch(h, body, q, bid):
        reason = (body or {}).get("reason", "")

        def work(conn):
            b = conn.execute("SELECT * FROM cat_batches WHERE batch_id=?",
                             (bid,)).fetchone()
            if not b:
                raise HttpError(404, "批号不存在")
            if b["status"] == "quarantined":
                ev = conn.execute("SELECT summary FROM cat_quarantine_events"
                                  " WHERE batch_id=? ORDER BY created_at DESC LIMIT 1",
                                  (bid,)).fetchone()
                return 200, {"batch_id": bid, "status": "quarantined",
                             "already_quarantined": True,
                             "impact": json.loads(ev["summary"]) if ev else None}
            now = now_iso()
            conn.execute(
                "UPDATE cat_batches SET status='quarantined',"
                " quarantine_reason=?, quarantined_at=? WHERE batch_id=?",
                (reason, now, bid))
            affected_books, recall_serials, defective_serials = [], [], []
            rows = conn.execute(
                "SELECT DISTINCT bk.serial, bk.order_id, bk.status AS old_status"
                " FROM cat_book_materials m JOIN cat_books bk ON bk.serial=m.serial"
                " WHERE m.batch_id=? ORDER BY bk.serial", (bid,)).fetchall()
            for r in rows:
                serial, oid, old = r["serial"], r["order_id"], r["old_status"]
                if old == "good":
                    conn.execute("UPDATE cat_books SET status='bad' WHERE serial=?",
                                 (serial,))
                    conn.execute(
                        "INSERT INTO cat_book_events(serial,event,detail,created_at)"
                        " VALUES(?,?,?,?)",
                        (serial, "defective",
                         f"所用批号 {bid} 被永久隔离，未交付瑕疵成书不可交付", now))
                    defective_serials.append(serial)
                    affected_books.append({"serial": serial, "order_id": oid,
                                           "from": old, "to": "bad"})
                elif old == "delivered":
                    conn.execute("UPDATE cat_books SET status='recall' WHERE serial=?",
                                 (serial,))
                    conn.execute(
                        "INSERT INTO cat_book_events(serial,event,detail,created_at)"
                        " VALUES(?,?,?,?)",
                        (serial, "recall",
                         f"已交付书所用批号 {bid} 被隔离，列入召回清单", now))
                    recall_serials.append(serial)
                    affected_books.append({"serial": serial, "order_id": oid,
                                           "from": old, "to": "recall"})
                else:
                    affected_books.append({"serial": serial, "order_id": oid,
                                           "from": old, "to": old})
            held = [rowdict(x) for x in conn.execute(
                "SELECT i.job_id, i.order_id, i.spec_id, SUM(i.qty) AS qty"
                " FROM cat_job_issues i JOIN cat_jobs j ON j.job_id=i.job_id"
                " WHERE i.batch_id=? AND j.status='open'"
                " GROUP BY i.job_id,i.spec_id ORDER BY i.job_id", (bid,)).fetchall()]
            impact = {"batch_id": bid, "reason": reason, "quarantined_at": now,
                      "affected_books": affected_books,
                      "recall_serials": recall_serials,
                      "defective_serials": defective_serials,
                      "open_job_held_materials": held}
            conn.execute(
                "INSERT INTO cat_quarantine_events(qid,batch_id,reason,summary,created_at)"
                " VALUES(?,?,?,?,?)",
                (new_id("Q"), bid, reason,
                 json.dumps(impact, ensure_ascii=False), now))
            return 201, {"batch_id": bid, "status": "quarantined",
                         "already_quarantined": False, "impact": impact}
        return mutate(h, body, q, work)

    # ---------- 订单 ----------

    @app.route("POST", "/orders")
    def create_order(h, body, q):
        def work(conn):
            oid = body.get("order_id") or new_id("ORD")
            copies = int(body.get("copies") or 0)
            accept = body.get("layout_ids")
            if copies <= 0:
                raise HttpError(400, "订单申报本数 copies 须为正整数")
            if not isinstance(accept, list) or not accept:
                raise HttpError(400, "需要可接受版式 layout_ids（非空列表）")
            layouts = []
            for lid in accept:
                if not conn.execute("SELECT 1 FROM cat_layouts WHERE layout_id=?",
                                     (lid,)).fetchone():
                    raise HttpError(400, f"未知版式: {lid}")
                layouts.append(lid)
            cur = body.get("layout_id") or layouts[0]
            if cur not in layouts:
                raise HttpError(400, "当前版式 layout_id 必须在可接受版式列表内")
            existing = conn.execute("SELECT * FROM cat_orders WHERE order_id=?",
                                    (oid,)).fetchone()
            if existing:
                if existing["copies"] != copies or \
                        existing["current_layout_id"] != cur:
                    raise HttpError(409, f"订单号 {oid} 已存在且内容不同")
                return 200, order_detail(conn, oid)
            seq = int(conn.execute(
                "SELECT COALESCE(MAX(seq),0)+1 AS s FROM cat_orders").fetchone()["s"])
            now = now_iso()
            conn.execute(
                "INSERT INTO cat_orders(order_id,seq,title,copies,current_layout_id,"
                "locked_layout_id,created_at) VALUES(?,?,?,?,?,NULL,?)",
                (oid, seq, body.get("title", ""), copies, cur, now))
            for i, lid in enumerate(layouts):
                conn.execute("INSERT INTO cat_order_layouts(order_id,layout_id,ord)"
                              " VALUES(?,?,?)", (oid, lid, i))
            plans = plan_all(conn)
            p = plans[oid]
            # 新单必须在保住当前可配齐旧单的同时自身可配齐。
            # 贪心按 seq 处理，新单在最后，旧单规划不受影响；这里仍显式校验
            # 全部旧单的配齐集不缩小（防御未来规划调整）。
            old_secured_before = secured_set(
                {o: pp for o, pp in plans.items() if o != oid})
            if not p["securable"]:
                # 受理失败：回滚订单落库（mutate 事务随异常回滚）
                raise HttpError(409, "新单无法在保住当前可配齐旧单的同时配齐："
                                     + json.dumps(p["shortfalls"], ensure_ascii=False))
            if old_secured_before - secured_set(plans):
                raise HttpError(409, "受理新单将使既有可配齐订单掉出配齐集")
            return 201, order_detail(conn, oid, plans)
        return mutate(h, body, q, work)

    @app.route("GET", "/orders")
    def list_orders(h, body, q):
        conn = db()
        try:
            plans = plan_all(conn)
            rows = conn.execute("SELECT order_id FROM cat_orders"
                                " ORDER BY seq").fetchall()
            return 200, {"orders": [order_detail(conn, r["order_id"], plans)
                                     for r in rows]}
        finally:
            conn.close()

    @app.route("GET", r"/orders/(?P<oid>[^/]+)")
    def get_order(h, body, q, oid):
        conn = db()
        try:
            return 200, order_detail(conn, oid)
        finally:
            conn.close()

    @app.route("POST", r"/orders/(?P<oid>[^/]+)/layout")
    def change_order_layout(h, body, q, oid):
        lid = (body or {}).get("layout_id")

        def work(conn):
            o = conn.execute("SELECT * FROM cat_orders WHERE order_id=?",
                             (oid,)).fetchone()
            if not o:
                raise HttpError(404, "订单不存在")
            if o["locked_layout_id"]:
                raise HttpError(409, "首张工单发料后该单版式已固定，不能改排")
            if not lid or not conn.execute(
                    "SELECT 1 FROM cat_order_layouts WHERE order_id=? AND layout_id=?",
                    (oid, lid)).fetchone():
                raise HttpError(400, "新版式必须在该单申报的可接受版式列表内")
            if lid == o["current_layout_id"]:
                return 200, order_detail(conn, oid)
            conn.execute("UPDATE cat_orders SET current_layout_id=? WHERE order_id=?",
                         (lid, oid))
            return 200, order_detail(conn, oid)
        return mutate(h, body, q, work)

    # ---------- 工单与发料 ----------

    def parse_issue_items(body):
        items = body.get("items")
        if not isinstance(items, list) or not items:
            raise HttpError(400, "需要发料明细 items: [{spec_id,batch_id,qty}]")
        out = []
        for i, it in enumerate(items):
            try:
                qty = int(it["qty"])
            except (KeyError, TypeError, ValueError):
                raise HttpError(400, f"第{i}条发料 qty 无效")
            sid, bid = it.get("spec_id"), it.get("batch_id")
            if not sid or not bid:
                raise HttpError(400, f"第{i}条发料缺少 spec_id/batch_id")
            if qty < 1:
                raise HttpError(400, f"第{i}条发料张数须为正整数")
            out.append({"spec_id": sid, "batch_id": bid, "qty": qty})
        return out

    def apply_issue(conn, oid: str, items: list, create: bool,
                    job_id: str | None = None):
        """在事务内完成发料校验、落账与整单保住校验。返回 (job_row, issue_rows)。"""
        o = conn.execute("SELECT * FROM cat_orders WHERE order_id=?", (oid,)).fetchone()
        if not o:
            raise HttpError(404, "订单不存在")
        delivery = conn.execute("SELECT 1 FROM cat_deliveries WHERE order_id=?",
                                (oid,)).fetchone()
        if delivery:
            raise HttpError(409, "订单已交付，不能再发料")

        if create:
            if open_job(conn, oid):
                raise HttpError(409, "该订单已有未结工单（一单同时只能有一张未结工单）")
            jid = new_id("JOB")
            layout_id = o["current_layout_id"]
            conn.execute(
                "INSERT INTO cat_jobs(job_id,order_id,layout_id,status,created_at)"
                " VALUES(?,?,?,'open',?)",
                (jid, oid, layout_id, now_iso()))
        else:
            j = conn.execute("SELECT * FROM cat_jobs WHERE job_id=?", (job_id,)).fetchone()
            if not j:
                raise HttpError(404, "工单不存在")
            if j["status"] != "open":
                raise HttpError(409, "工单已结单，不能继续发料")
            jid = j["job_id"]
            layout_id = j["layout_id"]

        reqs = layout_requirements(conn, layout_id)
        req_map = {r["spec_id"]: r["qty"] for r in reqs}
        for it in items:
            spec = conn.execute("SELECT * FROM cat_specs WHERE spec_id=?",
                                (it["spec_id"],)).fetchone()
            if not spec:
                raise HttpError(400, f"未知规格: {it['spec_id']}")
            b = conn.execute("SELECT * FROM cat_batches WHERE batch_id=?",
                              (it["batch_id"],)).fetchone()
            if not b:
                raise HttpError(400, f"批号不存在: {it['batch_id']}")
            if b["spec_id"] != it["spec_id"]:
                raise HttpError(400,
                                f"批号 {it['batch_id']} 属于规格 {b['spec_id']}，"
                                f"与发料规格 {it['spec_id']} 不符")
            if b["status"] != "good":
                raise HttpError(409, f"批号 {it['batch_id']} 已永久隔离，良品不可发")

        # 发料目标上限：本单尚欠合格本数 r（先扣合格成书；工单首次发料时
        # 尚无持有料），累计发料按规格不得超过 r*每本用量。
        good = order_good_books(conn, oid)
        target_copies = max(0, int(o["copies"]) - good)
        if target_copies <= 0:
            raise HttpError(409, "订单合格成书已凑齐，无需再发料（请直接交付）")
        existing = {}
        for r in conn.execute(
                "SELECT spec_id, SUM(qty) AS q FROM cat_job_issues"
                " WHERE job_id=? GROUP BY spec_id", (jid,)).fetchall():
            existing[r["spec_id"]] = int(r["q"])
        add_by_spec = {}
        for it in items:
            add_by_spec[it["spec_id"]] = add_by_spec.get(it["spec_id"], 0) + it["qty"]
        for sid, addq in add_by_spec.items():
            cap = target_copies * int(req_map.get(sid, 1))
            if existing.get(sid, 0) + addq > cap:
                raise HttpError(
                    409, f"规格 {sid} 累计发料 {existing.get(sid,0)+addq} 张超过"
                         f"本单尚欠 {target_copies} 本所需 {cap} 张"
                         "（可分部分发料，但不得超过尚欠本数）")

        # 发料前配齐集（用于“发料必须保得住当前可配齐的整单”）
        before = secured_set(plan_all(conn))

        free = ledger_free(conn)
        need_by_batch = {}
        for it in items:
            need_by_batch[(it["spec_id"], it["batch_id"])] = \
                need_by_batch.get((it["spec_id"], it["batch_id"]), 0) + it["qty"]
        for (sid, bid), q in need_by_batch.items():
            if free.get(bid, 0) < q:
                raise HttpError(409,
                                f"批号 {bid} 良品库存不足：自由 {free.get(bid,0)}，"
                                f"本次请发 {q}")

        issue_rows = []
        for it in items:
            iid = new_id("IS")
            conn.execute(
                "INSERT INTO cat_job_issues(issue_id,job_id,order_id,batch_id,"
                "spec_id,qty,idem_key,created_at) VALUES(?,?,?,?,?,?,?,?)",
                (iid, jid, oid, it["batch_id"], it["spec_id"], it["qty"],
                 None, now_iso()))
            conn.execute(
                "INSERT INTO cat_ledger(batch_id,spec_id,delta,reason,ref,created_at)"
                " VALUES(?,?,?,'issue',?,?)",
                (it["batch_id"], it["spec_id"], -it["qty"], jid, now_iso()))
            issue_rows.append({"issue_id": iid, **it})

        # 首张料发出 → 版式固定
        conn.execute("UPDATE cat_orders SET locked_layout_id=? WHERE order_id=?"
                     " AND locked_layout_id IS NULL", (layout_id, oid))

        after_plans = plan_all(conn)
        after = secured_set(after_plans)
        lost = sorted(before - after)
        if lost:
            raise HttpError(
                409, "本次发料会使当前可配齐的整单失去配齐能力，已回滚；"
                     f"受影响订单: {lost}。请改按配料安排发料或先改排旧单版式")
        return jid, issue_rows, after_plans.get(oid)

    @app.route("POST", r"/orders/(?P<oid>[^/]+)/jobs")
    def create_job(h, body, q, oid):
        items = parse_issue_items(body)

        def work(conn):
            jid, rows, plan = apply_issue(conn, oid, items, create=True)
            return 201, {"job_id": jid, "order_id": oid, "status": "open",
                         "issued": rows, "plan": plan,
                         "job": job_out(conn, jid)}
        return mutate(h, body, q, work)

    @app.route("POST", r"/jobs/(?P<jid>[^/]+)/issue")
    def add_issue(h, body, q, jid):
        items = parse_issue_items(body)

        def work(conn):
            j = conn.execute("SELECT order_id FROM cat_jobs WHERE job_id=?",
                             (jid,)).fetchone()
            if not j:
                raise HttpError(404, "工单不存在")
            oid = j["order_id"]
            _jid, rows, plan = apply_issue(conn, oid, items, create=False, job_id=jid)
            return 201, {"job_id": jid, "order_id": oid, "status": "open",
                         "issued": rows, "plan": plan,
                         "job": job_out(conn, jid)}
        return mutate(h, body, q, work)

    @app.route("GET", r"/jobs/(?P<jid>[^/]+)")
    def get_job(h, body, q, jid):
        conn = db()
        try:
            return 200, job_out(conn, jid)
        finally:
            conn.close()

    # ---------- 结单 ----------

    @app.route("POST", r"/jobs/(?P<jid>[^/]+)/close")
    def close_job(h, body, q, jid):
        def work(conn):
            j = conn.execute("SELECT * FROM cat_jobs WHERE job_id=?", (jid,)).fetchone()
            if not j:
                raise HttpError(404, "工单不存在")
            if j["status"] != "open":
                raise HttpError(409, "工单已结单，不能重复结单")
            oid = j["order_id"]
            layout_id = j["layout_id"]
            reqs = layout_requirements(conn, layout_id)
            req_qty = {r["spec_id"]: int(r["qty"]) for r in reqs}
            req_specs = set(req_qty)

            books_in = body.get("books") or []
            returns_in = body.get("returns") or []
            waste_in = body.get("waste") or []
            if not isinstance(books_in, list) or not isinstance(returns_in, list) \
                    or not isinstance(waste_in, list):
                raise HttpError(400, "books/returns/waste 须为列表")

            issued = {}
            for r in conn.execute(
                    "SELECT spec_id,batch_id,SUM(qty) AS q FROM cat_job_issues"
                    " WHERE job_id=? GROUP BY spec_id,batch_id", (jid,)).fetchall():
                issued[(r["spec_id"], r["batch_id"])] = int(r["q"])

            used = {}          # (spec,batch) -> 张数
            book_records = []  # (serial, [(spec,batch,qty)])
            seen_serials = set()
            now = now_iso()
            for bi, bk in enumerate(books_in):
                serial = bk.get("serial")
                if not serial or not isinstance(serial, str):
                    raise HttpError(400, f"第{bi}本成书缺少唯一编号 serial")
                if serial in seen_serials:
                    raise HttpError(400, f"书号在本报文中重复: {serial}")
                seen_serials.add(serial)
                if conn.execute("SELECT 1 FROM cat_books WHERE serial=?",
                                (serial,)).fetchone():
                    raise HttpError(409, f"书号已存在（唯一编号冲突）: {serial}")
                mats = bk.get("materials") or []
                if not isinstance(mats, list) or not mats:
                    raise HttpError(400, f"书号 {serial} 缺少实际用料 materials")
                per_spec = {}
                for mi, m in enumerate(mats):
                    sid, bid = m.get("spec_id"), m.get("batch_id")
                    mq = int(m.get("qty", 1))
                    if not sid or not bid or mq < 1:
                        raise HttpError(400, f"书号 {serial} 第{mi}条用料无效")
                    if sid not in req_specs:
                        raise HttpError(400,
                                        f"书号 {serial} 使用了版式 {layout_id} 不需要的"
                                        f"规格 {sid}（整单须按同一版式）")
                    key = (sid, bid)
                    if key not in issued:
                        raise HttpError(400,
                                        f"书号 {serial} 用料 {sid}/{bid} 不在本工单发料中")
                    per_spec[sid] = per_spec.get(sid, 0) + mq
                    used[key] = used.get(key, 0) + mq
                if set(per_spec) != req_specs:
                    missing = req_specs - set(per_spec)
                    raise HttpError(400,
                                    f"书号 {serial} 用料规格不齐，缺少 {sorted(missing)}"
                                    f"（每本每种规格各 {req_qty.get(next(iter(missing)),1)} 张）")
                for sid, qneed in req_qty.items():
                    if per_spec.get(sid, 0) != qneed:
                        raise HttpError(400,
                                        f"书号 {serial} 规格 {sid} 用量 "
                                        f"{per_spec.get(sid,0)} ≠ 版式要求 {qneed}")
                book_records.append((serial, mats))

            def agg_dest(lst, label):
                agg = {}
                for i, d in enumerate(lst):
                    sid, bid = d.get("spec_id"), d.get("batch_id")
                    q = int(d.get("qty") or 0)
                    if not sid or not bid or q < 1:
                        raise HttpError(400, f"{label} 第{i}条无效")
                    key = (sid, bid)
                    if key not in issued:
                        raise HttpError(400,
                                        f"{label} {sid}/{bid} 不在本工单发料中")
                    agg[key] = agg.get(key, 0) + q
                return agg

            ret_agg = agg_dest(returns_in, "退料")
            waste_agg = agg_dest(waste_in, "废料")

            # 强制对账：发出的每张料 = 用掉 + 退回 + 废料
            recon = []
            mismatches = []
            for key, iq in sorted(issued.items()):
                uq = used.get(key, 0)
                rq = ret_agg.get(key, 0)
                wq = waste_agg.get(key, 0)
                balanced = iq == uq + rq + wq
                recon.append({"spec_id": key[0], "batch_id": key[1],
                              "issued": iq, "used": uq, "returned": rq,
                              "waste": wq, "balanced": balanced})
                if not balanced:
                    mismatches.append(
                        f"{key[0]}/{key[1]}: 发出{iq} ≠ 用{uq}+退{rq}+废{wq}"
                        f"={uq+rq+wq}")
            # 去向明细若涉及未发料键已在上面拦截；再防聚合超出
            for key, q in {**ret_agg, **waste_agg}.items():
                if used.get(key, 0) + ret_agg.get(key, 0) + waste_agg.get(key, 0) > \
                        issued.get(key, 0):
                    mismatches.append(f"{key}: 去向合计超过发出")
            if mismatches:
                raise HttpError(409, "结单对账不平，每张发出料都须对上"
                                     " 用掉/退回/废料 三种去向：" + "；".join(mismatches))

            quarantined_batches = {
                r["batch_id"] for r in conn.execute(
                    "SELECT batch_id FROM cat_batches WHERE status='quarantined'").fetchall()}
            book_status = {}
            for serial, mats in book_records:
                bad = any(m["batch_id"] in quarantined_batches for m in mats)
                st = "bad" if bad else "good"
                book_status[serial] = st
                conn.execute(
                    "INSERT INTO cat_books(serial,order_id,job_id,status,"
                    "produced_at,closed_at) VALUES(?,?,?,?,?,?)",
                    (serial, oid, jid, st, now, now))
                for m in mats:
                    conn.execute(
                        "INSERT INTO cat_book_materials(serial,spec_id,batch_id,qty)"
                        " VALUES(?,?,?,?)",
                        (serial, m["spec_id"], m["batch_id"], int(m.get("qty", 1))))
                conn.execute(
                    "INSERT INTO cat_book_events(serial,event,detail,created_at)"
                    " VALUES(?,?,?,?)",
                    (serial, "produced",
                     f"工单 {jid} 结单成书，判定 {st}", now))
                if st == "bad":
                    qb = sorted({m["batch_id"] for m in mats
                                 if m["batch_id"] in quarantined_batches})
                    conn.execute(
                        "INSERT INTO cat_book_events(serial,event,detail,created_at)"
                        " VALUES(?,?,?,?)",
                        (serial, "defective",
                         f"实际用料批号已隔离: {','.join(qb)}；瑕疵成书不可交付，"
                         "缺本回原单重制", now))
            for key, q in ret_agg.items():
                conn.execute(
                    "INSERT INTO cat_job_returns(job_id,spec_id,batch_id,qty)"
                    " VALUES(?,?,?,?)", (jid, key[0], key[1], q))
                conn.execute(
                    "INSERT INTO cat_ledger(batch_id,spec_id,delta,reason,ref,created_at)"
                    " VALUES(?,?,?,'return',?,?)",
                    (key[1], key[0], q, jid, now))
            for key, q in waste_agg.items():
                conn.execute(
                    "INSERT INTO cat_job_waste(job_id,spec_id,batch_id,qty)"
                    " VALUES(?,?,?,?)", (jid, key[0], key[1], q))
            conn.execute("UPDATE cat_jobs SET status='closed',closed_at=? WHERE job_id=?",
                         (now, jid))
            plans = plan_all(conn)
            return 201, {"job_id": jid, "order_id": oid, "status": "closed",
                         "closed_at": now,
                         "books": [{"serial": s, "status": book_status[s]}
                                   for s, _ in book_records],
                         "reconciliation": recon,
                         "order_plan": plans.get(oid),
                         "job": job_out(conn, jid)}
        return mutate(h, body, q, work)

    # ---------- 交付 ----------

    @app.route("POST", r"/orders/(?P<oid>[^/]+)/deliver")
    def deliver_order(h, body, q, oid):
        note = (body or {}).get("note", "")

        def work(conn):
            o = conn.execute("SELECT * FROM cat_orders WHERE order_id=?",
                             (oid,)).fetchone()
            if not o:
                raise HttpError(404, "订单不存在")
            if conn.execute("SELECT 1 FROM cat_deliveries WHERE order_id=?",
                            (oid,)).fetchone():
                raise HttpError(409, "订单已一次交付，交付记录不可重复")
            good = [r["serial"] for r in conn.execute(
                "SELECT serial FROM cat_books WHERE order_id=? AND status='good'"
                " ORDER BY serial", (oid,)).fetchall()]
            need = int(o["copies"])
            if len(good) < need:
                raise HttpError(409,
                                 f"整单合格成书未凑齐：申报 {need} 本，当前合格 {len(good)}"
                                 f" 本，缺 {need-len(good)} 本，不能一次交付")
            if len(good) > need:
                raise HttpError(409,
                                f"合格成书 {len(good)} 本多于申报 {need} 本，请先核对书号")
            did = new_id("DLV")
            now = now_iso()
            conn.execute(
                "INSERT INTO cat_deliveries(delivery_id,order_id,serials,note,created_at)"
                " VALUES(?,?,?,?,?)",
                (did, oid, json.dumps(good, ensure_ascii=False), note, now))
            for s in good:
                conn.execute("UPDATE cat_books SET status='delivered' WHERE serial=?",
                             (s,))
                conn.execute(
                    "INSERT INTO cat_book_events(serial,event,detail,created_at)"
                    " VALUES(?,?,?,?)",
                    (s, "delivered", f"随交付单 {did} 一次交付", now))
            return 201, {"delivery_id": did, "order_id": oid, "created_at": now,
                         "copies": len(good), "serials": good, "note": note,
                         "order": order_detail(conn, oid)}
        return mutate(h, body, q, work)

    # ---------- 查询：书号追溯 / 召回 / 库存总览 ----------

    @app.route("GET", r"/books/(?P<serial>[^/]+)")
    def get_book(h, body, q, serial):
        conn = db()
        try:
            return 200, book_out(conn, serial)
        finally:
            conn.close()

    @app.route("GET", "/recalls")
    def list_recalls(h, body, q):
        batch_id = q.get("batch_id")
        order_id = q.get("order_id")
        conn = db()
        try:
            sql = ("SELECT DISTINCT b.serial, b.order_id, b.status, b.closed_at"
                   " FROM cat_books b")
            args = []
            where = ["b.status='recall'"]
            if batch_id:
                sql += " JOIN cat_book_materials m ON m.serial=b.serial"
                where.append("m.batch_id=?")
                args.append(batch_id)
            if order_id:
                where.append("b.order_id=?")
                args.append(order_id)
            sql += " WHERE " + " AND ".join(where) + " ORDER BY b.serial"
            out = []
            for r in conn.execute(sql, args).fetchall():
                d = book_out(conn, r["serial"])
                d["recall_reason_batches"] = sorted({
                    m["batch_id"] for m in d["materials"]
                    if m["batch_status"] == "quarantined"})
                ev = conn.execute(
                    "SELECT created_at FROM cat_book_events WHERE serial=?"
                    " AND event='recall' ORDER BY id DESC LIMIT 1",
                    (r["serial"],)).fetchone()
                d["recalled_at"] = ev["created_at"] if ev else None
                out.append(d)
            return 200, {"recalls": out, "count": len(out),
                         "filter": {"batch_id": batch_id or "",
                                    "order_id": order_id or ""}}
        finally:
            conn.close()

    @app.route("GET", "/inventory")
    def inventory(h, body, q):
        conn = db()
        try:
            free = ledger_free(conn)
            rows = conn.execute(
                "SELECT b.*, s.name AS spec_name FROM cat_batches b"
                " JOIN cat_specs s ON s.spec_id=b.spec_id"
                " ORDER BY s.spec_id,b.created_at,b.batch_id").fetchall()
            batches = []
            for r in rows:
                bid = r["batch_id"]
                used = conn.execute(
                    "SELECT COALESCE(SUM(qty),0) AS q FROM cat_book_materials"
                    " WHERE batch_id=?", (bid,)).fetchone()["q"]
                waste = conn.execute(
                    "SELECT COALESCE(SUM(qty),0) AS q FROM cat_job_waste"
                    " WHERE batch_id=?", (bid,)).fetchone()["q"]
                returned = conn.execute(
                    "SELECT COALESCE(SUM(qty),0) AS q FROM cat_job_returns"
                    " WHERE batch_id=?", (bid,)).fetchone()["q"]
                open_issued = conn.execute(
                    "SELECT COALESCE(SUM(i.qty),0) AS q FROM cat_job_issues i"
                    " JOIN cat_jobs j ON j.job_id=i.job_id"
                    " WHERE i.batch_id=? AND j.status='open'", (bid,)).fetchone()["q"]
                batches.append({
                    "batch_id": bid, "spec_id": r["spec_id"],
                    "spec_name": r["spec_name"], "status": r["status"],
                    "received_qty": r["received_qty"],
                    "ledger_free_qty": free.get(bid, 0),
                    "free_good_qty": free.get(bid, 0) if r["status"] == "good" else 0,
                    "issued_in_open_jobs": int(open_issued),
                    "used_in_books": int(used), "returned": int(returned),
                    "waste": int(waste),
                    "quarantine_reason": r["quarantine_reason"]})
            return 200, {"batches": batches}
        finally:
            conn.close()

    @app.route("GET", "/state")
    def state(h, body, q):
        conn = db()
        try:
            plans = plan_all(conn)
            return 200, {
                "specs": conn.execute("SELECT COUNT(*) c FROM cat_specs").fetchone()["c"],
                "layouts": conn.execute("SELECT COUNT(*) c FROM cat_layouts").fetchone()["c"],
                "batches_good": conn.execute(
                    "SELECT COUNT(*) c FROM cat_batches WHERE status='good'").fetchone()["c"],
                "batches_quarantined": conn.execute(
                    "SELECT COUNT(*) c FROM cat_batches WHERE status='quarantined'"
                ).fetchone()["c"],
                "orders": len(plans),
                "orders_securable": len(secured_set(plans)),
                "orders_waiting": sum(1 for p in plans.values()
                                       if p["phase"] == "waiting"),
                "orders_delivered": sum(1 for p in plans.values()
                                         if p["phase"] == "delivered"),
                "open_jobs": conn.execute(
                    "SELECT COUNT(*) c FROM cat_jobs WHERE status='open'").fetchone()["c"],
                "books_good": conn.execute(
                    "SELECT COUNT(*) c FROM cat_books WHERE status='good'").fetchone()["c"],
                "books_bad": conn.execute(
                    "SELECT COUNT(*) c FROM cat_books WHERE status='bad'").fetchone()["c"],
                "books_delivered": conn.execute(
                    "SELECT COUNT(*) c FROM cat_books WHERE status='delivered'").fetchone()["c"],
                "books_recall": conn.execute(
                    "SELECT COUNT(*) c FROM cat_books WHERE status='recall'").fetchone()["c"],
                "plans": plans}
        finally:
            conn.close()

    return app


def main():
    ap = argparse.ArgumentParser(description="图录订单与装订作业 HTTP 后端")
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--db", required=True, help="catalog.sqlite 路径")
    ap.add_argument("--platform-db", default=None,
                    help="联展平台 platform.sqlite（只读核验展签包号）")
    ap.add_argument("--platform-url", default=None,
                    help="联展平台地址，如 http://127.0.0.1:9200（HTTP 核验包号）")
    args = ap.parse_args()
    os.makedirs(os.path.dirname(os.path.abspath(args.db)), exist_ok=True)
    conn = connect(args.db)
    conn.executescript(SCHEMA)
    conn.commit()
    conn.close()
    build(args.db, platform_db=args.platform_db,
          platform_url=args.platform_url).serve(args.port)


if __name__ == "__main__":
    main()
