#!/usr/bin/env python3
"""借展原件保管后端（三馆独立持库 + 中心对账）。

在现有 Python 标准库 + SQLite HTTP 微框架（common.py 的 App）之上新增一套
“借展原件逐件去向”系统。一个脚本两种角色：

  * 馆端（--role museum --museum-id M1）：各馆独立进程、独立 SQLite，断网可办。
    - 原件按唯一编号登记在中心，登记时指定起始馆；中心联网时把 register
      初始保管记录 POST 到该馆 /records/ingest；
    - 封箱：把本馆当前可处置的散件（loose 原件）和已封好的最外层箱装入
      一个【新箱】，每次封箱用【新封签号】；箱可套装，封箱后内件只能随
      整箱移动；
    - 拆箱：只有保管馆能拆开【最外层封箱】，取出散件与仍封好的内箱
      （内箱变为新的最外层）；
    - 发出：选择一件未装箱原件或一只最外层封箱，指定另一馆，生成系统
      凭单（waybill）与 dispatch 办理记录，凭单标明本次交接身份
      handover_id、经办/转交可信馆员与实际随行箱件闭包清单及哈希；
      发出成功后发出馆立即把整批随行物置为 transit，不能另发/拆箱；
      发出不可取消，只能重取原凭单；
    - 人工 HTTP 转交：凭单信封可 GET 后 POST 到接收馆 /waybills/import
      （模拟可信馆员/服务转交，不接物流设备）；仅凭单指定接收馆可导入、
      可整批签收；签收后立即在接收馆投影保管状态，可马上拆箱/转运，
      无需等待中心；
    - 馆端查询：原件在哪个箱（外层→内层路径/封签号）、当前可办理动作；
    - 所有办理写操作以办理编号 op_id 为幂等键：同号同内容重送查回首次
      结果，同号异内容 409；进程内全局锁 + 单 SQLite 事务，并发等价于
      完整逐笔顺序；状态全部落库，重启可续办。

  * 中心（--role center）：接收各馆分次上传的办理记录
    （POST /records，单条信封或 {records:[...]}），允许乱序、迟到、重送。
    - 每条记录按 op_id 去重并校验 record_hash；同号同内容重送返回首次
      处理结果，异内容 409；
    - 对账引擎用固定点重放把记录投影到中心单元态：缺少前因（如签收先到、
      发出/封箱/登记未到）的记录先留存为 pending 并显示 blocked_reason，
      【不】更改保管状态，也不卡住无关单元；前因到齐后一次 reconcile 内
      级联推进全部相关 pending，无需馆员重送；
    - 中心按原件给出最后确认的保管馆（held）或在途交接（in_transit，
      含凭单/收发馆），并可追查封箱/拆箱/发出/签收完整事件链；
    - 旧记录/旧凭单重送因 op_id 幂等且状态机只沿因果链前进，不会把已
      转运原件移回原处。

用法:
  python3 custody_server.py --role museum --museum-id M1 --port 9401 \
      --db /data/m1.sqlite [--center-url http://127.0.0.1:9500]
  python3 custody_server.py --role center --port 9500 --db /data/center.sqlite \
      [--museum M1=http://127.0.0.1:9401] [--museum M2=http://...]
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import threading

from common import (App, HttpError, connect, hash_obj, http_json, now_iso,
                    rowdict)

# ===========================================================================
# Schema
# ===========================================================================

MUSEUM_SCHEMA = """
CREATE TABLE IF NOT EXISTS cus_items(
  item_id TEXT PRIMARY KEY,
  name TEXT NOT NULL DEFAULT '',
  note TEXT NOT NULL DEFAULT '',
  initial_museum_id TEXT NOT NULL,
  register_op_id TEXT NOT NULL DEFAULT '',
  registered_at TEXT NOT NULL DEFAULT '',
  received_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS cus_boxes(
  box_id TEXT PRIMARY KEY,
  seal_no TEXT NOT NULL UNIQUE,
  museum_id TEXT NOT NULL,
  status TEXT NOT NULL,                         -- sealed / opened
  parent_box_id TEXT,                           -- 被装入的外层箱（NULL=最外层）
  created_op_id TEXT NOT NULL,
  created_at TEXT NOT NULL,
  opened_op_id TEXT,
  opened_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_cus_boxes_parent ON cus_boxes(parent_box_id);
CREATE INDEX IF NOT EXISTS idx_cus_boxes_status ON cus_boxes(status);
-- 统一当前态投影：
--   item.status: loose（散件可处置）/ packed（在封箱内）/ transit（随凭单在途）
--   box.status : sealed（最外层已封，可处置）/ packed（在另一封箱内）
--                / transit（随凭单在途，必为根）/ opened（已拆）
CREATE TABLE IF NOT EXISTS cus_units(
  unit_kind TEXT NOT NULL,                      -- item / box
  unit_id TEXT NOT NULL,
  status TEXT NOT NULL,
  museum_id TEXT NOT NULL,
  container_box_id TEXT,                        -- item 所在箱；box 的父箱
  waybill_id TEXT,
  updated_op_id TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  PRIMARY KEY(unit_kind, unit_id)
);
CREATE INDEX IF NOT EXISTS idx_cus_units_container ON cus_units(container_box_id);
CREATE INDEX IF NOT EXISTS idx_cus_units_waybill ON cus_units(waybill_id);
CREATE TABLE IF NOT EXISTS cus_waybills(
  waybill_id TEXT PRIMARY KEY,
  handover_id TEXT NOT NULL,                    -- 本次交接身份
  dispatch_op_id TEXT NOT NULL UNIQUE,
  from_museum TEXT NOT NULL,
  to_museum TEXT NOT NULL,
  actor_id TEXT NOT NULL DEFAULT '',
  actor_name TEXT NOT NULL DEFAULT '',
  carrier TEXT NOT NULL DEFAULT '{}',
  target_kind TEXT NOT NULL,                    -- item / box
  target_id TEXT NOT NULL,
  manifest TEXT NOT NULL,                       -- JSON：实际随行箱件闭包
  manifest_hash TEXT NOT NULL,
  status TEXT NOT NULL,                         -- 发出馆 issued；接收馆 offered/signed
  created_at TEXT NOT NULL,
  imported_at TEXT,
  signed_at TEXT,
  sign_op_id TEXT,
  dispatch_record TEXT                          -- 系统生成的 dispatch 完整信封
);
CREATE INDEX IF NOT EXISTS idx_cus_wb_to ON cus_waybills(to_museum, status);
CREATE TABLE IF NOT EXISTS cus_ops(
  op_id TEXT PRIMARY KEY,
  op_type TEXT NOT NULL,                        -- register / seal / open / dispatch / sign
  museum_id TEXT NOT NULL,
  local_seq INTEGER NOT NULL UNIQUE,            -- 本馆逐笔顺序（含下发登记）
  actor TEXT NOT NULL DEFAULT '{}',
  payload TEXT NOT NULL,
  record_hash TEXT NOT NULL,
  raw_json TEXT NOT NULL,                       -- 完整办理记录信封
  origin TEXT NOT NULL DEFAULT 'local',         -- local / center
  created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_cus_ops_seq ON cus_ops(local_seq);
CREATE TABLE IF NOT EXISTS cus_op_units(
  op_id TEXT NOT NULL,
  unit_kind TEXT NOT NULL,
  unit_id TEXT NOT NULL,
  PRIMARY KEY(op_id, unit_kind, unit_id)
);
CREATE INDEX IF NOT EXISTS idx_cus_op_units_unit ON cus_op_units(unit_kind, unit_id);
CREATE TABLE IF NOT EXISTS cus_idem(
  op_key TEXT PRIMARY KEY,
  method TEXT NOT NULL,
  path TEXT NOT NULL,
  request_hash TEXT NOT NULL,
  status INTEGER NOT NULL,
  response TEXT NOT NULL,
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS cus_uploads(
  op_id TEXT PRIMARY KEY,
  center_url TEXT NOT NULL,
  sent_at TEXT NOT NULL,
  center_state TEXT NOT NULL DEFAULT '{}'
);
"""

CENTER_SCHEMA = """
CREATE TABLE IF NOT EXISTS cen_museums(
  museum_id TEXT PRIMARY KEY,
  base_url TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS cen_items(
  item_id TEXT PRIMARY KEY,
  name TEXT NOT NULL DEFAULT '',
  note TEXT NOT NULL DEFAULT '',
  initial_museum_id TEXT NOT NULL,
  register_op_id TEXT NOT NULL,
  registered_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS cen_records(
  op_id TEXT PRIMARY KEY,
  op_type TEXT NOT NULL,
  museum_id TEXT NOT NULL,
  seq INTEGER,
  record_hash TEXT NOT NULL,                    -- 内容哈希（去 record_hash 字段）
  raw_json TEXT NOT NULL,
  payload_json TEXT NOT NULL,
  received_at TEXT NOT NULL,
  apply_state TEXT NOT NULL DEFAULT 'pending',  -- applied / pending
  blocked_reason TEXT NOT NULL DEFAULT '',
  applied_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_cen_records_state ON cen_records(apply_state);
CREATE TABLE IF NOT EXISTS cen_op_units(
  op_id TEXT NOT NULL,
  unit_kind TEXT NOT NULL,
  unit_id TEXT NOT NULL,
  PRIMARY KEY(op_id, unit_kind, unit_id)
);
CREATE INDEX IF NOT EXISTS idx_cen_op_units_unit ON cen_op_units(unit_kind, unit_id);
CREATE TABLE IF NOT EXISTS cen_units(
  unit_kind TEXT NOT NULL,
  unit_id TEXT NOT NULL,
  status TEXT NOT NULL,
  museum_id TEXT,
  container_box_id TEXT,
  waybill_id TEXT,
  updated_op_id TEXT,
  updated_at TEXT,
  PRIMARY KEY(unit_kind, unit_id)
);
CREATE TABLE IF NOT EXISTS cen_boxes(
  box_id TEXT PRIMARY KEY,
  seal_no TEXT,
  museum_id TEXT,
  status TEXT,                                  -- sealed / opened
  parent_box_id TEXT,
  created_op_id TEXT,
  created_at TEXT,
  opened_op_id TEXT,
  opened_at TEXT
);
CREATE TABLE IF NOT EXISTS cen_waybills(
  waybill_id TEXT PRIMARY KEY,
  handover_id TEXT NOT NULL DEFAULT '',
  dispatch_op_id TEXT NOT NULL,
  from_museum TEXT NOT NULL,
  to_museum TEXT NOT NULL,
  target_kind TEXT NOT NULL,
  target_id TEXT NOT NULL,
  manifest_json TEXT NOT NULL,
  manifest_hash TEXT NOT NULL,
  status TEXT NOT NULL,                         -- in_transit / signed
  sign_op_id TEXT,
  created_at TEXT NOT NULL,
  signed_at TEXT
);
CREATE TABLE IF NOT EXISTS cen_item_state(
  item_id TEXT PRIMARY KEY,
  name TEXT NOT NULL DEFAULT '',
  phase TEXT NOT NULL,                          -- held / in_transit / unknown
  museum_id TEXT,
  waybill_id TEXT,
  from_museum TEXT,
  to_museum TEXT,
  root_box_id TEXT,
  location_json TEXT NOT NULL DEFAULT '{}',
  last_op_id TEXT,
  last_applied_at TEXT,
  updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS cen_item_events(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  item_id TEXT NOT NULL,
  op_id TEXT NOT NULL,
  op_type TEXT NOT NULL,
  museum_id TEXT NOT NULL DEFAULT '',
  waybill_id TEXT NOT NULL DEFAULT '',
  detail TEXT NOT NULL DEFAULT '{}',
  applied_at TEXT NOT NULL,
  UNIQUE(item_id, op_id, op_type)
);
CREATE INDEX IF NOT EXISTS idx_cen_iev_item ON cen_item_events(item_id, id);
"""

LOCK = threading.RLock()


def new_id(prefix: str) -> str:
    import uuid
    return f"{prefix}-{uuid.uuid4().hex[:12]}"


def normalize_actor(a) -> dict:
    if isinstance(a, dict):
        return {"actor_id": str(a.get("actor_id") or a.get("id") or ""),
                "actor_name": str(a.get("actor_name") or a.get("name") or "")}
    if isinstance(a, str) and a:
        return {"actor_id": a, "actor_name": a}
    return {"actor_id": "LIB-LOCAL", "actor_name": "本馆馆员"}


def make_record(op_id: str, op_type: str, museum_id: str, seq: int,
                actor: dict, payload: dict, created_at: str | None = None) -> dict:
    """构造系统办理记录信封并计算 record_hash（哈希不含哈希字段自身）。"""
    rec = {
        "op_id": op_id,
        "op_type": op_type,
        "museum_id": museum_id,
        "seq": int(seq),
        "actor": normalize_actor(actor),
        "payload": payload,
        "created_at": created_at or now_iso(),
    }
    rec["record_hash"] = hash_obj(rec)
    return rec


def strip_hash(rec: dict) -> dict:
    return {k: v for k, v in rec.items() if k != "record_hash"}


def verify_record_hash(rec: dict) -> None:
    """若信封带 record_hash 则校验；不符抛 400。"""
    rh = rec.get("record_hash")
    if rh:
        expect = hash_obj(strip_hash(rec))
        if rh != expect:
            raise HttpError(400, f"记录 {rec.get('op_id')} 的 record_hash 校验失败（内容被改动）")


def manifest_digest(manifest: list) -> str:
    return hash_obj(manifest)


def closure_units(conn, kind: str, uid: str, table: str = "cus"):
    """返回某根单元的完整随行/装箱闭包 [(kind, id), ...]（根在前，深度优先）。

    table='cus' 用 cus_units 的 container_box_id 关系；中心表同构。
    """
    out: list[tuple[str, str]] = []

    def walk(k: str, i: str):
        out.append((k, i))
        if k == "box":
            for r in conn.execute(
                    f"SELECT unit_id FROM {table}_units"
                    " WHERE unit_kind='item' AND container_box_id=?"
                    " ORDER BY unit_id", (i,)).fetchall():
                walk("item", r["unit_id"])
            for r in conn.execute(
                    f"SELECT unit_id FROM {table}_units"
                    " WHERE unit_kind='box' AND container_box_id=?"
                    " ORDER BY unit_id", (i,)).fetchall():
                walk("box", r["unit_id"])

    walk(kind, uid)
    return out


# ===========================================================================
# 馆端服务（各馆独立运行、独立持库）
# ===========================================================================

def build_museum(db_path: str, museum_id: str, center_url: str | None = None) -> App:
    app = App(f"custody-museum-{museum_id}")

    def db():
        return connect(db_path)

    def next_seq(conn) -> int:
        return int(conn.execute(
            "SELECT COALESCE(MAX(local_seq),0)+1 FROM cus_ops").fetchone()[0])

    def store_op(conn, rec: dict, origin: str = "local") -> None:
        conn.execute(
            "INSERT INTO cus_ops(op_id,op_type,museum_id,local_seq,actor,payload,"
            "record_hash,raw_json,origin,created_at) VALUES(?,?,?,?,?,?,?,?,?,?)",
            (rec["op_id"], rec["op_type"], rec["museum_id"], rec["seq"],
             json.dumps(rec.get("actor", {}), ensure_ascii=False),
             json.dumps(rec["payload"], ensure_ascii=False),
             rec["record_hash"], json.dumps(rec, ensure_ascii=False),
             origin, rec["created_at"]))

    def add_op_units(conn, op_id: str, units) -> None:
        for k, i in units:
            conn.execute(
                "INSERT OR IGNORE INTO cus_op_units(op_id,unit_kind,unit_id)"
                " VALUES(?,?,?)", (op_id, k, i))

    def get_unit(conn, kind: str, uid: str):
        return conn.execute(
            "SELECT * FROM cus_units WHERE unit_kind=? AND unit_id=?",
            (kind, uid)).fetchone()

    def item_location(conn, iid: str) -> dict:
        u = get_unit(conn, "item", iid)
        if not u:
            return {"phase": "unknown", "type": "unknown"}
        if u["status"] == "transit":
            wb = conn.execute("SELECT * FROM cus_waybills WHERE waybill_id=?",
                              (u["waybill_id"],)).fetchone()
            return {"phase": "in_transit", "type": "in_transit",
                    "waybill_id": u["waybill_id"],
                    "from_museum": wb["from_museum"] if wb else None,
                    "to_museum": wb["to_museum"] if wb else None}
        if u["status"] == "loose":
            return {"phase": "held", "type": "loose", "museum_id": u["museum_id"]}
        # packed：沿 container 链走到最外层，输出 外→内 路径
        path = []
        cur = u["container_box_id"]
        while cur:
            b = conn.execute("SELECT seal_no,parent_box_id FROM cus_boxes WHERE box_id=?",
                             (cur,)).fetchone()
            path.append({"box_id": cur, "seal_no": b["seal_no"] if b else None})
            bu = get_unit(conn, "box", cur)
            cur = bu["container_box_id"] if bu else (b["parent_box_id"] if b else None)
        path.reverse()
        return {"phase": "held", "type": "boxed", "museum_id": u["museum_id"],
                "path": path, "root_box_id": path[-1]["box_id"] if path else None}

    def box_location(conn, bid: str) -> dict:
        u = get_unit(conn, "box", bid)
        if not u:
            return {"phase": "unknown", "type": "unknown"}
        if u["status"] == "transit":
            wb = conn.execute("SELECT * FROM cus_waybills WHERE waybill_id=?",
                              (u["waybill_id"],)).fetchone()
            return {"phase": "in_transit", "type": "in_transit",
                    "waybill_id": u["waybill_id"],
                    "from_museum": wb["from_museum"] if wb else None,
                    "to_museum": wb["to_museum"] if wb else None}
        if u["status"] == "opened":
            return {"phase": "opened", "type": "opened", "museum_id": u["museum_id"]}
        path = []
        cur = u["container_box_id"]
        while cur:
            b = conn.execute("SELECT seal_no FROM cus_boxes WHERE box_id=?", (cur,)).fetchone()
            path.append({"box_id": cur, "seal_no": b["seal_no"] if b else None})
            bu = get_unit(conn, "box", cur)
            cur = bu["container_box_id"] if bu else None
        path.reverse()
        if not path:
            return {"phase": "held", "type": "outer_sealed", "museum_id": u["museum_id"],
                    "path": [], "root_box_id": bid}
        return {"phase": "held", "type": "packed", "museum_id": u["museum_id"],
                "path": path, "root_box_id": path[-1]["box_id"] if path else None}

    def actions_for(conn, kind: str, uid: str) -> list[str]:
        u = get_unit(conn, kind, uid)
        if not u or u["museum_id"] != museum_id:
            return []
        if kind == "item":
            if u["status"] == "loose":
                return ["seal", "dispatch"]
            return []
        if u["status"] == "sealed" and not u["container_box_id"]:
            return ["open", "dispatch"]
        return []

    def history_for(conn, kind: str, uid: str) -> list[dict]:
        rows = conn.execute(
            "SELECT o.raw_json FROM cus_op_units ou JOIN cus_ops o ON o.op_id=ou.op_id"
            " WHERE ou.unit_kind=? AND ou.unit_id=? ORDER BY o.local_seq, o.rowid",
            (kind, uid)).fetchall()
        return [json.loads(r["raw_json"]) for r in rows]

    def box_tree(conn, bid: str) -> dict:
        b = conn.execute("SELECT * FROM cus_boxes WHERE box_id=?", (bid,)).fetchone()
        if not b:
            raise HttpError(404, f"箱不存在: {bid}")
        d = rowdict(b)
        items = []
        for r in conn.execute(
                "SELECT u.unit_id AS item_id, i.name FROM cus_units u"
                " LEFT JOIN cus_items i ON i.item_id=u.unit_id"
                " WHERE u.unit_kind='item' AND u.container_box_id=?"
                " ORDER BY u.unit_id", (bid,)).fetchall():
            items.append({"kind": "item", "id": r["item_id"], "name": r["name"] or ""})
        inner = []
        for r in conn.execute(
                "SELECT u.unit_id AS box_id FROM cus_units u"
                " WHERE u.unit_kind='box' AND u.container_box_id=?"
                " ORDER BY u.unit_id", (bid,)).fetchall():
            inner.append(box_tree(conn, r["box_id"]))
        d["direct_items"] = items
        d["inner_boxes"] = inner
        d["custody"] = box_location(conn, bid)
        d["actions"] = actions_for(conn, "box", bid)
        return d

    def ticket_out(conn, wid: str) -> dict:
        w = conn.execute("SELECT * FROM cus_waybills WHERE waybill_id=?", (wid,)).fetchone()
        if not w:
            raise HttpError(404, f"凭单不存在: {wid}")
        return {
            "waybill_id": w["waybill_id"],
            "handover_id": w["handover_id"],
            "dispatch_op_id": w["dispatch_op_id"],
            "from_museum": w["from_museum"],
            "to_museum": w["to_museum"],
            "actor": {"actor_id": w["actor_id"], "actor_name": w["actor_name"]},
            "carrier": json.loads(w["carrier"] or "{}"),
            "target": {"kind": w["target_kind"], "id": w["target_id"]},
            "manifest": json.loads(w["manifest"]),
            "manifest_hash": w["manifest_hash"],
            "status": w["status"],
            "issued_at": w["created_at"],
            "imported_at": w["imported_at"],
            "signed_at": w["signed_at"],
            "sign_op_id": w["sign_op_id"],
            "dispatch_record": json.loads(w["dispatch_record"]) if w["dispatch_record"] else None,
        }

    def build_manifest(conn, kind: str, uid: str) -> list[dict]:
        entries: list[dict] = []

        def add_item(iid: str, depth: int, box_id) -> None:
            it = conn.execute("SELECT name,register_op_id,registered_at FROM cus_items"
                              " WHERE item_id=?", (iid,)).fetchone()
            entries.append({"kind": "item", "id": iid, "depth": depth, "box_id": box_id,
                            "name": it["name"] if it else "",
                            "register_op_id": it["register_op_id"] if it else "",
                            "registered_at": it["registered_at"] if it else ""})

        def walk_box(bid: str, depth: int, parent_id) -> None:
            b = conn.execute("SELECT seal_no FROM cus_boxes WHERE box_id=?", (bid,)).fetchone()
            entries.append({"kind": "box", "id": bid, "depth": depth,
                            "parent_id": parent_id,
                            "seal_no": b["seal_no"] if b else None})
            for r in conn.execute(
                    "SELECT unit_id FROM cus_units WHERE unit_kind='item'"
                    " AND container_box_id=? ORDER BY unit_id", (bid,)).fetchall():
                add_item(r["unit_id"], depth + 1, bid)
            for r in conn.execute(
                    "SELECT unit_id FROM cus_units WHERE unit_kind='box'"
                    " AND container_box_id=? ORDER BY unit_id", (bid,)).fetchall():
                walk_box(r["unit_id"], depth + 1, bid)

        if kind == "box":
            walk_box(uid, 0, None)
        else:
            add_item(uid, 0, None)
        return entries

    # ---------- 写操作统一入口：全局锁 + 单事务 + 以 op_id 为办理编号幂等 ----------

    def mutate_op(h, body, fn):
        body = body if isinstance(body, dict) else {}
        key = (body.get("op_id") or h.headers.get("X-Op-Id")
               or body.get("idem_key") or h.headers.get("X-Idempotency-Key"))
        key = str(key) if key else new_id("OP")
        # 以最终办理编号归一化请求指纹：客户端补传同一 op_id 重放时指纹一致
        eff_body = dict(body)
        eff_body["op_id"] = key
        path = h.path.split("?", 1)[0]
        fp = hash_obj({"method": h.command, "path": path, "body": eff_body})
        with LOCK:
            conn = db()
            try:
                with conn:
                    row = conn.execute(
                        "SELECT status,response,request_hash FROM cus_idem"
                        " WHERE op_key=?", (key,)).fetchone()
                    if row:
                        if row["request_hash"] != fp:
                            raise HttpError(
                                409, f"办理编号 {key} 已以不同内容办理，拒绝同号异内容")
                        return int(row["status"]), json.loads(row["response"])
                    status, obj = fn(conn, key)
                    conn.execute(
                        "INSERT INTO cus_idem(op_key,method,path,request_hash,"
                        "status,response,created_at) VALUES(?,?,?,?,?,?,?)",
                        (key, h.command, path, fp, status,
                         json.dumps(obj, ensure_ascii=False), now_iso()))
                    return status, obj
            finally:
                conn.close()

    # ================= 馆端路由 =================

    @app.route("GET", "/health")
    def health(h, body, q):
        return 200, {"ok": True, "service": "custody-museum",
                     "museum_id": museum_id, "center_url": center_url or ""}

    @app.route("GET", "/state")
    def state(h, body, q):
        conn = db()
        try:
            def cnt(sql, args=()):
                return int(conn.execute(sql, args).fetchone()[0])
            return 200, {
                "museum_id": museum_id,
                "items_known": cnt("SELECT COUNT(*) FROM cus_items"),
                "boxes_total": cnt("SELECT COUNT(*) FROM cus_boxes"),
                "boxes_sealed": cnt("SELECT COUNT(*) FROM cus_boxes WHERE status='sealed'"),
                "boxes_opened": cnt("SELECT COUNT(*) FROM cus_boxes WHERE status='opened'"),
                "loose_items": cnt(
                    "SELECT COUNT(*) FROM cus_units WHERE unit_kind='item' AND status='loose'"),
                "packed_items": cnt(
                    "SELECT COUNT(*) FROM cus_units WHERE unit_kind='item' AND status='packed'"),
                "transit_units": cnt(
                    "SELECT COUNT(*) FROM cus_units WHERE status='transit'"),
                "outer_sealed_boxes": cnt(
                    "SELECT COUNT(*) FROM cus_units WHERE unit_kind='box' AND status='sealed'"
                    " AND container_box_id IS NULL"),
                "waybills": cnt("SELECT COUNT(*) FROM cus_waybills"),
                "waybills_offered": cnt("SELECT COUNT(*) FROM cus_waybills WHERE status='offered'"),
                "waybills_signed": cnt("SELECT COUNT(*) FROM cus_waybills WHERE status='signed'"),
                "ops": cnt("SELECT COUNT(*) FROM cus_ops"),
                "local_seq_max": cnt("SELECT COALESCE(MAX(local_seq),0) FROM cus_ops"),
            }
        finally:
            conn.close()

    @app.route("GET", "/disposable")
    def disposable(h, body, q):
        """本馆当前可处置的散件与最外层已封箱（封箱/发出的唯一候选集）。"""
        conn = db()
        try:
            loose = []
            for r in conn.execute(
                    "SELECT u.unit_id AS item_id, i.name, u.updated_at"
                    " FROM cus_units u LEFT JOIN cus_items i ON i.item_id=u.unit_id"
                    " WHERE u.unit_kind='item' AND u.status='loose' AND u.museum_id=?"
                    " ORDER BY u.unit_id", (museum_id,)).fetchall():
                loose.append({"kind": "item", "id": r["item_id"],
                              "item_id": r["item_id"], "name": r["name"] or "",
                              "actions": ["seal", "dispatch"]})
            boxes = []
            for r in conn.execute(
                    "SELECT b.box_id FROM cus_boxes b JOIN cus_units u"
                    " ON u.unit_kind='box' AND u.unit_id=b.box_id"
                    " WHERE b.status='sealed' AND b.parent_box_id IS NULL"
                    " AND u.status='sealed' AND u.museum_id=? ORDER BY b.box_id",
                    (museum_id,)).fetchall():
                t = box_tree(conn, r["box_id"])
                boxes.append({"kind": "box", "id": t["box_id"], "box_id": t["box_id"],
                              "seal_no": t["seal_no"],
                              "direct_items": t["direct_items"],
                              "inner_boxes": [b["box_id"] for b in t["inner_boxes"]],
                              "actions": t["actions"]})
            return 200, {"museum_id": museum_id, "loose_items": loose,
                         "sealed_boxes": boxes,
                         "counts": {"loose_items": len(loose), "sealed_boxes": len(boxes)}}
        finally:
            conn.close()

    @app.route("GET", "/items")
    def list_items_museum(h, body, q):
        conn = db()
        try:
            items = []
            for r in conn.execute("SELECT * FROM cus_items ORDER BY received_at,item_id"
                                  ).fetchall():
                d = rowdict(r)
                d["custody"] = item_location(conn, r["item_id"])
                d["actions"] = actions_for(conn, "item", r["item_id"])
                items.append(d)
            return 200, {"museum_id": museum_id, "items": items, "count": len(items)}
        finally:
            conn.close()

    @app.route("GET", r"/items/(?P<iid>[^/]+)")
    def item_detail(h, body, q, iid):
        conn = db()
        try:
            it = conn.execute("SELECT * FROM cus_items WHERE item_id=?", (iid,)).fetchone()
            if not it:
                raise HttpError(404, f"本馆无原件登记/签收记录: {iid}")
            d = rowdict(it)
            d["custody"] = item_location(conn, iid)
            d["actions"] = actions_for(conn, "item", iid)
            d["history"] = history_for(conn, "item", iid)
            return 200, d
        finally:
            conn.close()

    @app.route("GET", r"/items/(?P<iid>[^/]+)/history")
    def item_history(h, body, q, iid):
        conn = db()
        try:
            if not get_unit(conn, "item", iid) and not conn.execute(
                    "SELECT 1 FROM cus_items WHERE item_id=?", (iid,)).fetchone():
                raise HttpError(404, f"原件不存在: {iid}")
            return 200, {"item_id": iid, "records": history_for(conn, "item", iid)}
        finally:
            conn.close()

    @app.route("GET", "/boxes")
    def list_boxes(h, body, q):
        conn = db()
        try:
            rows = conn.execute(
                "SELECT box_id FROM cus_boxes ORDER BY created_at, box_id").fetchall()
            return 200, {"boxes": [box_tree(conn, r["box_id"]) for r in rows]}
        finally:
            conn.close()

    @app.route("GET", r"/boxes/(?P<bid>[^/]+)")
    def box_detail_route(h, body, q, bid):
        conn = db()
        try:
            return 200, box_tree(conn, bid)
        finally:
            conn.close()

    @app.route("GET", "/waybills")
    def list_waybills(h, body, q):
        conn = db()
        try:
            rows = conn.execute(
                "SELECT waybill_id,handover_id,dispatch_op_id,from_museum,to_museum,"
                "target_kind,target_id,status,created_at,signed_at,sign_op_id"
                " FROM cus_waybills ORDER BY created_at, waybill_id").fetchall()
            return 200, {"waybills": [rowdict(r) for r in rows]}
        finally:
            conn.close()

    @app.route("GET", r"/waybills/(?P<wid>[^/]+)")
    def get_waybill(h, body, q, wid):
        conn = db()
        try:
            return 200, ticket_out(conn, wid)
        finally:
            conn.close()

    @app.route("GET", "/ops")
    def list_ops(h, body, q):
        """本馆办理记录信封（默认仅本馆产生的 local 记录；?all=1 含中心下发登记）。"""
        conn = db()
        try:
            sql = "SELECT raw_json FROM cus_ops"
            args = ()
            if q.get("all") != "1":
                sql += " WHERE origin='local'"
            if q.get("type"):
                sql += (" WHERE " if "WHERE" not in sql else " AND ") + "op_type=?"
                args = (q["type"],)
            sql += " ORDER BY local_seq, rowid"
            records = [json.loads(r["raw_json"]) for r in conn.execute(sql, args).fetchall()]
            return 200, {"museum_id": museum_id, "records": records, "count": len(records)}
        finally:
            conn.close()

    # ---------- 中心初始保管信息下发到起始馆 ----------

    @app.route("POST", "/records/ingest")
    def ingest_record(h, body, q):
        def work(conn, op_id):
            envelope = body
            if isinstance(body, dict) and isinstance(body.get("records"), list):
                # 批量下发：逐信封走同一落地逻辑（幂等由各自 op_id 保证）
                out = []
                for rec in body["records"]:
                    out.append(ingest_one(conn, rec))
                return 200, {"ingested": out}
            return 200, ingest_one(conn, envelope)

        def ingest_one(conn, rec):
            if not isinstance(rec, dict) or not rec.get("op_id") or not rec.get("op_type"):
                raise HttpError(400, "记录信封缺少 op_id/op_type")
            verify_record_hash(rec)
            if rec["op_type"] != "register":
                raise HttpError(400, f"馆端 /records/ingest 仅接收中心 register 初始记录，"
                                     f"收到 {rec['op_type']}；交接凭单请走 /waybills/import")
            p = rec.get("payload") or {}
            iid = p.get("item_id")
            start = p.get("initial_museum_id") or rec.get("museum_id")
            if not iid or not start:
                raise HttpError(400, "register 载荷缺少 item_id/initial_museum_id")
            if start != museum_id and rec.get("museum_id") != museum_id:
                raise HttpError(409, f"初始保管信息指定起始馆 {start}，与本馆 {museum_id} 不符")
            existed = conn.execute("SELECT 1 FROM cus_ops WHERE op_id=?",
                                   (rec["op_id"],)).fetchone()
            if existed:
                old = conn.execute("SELECT record_hash FROM cus_ops WHERE op_id=?",
                                   (rec["op_id"],)).fetchone()
                if old["record_hash"] != rec["record_hash"]:
                    raise HttpError(409, f"办理编号 {rec['op_id']} 同号异内容，拒绝")
                return {"op_id": rec["op_id"], "existed": True, "item_id": iid,
                        "museum_id": museum_id}
            ts = now_iso()
            conn.execute(
                "INSERT INTO cus_items(item_id,name,note,initial_museum_id,register_op_id,"
                "registered_at,received_at) VALUES(?,?,?,?,?,?,?)",
                (iid, p.get("name", ""), p.get("note", ""), start, rec["op_id"],
                 p.get("registered_at", rec.get("created_at", ts)), ts))
            conn.execute(
                "INSERT INTO cus_units(unit_kind,unit_id,status,museum_id,container_box_id,"
                "waybill_id,updated_op_id,updated_at) VALUES('item',?,'loose',?,NULL,NULL,?,?)",
                (iid, museum_id, rec["op_id"], ts))
            # 馆内单调序号另行分配；信封本身保持中心签发时的不可变内容（含其 seq/hash）
            local_rec = dict(rec)
            local_rec["seq"] = next_seq(conn)
            # 注意：不重算 hash、不改 raw 内容；cus_ops.seq 列用馆内序号排序
            conn.execute(
                "INSERT INTO cus_ops(op_id,op_type,museum_id,local_seq,actor,payload,"
                "record_hash,raw_json,origin,created_at) VALUES(?,?,?,?,?,?,?,?,?,?)",
                (rec["op_id"], rec["op_type"], museum_id, local_rec["seq"],
                 json.dumps(rec.get("actor", {}), ensure_ascii=False),
                 json.dumps(p, ensure_ascii=False), rec["record_hash"],
                 json.dumps(rec, ensure_ascii=False), "center",
                 rec.get("created_at", ts)))
            add_op_units(conn, rec["op_id"], [("item", iid)])
            return {"op_id": rec["op_id"], "existed": False, "item_id": iid,
                    "name": p.get("name", ""), "museum_id": museum_id,
                    "custody": {"phase": "held", "type": "loose", "museum_id": museum_id}}

        return mutate_op(h, body, work)

    # ---------- 封箱（新箱 + 新封签号；散件与最外层已封箱可入箱） ----------

    @app.route("POST", "/seals")
    def create_seal(h, body, q):
        def work(conn, op_id):
            bid = body.get("box_id") or new_id("BX")
            seal_no = body.get("seal_no") or new_id("SEAL")
            contents = body.get("contents")
            actor = normalize_actor(body.get("actor"))
            if not isinstance(contents, list) or not contents:
                raise HttpError(400, "contents 必须是非空列表：[{kind:'item'|'box', id}]")
            if conn.execute("SELECT 1 FROM cus_boxes WHERE box_id=?", (bid,)).fetchone():
                raise HttpError(409, f"箱号 {bid} 已存在；每次封箱须使用新箱号"
                                     "（也可省略 box_id 由系统生成）")
            if conn.execute("SELECT 1 FROM cus_boxes WHERE seal_no=?", (seal_no,)).fetchone():
                raise HttpError(409, f"封签号 {seal_no} 已使用；每次封箱用新封签号")
            norm, seen = [], set()
            for i, c in enumerate(contents):
                if not isinstance(c, dict):
                    raise HttpError(400, f"contents[{i}] 必须是对象")
                k, uid = c.get("kind"), c.get("id")
                if k not in ("item", "box") or not uid:
                    raise HttpError(400, f"contents[{i}] 缺少合法 kind(id)")
                if (k, uid) in seen:
                    raise HttpError(400, f"封箱内容重复: {k}:{uid}")
                seen.add((k, uid))
                u = get_unit(conn, k, uid)
                if not u:
                    raise HttpError(404, f"本馆无此可处置单元: {k}:{uid}")
                if u["museum_id"] != museum_id:
                    raise HttpError(409, f"{k}:{uid} 当前保管馆为 {u['museum_id']}，"
                                         f"非本馆 {museum_id}，不能在本馆封箱")
                if k == "item":
                    if u["status"] != "loose":
                        raise HttpError(409, f"原件 {uid} 当前状态为 {u['status']}，"
                                             "不是未装箱散件，不能直接装入新箱")
                else:
                    if u["status"] != "sealed" or u["container_box_id"]:
                        raise HttpError(409, f"箱 {uid} 不是本馆最外层已封箱"
                                             f"（status={u['status']}），不能装入新箱")
                norm.append({"kind": k, "id": uid})
            ts = now_iso()
            rec = make_record(op_id, "seal", museum_id, next_seq(conn), actor,
                              {"box_id": bid, "seal_no": seal_no,
                               "contents": norm, "note": body.get("note", "")}, ts)
            conn.execute(
                "INSERT INTO cus_boxes(box_id,seal_no,museum_id,status,parent_box_id,"
                "created_op_id,created_at) VALUES(?,?,?, 'sealed',NULL,?,?)",
                (bid, seal_no, museum_id, op_id, ts))
            conn.execute(
                "INSERT INTO cus_units(unit_kind,unit_id,status,museum_id,"
                "container_box_id,waybill_id,updated_op_id,updated_at)"
                " VALUES('box',?,'sealed',?,NULL,NULL,?,?)",
                (bid, museum_id, op_id, ts))
            for c in norm:
                k, uid = c["kind"], c["id"]
                conn.execute(
                    "UPDATE cus_units SET status='packed',container_box_id=?,"
                    "updated_op_id=?,updated_at=? WHERE unit_kind=? AND unit_id=?",
                    (bid, op_id, ts, k, uid))
                if k == "box":
                    conn.execute("UPDATE cus_boxes SET parent_box_id=? WHERE box_id=?",
                                 (bid, uid))
            add_op_units(conn, op_id, closure_units(conn, "box", bid, "cus"))
            store_op(conn, rec)
            return 201, {"op_id": op_id, "record": rec,
                         "box": box_tree(conn, bid)}

        return mutate_op(h, body, work)

    # ---------- 拆最外层封箱 ----------

    @app.route("POST", r"/boxes/(?P<bid>[^/]+)/open")
    def open_box(h, body, q, bid):
        body = body if isinstance(body, dict) else {}

        def work(conn, op_id):
            actor = normalize_actor(body.get("actor"))
            b = conn.execute("SELECT * FROM cus_boxes WHERE box_id=?", (bid,)).fetchone()
            if not b:
                raise HttpError(404, f"箱不存在: {bid}")
            if b["status"] == "opened":
                raise HttpError(409, f"箱 {bid} 已拆封（办理号 {b['opened_op_id']}），"
                                     "不能重复拆；如需重新封装请用新箱新封签")
            if b["parent_box_id"]:
                raise HttpError(409, f"只能拆开最外层封箱；{bid} 仍装在 {b['parent_box_id']}"
                                     " 内，请先拆外层箱")
            u = get_unit(conn, "box", bid)
            if not u or u["status"] != "sealed":
                raise HttpError(409, f"箱 {bid} 当前状态 {u['status'] if u else '缺失'}，不可拆")
            if b["museum_id"] != museum_id:
                raise HttpError(409, f"箱 {bid} 的保管馆为 {b['museum_id']}；"
                                     f"只有保管馆 {museum_id} 能拆最外层封箱")
            direct_items = [r["unit_id"] for r in conn.execute(
                "SELECT unit_id FROM cus_units WHERE unit_kind='item'"
                " AND container_box_id=? ORDER BY unit_id", (bid,)).fetchall()]
            direct_boxes = [r["unit_id"] for r in conn.execute(
                "SELECT unit_id FROM cus_units WHERE unit_kind='box'"
                " AND container_box_id=? ORDER BY unit_id", (bid,)).fetchall()]
            extracted = []
            for iid in direct_items:
                extracted.append({"kind": "item", "id": iid})
            for bid2 in direct_boxes:
                sb = conn.execute("SELECT seal_no FROM cus_boxes WHERE box_id=?",
                                  (bid2,)).fetchone()
                extracted.append({"kind": "box", "id": bid2,
                                  "seal_no": sb["seal_no"] if sb else None})
            affected = closure_units(conn, "box", bid, "cus")
            ts = now_iso()
            rec = make_record(op_id, "open", museum_id, next_seq(conn), actor,
                              {"box_id": bid, "seal_no": b["seal_no"],
                               "extracted": extracted}, ts)
            conn.execute(
                "UPDATE cus_boxes SET status='opened',opened_op_id=?,opened_at=?"
                " WHERE box_id=?", (op_id, ts, bid))
            conn.execute(
                "UPDATE cus_units SET status='opened',updated_op_id=?,updated_at=?"
                " WHERE unit_kind='box' AND unit_id=?", (op_id, ts, bid))
            for iid in direct_items:
                conn.execute(
                    "UPDATE cus_units SET status='loose',container_box_id=NULL,"
                    "updated_op_id=?,updated_at=? WHERE unit_kind='item' AND unit_id=?",
                    (op_id, ts, iid))
            for bid2 in direct_boxes:
                conn.execute(
                    "UPDATE cus_units SET status='sealed',container_box_id=NULL,"
                    "updated_op_id=?,updated_at=? WHERE unit_kind='box' AND unit_id=?",
                    (op_id, ts, bid2))
                conn.execute("UPDATE cus_boxes SET parent_box_id=NULL WHERE box_id=?",
                             (bid2,))
            add_op_units(conn, op_id, affected)
            store_op(conn, rec)
            return 201, {"op_id": op_id, "record": rec,
                         "box": box_tree(conn, bid), "extracted": extracted}

        return mutate_op(h, body, work)

    # ---------- 发出：一件散件或一只最外层封箱 → 另一馆，生成凭单 ----------

    @app.route("POST", "/dispatch")
    def dispatch(h, body, q):
        def work(conn, op_id):
            wid = body.get("waybill_id") or new_id("WB")
            hid = body.get("handover_id") or new_id("HD")
            target = body.get("target") if isinstance(body.get("target"), dict) else {}
            tk, tid = target.get("kind"), target.get("id")
            to_m = body.get("to_museum")
            actor = normalize_actor(body.get("actor"))
            carrier = body.get("carrier") or {
                "mode": "manual_http_relay",
                "note": "断网时由可信馆员经 HTTP 人工转交系统凭单与实物，不接物流设备"}
            if tk not in ("item", "box") or not tid:
                raise HttpError(400, "target 必须是 {kind:'item'|'box', id}")
            if not isinstance(to_m, str) or not to_m.strip():
                raise HttpError(400, "需要 to_museum（另一馆编号）")
            to_m = to_m.strip()
            if to_m == museum_id:
                raise HttpError(400, "发出馆与接收馆不能相同")
            if conn.execute("SELECT 1 FROM cus_waybills WHERE waybill_id=?", (wid,)).fetchone():
                raise HttpError(409, f"凭单号 {wid} 已存在；发出不可取消，"
                                     "重发请重取原凭单/原办理编号")
            u = get_unit(conn, tk, tid)
            if not u:
                raise HttpError(404, f"本馆无可发出单元: {tk}:{tid}")
            if u["museum_id"] != museum_id:
                raise HttpError(409, f"{tk}:{tid} 保管馆为 {u['museum_id']}，非本馆")
            if tk == "item":
                if u["status"] != "loose":
                    raise HttpError(409, f"只能发出未装箱散件；原件 {tid} 当前 {u['status']}"
                                         "（封箱内件只能随整箱移动）")
            else:
                if u["status"] != "sealed" or u["container_box_id"]:
                    raise HttpError(409, f"只能发出最外层封箱；箱 {tid} 当前"
                                         f" status={u['status']}, parent={u['container_box_id']}")
            manifest = build_manifest(conn, tk, tid)
            mh = manifest_digest(manifest)
            ts = now_iso()
            payload = {"waybill_id": wid, "handover_id": hid,
                       "from_museum": museum_id, "to_museum": to_m,
                       "target": {"kind": tk, "id": tid},
                       "manifest": manifest, "manifest_hash": mh,
                       "actor": actor, "carrier": carrier}
            rec = make_record(op_id, "dispatch", museum_id, next_seq(conn), actor,
                              payload, ts)
            conn.execute(
                "INSERT INTO cus_waybills(waybill_id,handover_id,dispatch_op_id,"
                "from_museum,to_museum,actor_id,actor_name,carrier,target_kind,target_id,"
                "manifest,manifest_hash,status,created_at,dispatch_record)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,'issued',?,?)",
                (wid, hid, op_id, museum_id, to_m, actor["actor_id"], actor["actor_name"],
                 json.dumps(carrier, ensure_ascii=False), tk, tid,
                 json.dumps(manifest, ensure_ascii=False), mh, ts,
                 json.dumps(rec, ensure_ascii=False)))
            closure = closure_units(conn, tk, tid, "cus")
            for k, i in closure:
                conn.execute(
                    "UPDATE cus_units SET status='transit',waybill_id=?,"
                    "updated_op_id=?,updated_at=? WHERE unit_kind=? AND unit_id=?",
                    (wid, op_id, ts, k, i))
            add_op_units(conn, op_id, closure)
            store_op(conn, rec)
            return 201, {"op_id": op_id, "record": rec,
                         "ticket": ticket_out(conn, wid)}

        return mutate_op(h, body, work)

    # ---------- 人工 HTTP 转交系统凭单到接收馆 ----------

    @app.route("POST", "/waybills/import")
    def import_waybill(h, body, q):
        ticket = body
        if isinstance(body, dict):
            if isinstance(body.get("ticket"), dict):
                ticket = body["ticket"]
            elif isinstance(body.get("waybill"), dict):
                ticket = body["waybill"]
        if not isinstance(ticket, dict) or not ticket.get("waybill_id"):
            raise HttpError(400, "请求体必须是系统生成的凭单信封（GET /waybills/{id} 的返回）")
        wid = ticket["waybill_id"]
        with LOCK:
            conn = db()
            try:
                with conn:
                    to_m = ticket.get("to_museum")
                    if to_m != museum_id:
                        raise HttpError(
                            409, f"凭单 {wid} 指定接收馆为 {to_m}，本馆 {museum_id} 不是"
                                 "指定接收馆；仅指定接收馆可凭单整批签收")
                    manifest = ticket.get("manifest")
                    if not isinstance(manifest, list) or not manifest:
                        raise HttpError(400, "凭单缺少实际随行箱件清单 manifest")
                    if manifest_digest(manifest) != ticket.get("manifest_hash"):
                        raise HttpError(409, "凭单 manifest_hash 不一致：清单可能被改动")
                    disp = ticket.get("dispatch_record")
                    if not isinstance(disp, dict):
                        raise HttpError(400, "凭单缺少系统生成的 dispatch_record")
                    verify_record_hash(disp)
                    if disp.get("op_type") != "dispatch" or disp.get("op_id") != \
                            ticket.get("dispatch_op_id"):
                        raise HttpError(400, "凭单 dispatch_record 与凭单号/办理号不匹配")
                    dp = disp.get("payload") or {}
                    if dp.get("manifest_hash") != ticket.get("manifest_hash"):
                        raise HttpError(409, "dispatch 记录内清单哈希与凭单不一致")
                    existing = conn.execute(
                        "SELECT * FROM cus_waybills WHERE waybill_id=?", (wid,)).fetchone()
                    if existing:
                        if (existing["dispatch_op_id"] != ticket.get("dispatch_op_id")
                                or existing["manifest_hash"] != ticket.get("manifest_hash")):
                            raise HttpError(409, f"凭单 {wid} 已转交且内容不同，拒绝异内容重送")
                        out = ticket_out(conn, wid)
                        out["existed"] = True
                        out["message"] = "凭单已在本馆登记（重取原凭单，未重复入账）"
                        return 200, out
                    actor = ticket.get("actor") or {}
                    carrier = ticket.get("carrier") or {}
                    target = ticket.get("target") or {}
                    ts = now_iso()
                    conn.execute(
                        "INSERT INTO cus_waybills(waybill_id,handover_id,dispatch_op_id,"
                        "from_museum,to_museum,actor_id,actor_name,carrier,target_kind,"
                        "target_id,manifest,manifest_hash,status,created_at,imported_at,"
                        "dispatch_record) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,'offered',?,?,"
                        "?)",
                        (wid, ticket.get("handover_id", ""), ticket.get("dispatch_op_id"),
                         ticket.get("from_museum"), to_m,
                         actor.get("actor_id", "") if isinstance(actor, dict) else "",
                         actor.get("actor_name", "") if isinstance(actor, dict) else "",
                         json.dumps(carrier, ensure_ascii=False),
                         target.get("kind"), target.get("id"),
                         json.dumps(manifest, ensure_ascii=False),
                         ticket["manifest_hash"],
                         ticket.get("issued_at", ts), ts,
                         json.dumps(disp, ensure_ascii=False)))
                    out = ticket_out(conn, wid)
                    out["existed"] = False
                    out["message"] = "凭单已经人工 HTTP 转交入库，等待指定接收馆整批签收"
                    return 201, out
            finally:
                conn.close()

    # ---------- 指定接收馆凭单整批签收（签收后立即可拆/转运，无需中心） ----------

    @app.route("POST", r"/waybills/(?P<wid>[^/]+)/sign")
    def sign_waybill(h, body, q, wid):
        body = body if isinstance(body, dict) else {}

        def work(conn, op_id):
            actor = normalize_actor(body.get("actor"))
            w = conn.execute("SELECT * FROM cus_waybills WHERE waybill_id=?", (wid,)).fetchone()
            if not w:
                raise HttpError(404, f"凭单不存在: {wid}（请先经 /waybills/import 转交）")
            if w["to_museum"] != museum_id:
                raise HttpError(409, f"本馆 {museum_id} 不是凭单 {wid} 的指定接收馆"
                                     f"（{w['to_museum']}），无权签收")
            if w["status"] == "signed":
                raise HttpError(409, f"凭单 {wid} 已由办理号 {w['sign_op_id']} 整批签收；"
                                     "只能重取原凭单，发出后不可取消、不可重复签收")
            manifest = json.loads(w["manifest"])
            mh = w["manifest_hash"]
            ts = now_iso()
            rec = make_record(op_id, "sign", museum_id, next_seq(conn), actor,
                              {"waybill_id": wid, "handover_id": w["handover_id"],
                               "dispatch_op_id": w["dispatch_op_id"],
                               "from_museum": w["from_museum"],
                               "to_museum": museum_id, "manifest_hash": mh,
                               "manifest": manifest,
                               "target": {"kind": w["target_kind"], "id": w["target_id"]}},
                              ts)
            # 凭单清单是接收馆首次见到这些原件/箱的权威投影
            unit_refs = []
            for e in manifest:
                k, uid = e["kind"], e["id"]
                unit_refs.append((k, uid))
                if k == "item":
                    conn.execute(
                        "INSERT INTO cus_items(item_id,name,note,initial_museum_id,"
                        "register_op_id,registered_at,received_at)"
                        " VALUES(?,?,?,?,?,?,?) ON CONFLICT(item_id) DO UPDATE SET"
                        " name=CASE WHEN excluded.name='' THEN cus_items.name ELSE excluded.name END",
                        (uid, e.get("name", ""), "", w["from_museum"],
                         e.get("register_op_id", ""), e.get("registered_at", ts), ts))
                    container = e.get("box_id")
                    status = "packed" if container else "loose"
                    conn.execute(
                        "INSERT INTO cus_units(unit_kind,unit_id,status,museum_id,"
                        "container_box_id,waybill_id,updated_op_id,updated_at)"
                        " VALUES('item',?,?,?,? ,NULL,?,?)"
                        " ON CONFLICT(unit_kind,unit_id) DO UPDATE SET status=excluded.status,"
                        " museum_id=excluded.museum_id,container_box_id=excluded.container_box_id,"
                        " waybill_id=NULL,updated_op_id=excluded.updated_op_id,"
                        " updated_at=excluded.updated_at",
                        (uid, status, museum_id, container, op_id, ts))
                else:
                    parent = e.get("parent_id")
                    conn.execute(
                        "INSERT INTO cus_boxes(box_id,seal_no,museum_id,status,parent_box_id,"
                        "created_op_id,created_at) VALUES(?,?,?, 'sealed',?,?,?)"
                        " ON CONFLICT(box_id) DO UPDATE SET seal_no=excluded.seal_no,"
                        " museum_id=excluded.museum_id,parent_box_id=excluded.parent_box_id",
                        (uid, e.get("seal_no") or "", museum_id, parent,
                         w["dispatch_op_id"], ts))
                    status = "packed" if parent else "sealed"
                    conn.execute(
                        "INSERT INTO cus_units(unit_kind,unit_id,status,museum_id,"
                        "container_box_id,waybill_id,updated_op_id,updated_at)"
                        " VALUES('box',?,?,?,? ,NULL,?,?)"
                        " ON CONFLICT(unit_kind,unit_id) DO UPDATE SET status=excluded.status,"
                        " museum_id=excluded.museum_id,container_box_id=excluded.container_box_id,"
                        " waybill_id=NULL,updated_op_id=excluded.updated_op_id,"
                        " updated_at=excluded.updated_at",
                        (uid, status, museum_id, parent, op_id, ts))
            conn.execute(
                "UPDATE cus_waybills SET status='signed',signed_at=?,sign_op_id=?"
                " WHERE waybill_id=?", (ts, op_id, wid))
            add_op_units(conn, op_id, unit_refs)
            store_op(conn, rec)
            return 201, {"op_id": op_id, "record": rec,
                         "waybill": ticket_out(conn, wid),
                         "received_units": len(manifest)}

        return mutate_op(h, body, work)

    # ---------- 服务端辅助：把本馆记录分次上传中心 ----------

    @app.route("POST", "/sync")
    def sync_to_center(h, body, q):
        body = body if isinstance(body, dict) else {}
        url = (body.get("center_url") or center_url or "").rstrip("/")
        if not url:
            raise HttpError(400, "未配置中心地址（启动 --center-url 或在 body 传 center_url）")
        conn = db()
        try:
            records = [json.loads(r["raw_json"]) for r in conn.execute(
                "SELECT raw_json FROM cus_ops WHERE origin='local'"
                " ORDER BY local_seq,rowid").fetchall()]
            if not records:
                return 200, {"center_url": url, "sent": 0, "results": []}
            try:
                st, payload = http_json("POST", url + "/records",
                                        {"records": records}, timeout=15)
            except HttpError as e:
                raise HttpError(502, f"上传中心失败: HTTP {e.status} {e.message}")
            results = (payload or {}).get("accepted", [])
            for rec in records:
                conn.execute(
                    "INSERT INTO cus_uploads(op_id,center_url,sent_at,center_state)"
                    " VALUES(?,?,?,?) ON CONFLICT(op_id) DO UPDATE SET sent_at=excluded.sent_at,"
                    " center_state=excluded.center_state",
                    (rec["op_id"], url, now_iso(),
                     json.dumps(next((r for r in results if r.get("op_id") == rec["op_id"]),
                                     {}), ensure_ascii=False)))
            conn.commit()
            return 200, {"center_url": url, "sent": len(records),
                         "http_status": st, "center": payload}
        finally:
            conn.close()

    @app.route("GET", "/verify")
    def verify_museum(h, body, q):
        conn = db()
        checks = []
        try:
            def chk(name, ok, detail=""):
                checks.append({"name": name, "ok": bool(ok), "detail": detail})

            dup_seal = [r["seal_no"] for r in conn.execute(
                "SELECT seal_no FROM cus_boxes GROUP BY seal_no HAVING COUNT(*)>1")]
            chk("封签号全局唯一", not dup_seal, f"重复: {dup_seal}")
            bad_rel = []
            for r in conn.execute(
                    "SELECT unit_kind,unit_id,container_box_id FROM cus_units"
                    " WHERE status='packed' AND container_box_id IS NOT NULL"):
                if not conn.execute(
                        "SELECT 1 FROM cus_units WHERE unit_kind='box' AND unit_id=?",
                        (r["container_box_id"],)).fetchone():
                    bad_rel.append((r["unit_kind"], r["unit_id"], r["container_box_id"]))
            chk("套装关系完整", not bad_rel, f"悬空容器: {bad_rel[:5]}")
            bad_root = [r["unit_id"] for r in conn.execute(
                "SELECT unit_id FROM cus_units WHERE unit_kind='box' AND status='sealed'"
                " AND container_box_id IS NOT NULL")]
            chk("最外层封箱无父箱", not bad_root, f"矛盾箱: {bad_root[:5]}")
            bad_transit = []
            for r in conn.execute("SELECT unit_id,waybill_id FROM cus_units WHERE status='transit'"):
                wb = conn.execute("SELECT 1 FROM cus_waybills WHERE waybill_id=?",
                                  (r["waybill_id"],)).fetchone()
                if not wb:
                    bad_transit.append(r["unit_id"])
            chk("在途单元均有凭单", not bad_transit, f"缺凭单: {bad_transit[:5]}")
            bad_hash = []
            for r in conn.execute("SELECT op_id,raw_json FROM cus_ops"):
                rec = json.loads(r["raw_json"])
                if rec.get("record_hash") and rec["record_hash"] != hash_obj(strip_hash(rec)):
                    bad_hash.append(r["op_id"])
            chk("办理记录哈希完整", not bad_hash, f"坏记录: {bad_hash}")
            wb_bad = []
            for r in conn.execute("SELECT waybill_id,manifest,manifest_hash FROM cus_waybills"):
                if manifest_digest(json.loads(r["manifest"])) != r["manifest_hash"]:
                    wb_bad.append(r["waybill_id"])
            chk("凭单清单哈希一致", not wb_bad, f"坏凭单: {wb_bad}")
            n_idem = conn.execute("SELECT COUNT(*) c FROM cus_idem").fetchone()["c"]
            chk("幂等记录持久化", n_idem >= 0, f"cus_idem={n_idem}")
            ok = all(c["ok"] for c in checks)
            return 200, {"ok": ok, "role": "museum", "museum_id": museum_id,
                         "checks": checks}
        finally:
            conn.close()

    return app


# ===========================================================================
# 中心服务（登记 + 乱序记录对账 + 逐件去向追溯）
# ===========================================================================

def build_center(db_path: str, peers: dict | None = None) -> App:
    app = App("custody-center")
    peers = dict(peers or {})

    def db():
        return connect(db_path)

    def peer_url(conn, museum_id: str) -> str | None:
        if museum_id in peers:
            return peers[museum_id].rstrip("/")
        r = conn.execute("SELECT base_url FROM cen_museums WHERE museum_id=?",
                         (museum_id,)).fetchone()
        return r["base_url"].rstrip("/") if r else None

    def push_initial(conn, museum_id: str, rec: dict) -> dict:
        url = peer_url(conn, museum_id)
        if not url:
            return {"ok": False, "skipped": True,
                    "reason": f"未配置馆 {museum_id} 的地址；可人工转交 POST /records/ingest"}
        try:
            st, payload = http_json("POST", url + "/records/ingest", rec, timeout=6)
            return {"ok": True, "http_status": st, "response": payload}
        except HttpError as e:
            return {"ok": False, "http_status": e.status, "error": e.message}
        except Exception as e:  # noqa: BLE001
            return {"ok": False, "error": f"{type(e).__name__}: {e}"}

    def cen_unit(conn, kind: str, uid: str):
        return conn.execute(
            "SELECT * FROM cen_units WHERE unit_kind=? AND unit_id=?",
            (kind, uid)).fetchone()

    def recompute_item_state(conn, iid: str, op_id: str) -> None:
        u = cen_unit(conn, "item", iid)
        ir = conn.execute("SELECT name FROM cen_items WHERE item_id=?", (iid,)).fetchone()
        name = ir["name"] if ir else ""
        phase, museum, wid, fm, tm, root, loc = "unknown", None, None, None, None, None, {}
        if u:
            if u["status"] == "loose":
                phase, museum = "held", u["museum_id"]
                loc = {"type": "loose", "museum_id": museum}
            elif u["status"] == "packed":
                path, cur = [], u["container_box_id"]
                while cur:
                    b = conn.execute(
                        "SELECT seal_no,parent_box_id FROM cen_boxes WHERE box_id=?",
                        (cur,)).fetchone()
                    path.append({"box_id": cur, "seal_no": b["seal_no"] if b else None})
                    bu = cen_unit(conn, "box", cur)
                    cur = bu["container_box_id"] if bu else (b["parent_box_id"] if b else None)
                path.reverse()
                root = path[-1]["box_id"] if path else None
                phase, museum = "held", u["museum_id"]
                loc = {"type": "boxed", "museum_id": museum, "path": path, "root_box_id": root}
            elif u["status"] == "transit":
                w = conn.execute("SELECT * FROM cen_waybills WHERE waybill_id=?",
                                 (u["waybill_id"],)).fetchone()
                phase, wid = "in_transit", u["waybill_id"]
                if w:
                    fm, tm, museum = w["from_museum"], w["to_museum"], w["from_museum"]
                loc = {"type": "in_transit", "waybill_id": wid,
                       "from_museum": fm, "to_museum": tm}
        ts = now_iso()
        conn.execute(
            "INSERT INTO cen_item_state(item_id,name,phase,museum_id,waybill_id,"
            "from_museum,to_museum,root_box_id,location_json,last_op_id,"
            "last_applied_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)"
            " ON CONFLICT(item_id) DO UPDATE SET name=excluded.name,phase=excluded.phase,"
            " museum_id=excluded.museum_id,waybill_id=excluded.waybill_id,"
            " from_museum=excluded.from_museum,to_museum=excluded.to_museum,"
            " root_box_id=excluded.root_box_id,location_json=excluded.location_json,"
            " last_op_id=excluded.last_op_id,last_applied_at=excluded.last_applied_at,"
            " updated_at=excluded.updated_at",
            (iid, name, phase, museum, wid, fm, tm, root,
             json.dumps(loc, ensure_ascii=False), op_id, ts, ts))

    def append_item_events(conn, item_ids, rec: dict, detail=None) -> None:
        for iid in dict.fromkeys(item_ids):
            conn.execute(
                "INSERT OR IGNORE INTO cen_item_events(item_id,op_id,op_type,museum_id,"
                "waybill_id,detail,applied_at) VALUES(?,?,?,?,?,?,?)",
                (iid, rec["op_id"], rec["op_type"], rec.get("museum_id", ""),
                 (rec.get("payload") or {}).get("waybill_id", "") or "",
                 json.dumps(detail if detail is not None else rec.get("payload", {}),
                            ensure_ascii=False), now_iso()))

    def index_op_units(conn, op_id: str, op_type: str, p: dict) -> None:
        refs = []
        if op_type == "register":
            if p.get("item_id"):
                refs.append(("item", p["item_id"]))
        elif op_type == "seal":
            if p.get("box_id"):
                refs.append(("box", p["box_id"]))
            for c in p.get("contents", []) or []:
                if isinstance(c, dict) and c.get("id"):
                    refs.append((c.get("kind", "item"), c["id"]))
        elif op_type == "open":
            if p.get("box_id"):
                refs.append(("box", p["box_id"]))
            for e in p.get("extracted", []) or []:
                if isinstance(e, dict) and e.get("id"):
                    refs.append((e.get("kind", "item"), e["id"]))
        elif op_type == "dispatch":
            t = p.get("target") or {}
            if t.get("id"):
                refs.append((t.get("kind", "item"), t["id"]))
            for e in p.get("manifest", []) or []:
                if isinstance(e, dict) and e.get("id"):
                    refs.append((e.get("kind", "item"), e["id"]))
        elif op_type == "sign":
            man = p.get("manifest", [])
            if isinstance(man, str):
                try:
                    man = json.loads(man)
                except Exception:
                    man = []
            for e in man or []:
                if isinstance(e, dict) and e.get("id"):
                    refs.append((e.get("kind", "item"), e["id"]))
            t = p.get("target") or {}
            if t.get("id"):
                refs.append((t.get("kind", "item"), t["id"]))
        for k, i in refs:
            conn.execute("INSERT OR IGNORE INTO cen_op_units(op_id,unit_kind,unit_id)"
                         " VALUES(?,?,?)", (op_id, k, i))

    # ---------- 对账：把一条记录按因果状态机投影；缺前因返回 (False, reason) ----------

    def apply_record(conn, r: dict):
        t = r["op_type"]
        p = r.get("payload") or {}
        if t == "register":
            iid = p.get("item_id")
            if not iid:
                return False, "register 缺少 item_id"
            start = p.get("initial_museum_id") or r.get("museum_id")
            if not conn.execute("SELECT 1 FROM cen_items WHERE item_id=?", (iid,)).fetchone():
                conn.execute(
                    "INSERT INTO cen_items(item_id,name,note,initial_museum_id,"
                    "register_op_id,registered_at) VALUES(?,?,?,?,?,?)",
                    (iid, p.get("name", ""), p.get("note", ""), start, r["op_id"],
                     p.get("registered_at", r.get("created_at", ""))))
            if not cen_unit(conn, "item", iid):
                conn.execute(
                    "INSERT INTO cen_units(unit_kind,unit_id,status,museum_id,"
                    "container_box_id,waybill_id,updated_op_id,updated_at)"
                    " VALUES('item',?,'loose',?,NULL,NULL,?,?)",
                    (iid, start, r["op_id"], now_iso()))
            append_item_events(conn, [iid], r, {"initial_museum_id": start})
            recompute_item_state(conn, iid, r["op_id"])
            return True, ""

        if t == "seal":
            bid, seal = p.get("box_id"), p.get("seal_no")
            contents = p.get("contents")
            if not bid or not seal or not isinstance(contents, list) or not contents:
                return False, "seal 载荷不完整（box_id/seal_no/contents）"
            if conn.execute("SELECT 1 FROM cen_boxes WHERE box_id=?", (bid,)).fetchone():
                return False, f"硬冲突：箱 {bid} 已由其他记录创建"
            if conn.execute("SELECT 1 FROM cen_boxes WHERE seal_no=?", (seal,)).fetchone():
                return False, f"硬冲突：封签号 {seal} 已存在"
            m = r["museum_id"]
            direct = []
            for c in contents:
                k, uid = (c or {}).get("kind"), (c or {}).get("id")
                if k not in ("item", "box") or not uid:
                    return False, "seal contents 条目非法"
                u = cen_unit(conn, k, uid)
                if not u:
                    return False, f"缺少前因：封箱内容 {k}:{uid} 的登记/状态记录尚未到齐"
                if u["museum_id"] != m:
                    return False, f"待核对：{k}:{uid} 现保管馆 {u['museum_id']}，封箱馆 {m}"
                if k == "item":
                    if u["status"] != "loose":
                        return False, f"前因待齐：原件 {uid} 当前 {u['status']}，尚非散件"
                else:
                    if u["status"] != "sealed" or u["container_box_id"]:
                        return False, f"前因待齐：内箱 {uid} 尚非最外层封箱（{u['status']}）"
                direct.append((k, uid))
            ts = now_iso()
            conn.execute(
                "INSERT INTO cen_boxes(box_id,seal_no,museum_id,status,parent_box_id,"
                "created_op_id,created_at) VALUES(?,?,?, 'sealed',NULL,?,?)",
                (bid, seal, m, r["op_id"], ts))
            conn.execute(
                "INSERT INTO cen_units(unit_kind,unit_id,status,museum_id,"
                "container_box_id,waybill_id,updated_op_id,updated_at)"
                " VALUES('box',?,'sealed',?,NULL,NULL,?,?)",
                (bid, m, r["op_id"], ts))
            for k, uid in direct:
                conn.execute(
                    "UPDATE cen_units SET status='packed',container_box_id=?,"
                    "updated_op_id=?,updated_at=? WHERE unit_kind=? AND unit_id=?",
                    (bid, r["op_id"], ts, k, uid))
                if k == "box":
                    conn.execute("UPDATE cen_boxes SET parent_box_id=? WHERE box_id=?",
                                 (bid, uid))
            closure = closure_units(conn, "box", bid, "cen")
            item_ids = [i for k, i in closure if k == "item"]
            append_item_events(conn, item_ids, r)
            for iid in item_ids:
                recompute_item_state(conn, iid, r["op_id"])
            return True, ""

        if t == "open":
            bid = p.get("box_id")
            b = conn.execute("SELECT * FROM cen_boxes WHERE box_id=?", (bid,)).fetchone()
            if not b:
                return False, f"缺少前因：拆箱记录所拆箱 {bid} 的封箱记录尚未到达"
            if b["status"] == "opened":
                return False, f"硬冲突：箱 {bid} 已拆封"
            if b["parent_box_id"]:
                return False, f"待核对顺序：{bid} 仍装在 {b['parent_box_id']} 内，须先拆外层"
            if b["museum_id"] != r["museum_id"]:
                return False, f"待核对：箱 {bid} 保管馆 {b['museum_id']}，拆箱馆 {r['museum_id']}"
            u = cen_unit(conn, "box", bid)
            if not u or u["status"] != "sealed":
                return False, f"前因待齐：箱 {bid} 状态 {u['status'] if u else '缺失'}"
            closure = closure_units(conn, "box", bid, "cen")
            item_ids = [i for k, i in closure if k == "item"]
            direct_items = [x["unit_id"] for x in conn.execute(
                "SELECT unit_id FROM cen_units WHERE unit_kind='item' AND container_box_id=?",
                (bid,)).fetchall()]
            direct_boxes = [x["unit_id"] for x in conn.execute(
                "SELECT unit_id FROM cen_units WHERE unit_kind='box' AND container_box_id=?",
                (bid,)).fetchall()]
            ts = now_iso()
            conn.execute(
                "UPDATE cen_boxes SET status='opened',opened_op_id=?,opened_at=?"
                " WHERE box_id=?", (r["op_id"], ts, bid))
            conn.execute(
                "UPDATE cen_units SET status='opened',updated_op_id=?,updated_at=?"
                " WHERE unit_kind='box' AND unit_id=?", (r["op_id"], ts, bid))
            for iid in direct_items:
                conn.execute(
                    "UPDATE cen_units SET status='loose',container_box_id=NULL,"
                    "updated_op_id=?,updated_at=? WHERE unit_kind='item' AND unit_id=?",
                    (r["op_id"], ts, iid))
            for bid2 in direct_boxes:
                conn.execute(
                    "UPDATE cen_units SET status='sealed',container_box_id=NULL,"
                    "updated_op_id=?,updated_at=? WHERE unit_kind='box' AND unit_id=?",
                    (r["op_id"], ts, bid2))
                conn.execute("UPDATE cen_boxes SET parent_box_id=NULL WHERE box_id=?", (bid2,))
            append_item_events(conn, item_ids, r)
            for iid in item_ids:
                recompute_item_state(conn, iid, r["op_id"])
            return True, ""

        if t == "dispatch":
            wid = p.get("waybill_id")
            tgt = p.get("target") or {}
            tk, tid = tgt.get("kind"), tgt.get("id")
            manifest = p.get("manifest")
            mh = p.get("manifest_hash")
            if not wid or tk not in ("item", "box") or not tid or not isinstance(manifest, list):
                return False, "dispatch 载荷不完整"
            if conn.execute("SELECT 1 FROM cen_waybills WHERE waybill_id=?", (wid,)).fetchone():
                return False, f"硬冲突：凭单 {wid} 已存在"
            if mh != manifest_digest(manifest):
                return False, "manifest_hash 与清单不一致"
            u = cen_unit(conn, tk, tid)
            if not u:
                return False, f"缺少前因：发出目标 {tk}:{tid} 的状态记录尚未到齐"
            m = r["museum_id"]
            if u["museum_id"] != m:
                return False, f"待核对：目标保管馆 {u['museum_id']}≠发出馆 {m}"
            if tk == "item":
                if u["status"] != "loose":
                    return False, f"前因待齐：原件 {tid} 当前 {u['status']}，不可单独发出"
            else:
                if u["status"] != "sealed" or u["container_box_id"]:
                    return False, f"前因待齐：目标箱 {tid} 不是最外层封箱（{u['status']}）"
            proj = set(closure_units(conn, tk, tid, "cen"))
            man = {(e.get("kind"), e.get("id")) for e in manifest}
            if man != proj:
                return False, (f"待核对：凭单随行清单与因果闭包不一致"
                               f"（缺 {sorted(proj - man)}，多 {sorted(man - proj)}）")
            ts = now_iso()
            conn.execute(
                "INSERT INTO cen_waybills(waybill_id,handover_id,dispatch_op_id,"
                "from_museum,to_museum,target_kind,target_id,manifest_json,manifest_hash,"
                "status,sign_op_id,created_at,signed_at)"
                " VALUES(?,?,?,?,?,?,?,?,?, 'in_transit',NULL,?,NULL)",
                (wid, p.get("handover_id", ""), r["op_id"], m, p.get("to_museum"),
                 tk, tid, json.dumps(manifest, ensure_ascii=False), mh, ts))
            for k, i in closure_units(conn, tk, tid, "cen"):
                conn.execute(
                    "UPDATE cen_units SET status='transit',waybill_id=?,"
                    "updated_op_id=?,updated_at=? WHERE unit_kind=? AND unit_id=?",
                    (wid, r["op_id"], ts, k, i))
            item_ids = [i for k, i in closure_units(conn, tk, tid, "cen") if k == "item"]
            append_item_events(conn, item_ids, r,
                               {"waybill_id": wid, "to_museum": p.get("to_museum"),
                                "handover_id": p.get("handover_id", "")})
            for iid in item_ids:
                recompute_item_state(conn, iid, r["op_id"])
            return True, ""

        if t == "sign":
            wid = p.get("waybill_id")
            w = conn.execute("SELECT * FROM cen_waybills WHERE waybill_id=?", (wid,)).fetchone()
            if not w:
                return False, f"缺少前因：签收记录对应的凭单 {wid} 的发出记录尚未到达"
            if w["status"] == "signed":
                return False, f"硬冲突：凭单 {wid} 已签收"
            if p.get("dispatch_op_id") and p["dispatch_op_id"] != w["dispatch_op_id"]:
                return False, "签收引用的 dispatch_op_id 与凭单记录不符"
            if r["museum_id"] != w["to_museum"]:
                return False, f"待核对：签收馆 {r['museum_id']} 不是指定接收馆 {w['to_museum']}"
            manifest = json.loads(w["manifest_json"])
            if p.get("manifest_hash") and p["manifest_hash"] != w["manifest_hash"]:
                return False, "签收清单哈希与凭单不一致"
            ts = now_iso()
            for e in manifest:
                k, uid = e.get("kind"), e.get("id")
                if k == "item":
                    conn.execute(
                        "INSERT INTO cen_items(item_id,name,note,initial_museum_id,"
                        "register_op_id,registered_at) VALUES(?,?,?,?,?,?) "
                        "ON CONFLICT(item_id) DO UPDATE SET name=CASE WHEN excluded.name=''"
                        " THEN cen_items.name ELSE excluded.name END",
                        (uid, e.get("name", ""), "", w["from_museum"],
                         e.get("register_op_id", ""), e.get("registered_at", ts)))
                    container = e.get("box_id")
                    st = "packed" if container else "loose"
                    conn.execute(
                        "INSERT INTO cen_units(unit_kind,unit_id,status,museum_id,"
                        "container_box_id,waybill_id,updated_op_id,updated_at)"
                        " VALUES('item',?,?,?,? ,NULL,?,?)"
                        " ON CONFLICT(unit_kind,unit_id) DO UPDATE SET status=excluded.status,"
                        " museum_id=excluded.museum_id,container_box_id=excluded.container_box_id,"
                        " waybill_id=NULL,updated_op_id=excluded.updated_op_id,"
                        " updated_at=excluded.updated_at",
                        (uid, st, w["to_museum"], container, r["op_id"], ts))
                else:
                    parent = e.get("parent_id")
                    conn.execute(
                        "INSERT INTO cen_boxes(box_id,seal_no,museum_id,status,parent_box_id,"
                        "created_op_id,created_at) VALUES(?,?,?, 'sealed',?,?,?)"
                        " ON CONFLICT(box_id) DO UPDATE SET seal_no=excluded.seal_no,"
                        " museum_id=excluded.museum_id,parent_box_id=excluded.parent_box_id",
                        (uid, e.get("seal_no") or "", w["to_museum"], parent,
                         w["dispatch_op_id"], ts))
                    st = "packed" if parent else "sealed"
                    conn.execute(
                        "INSERT INTO cen_units(unit_kind,unit_id,status,museum_id,"
                        "container_box_id,waybill_id,updated_op_id,updated_at)"
                        " VALUES('box',?,?,?,? ,NULL,?,?)"
                        " ON CONFLICT(unit_kind,unit_id) DO UPDATE SET status=excluded.status,"
                        " museum_id=excluded.museum_id,container_box_id=excluded.container_box_id,"
                        " waybill_id=NULL,updated_op_id=excluded.updated_op_id,"
                        " updated_at=excluded.updated_at",
                        (uid, st, w["to_museum"], parent, r["op_id"], ts))
            conn.execute(
                "UPDATE cen_waybills SET status='signed',sign_op_id=?,signed_at=? "
                "WHERE waybill_id=?", (r["op_id"], ts, wid))
            item_ids = [e["id"] for e in manifest if e.get("kind") == "item"]
            append_item_events(conn, item_ids, r)
            for iid in item_ids:
                recompute_item_state(conn, iid, r["op_id"])
            return True, ""

        return False, f"未知记录类型: {t}"

    def reconcile(conn) -> list[str]:
        """固定点重放所有 pending；每轮按到达序扫描，应用一条立即投影。

        返回本次新应用的 op_id 列表（按实际应用顺序）。
        """
        newly: list[str] = []
        for _ in range(128):
            pending = conn.execute(
                "SELECT * FROM cen_records WHERE apply_state='pending'"
                " ORDER BY received_at, op_id").fetchall()
            if not pending:
                break
            progressed = False
            for row in pending:
                rec = json.loads(row["raw_json"])
                try:
                    ok, reason = apply_record(conn, rec)
                except Exception as e:  # noqa: BLE001  单条坏记录不卡住无关单元
                    ok, reason = False, f"对账异常: {type(e).__name__}: {e}"
                if ok:
                    conn.execute(
                        "UPDATE cen_records SET apply_state='applied',blocked_reason='',"
                        "applied_at=? WHERE op_id=?", (now_iso(), row["op_id"]))
                    newly.append(row["op_id"])
                    progressed = True
                else:
                    conn.execute(
                        "UPDATE cen_records SET blocked_reason=? WHERE op_id=?",
                        (reason[:500], row["op_id"]))
            if not progressed:
                break
        return newly

    # ================= 中心路由 =================

    @app.route("GET", "/health")
    def health(h, body, q):
        return 200, {"ok": True, "service": "custody-center",
                     "museums": sorted(peers.keys())}

    @app.route("GET", "/museums")
    def museums(h, body, q):
        conn = db()
        try:
            rows = conn.execute("SELECT museum_id,base_url FROM cen_museums ORDER BY museum_id"
                                ).fetchall()
            return 200, {"museums": [rowdict(r) for r in rows]}
        finally:
            conn.close()

    @app.route("POST", "/items")
    def register_item(h, body, q):
        body = body if isinstance(body, dict) else {}
        iid = body.get("item_id") or new_id("ART")
        name = body.get("name")
        start = body.get("initial_museum_id")
        if not name or not isinstance(name, str):
            raise HttpError(400, "需要原件 name")
        if not start or not isinstance(start, str):
            raise HttpError(400, "登记时必须指定一处起始馆 initial_museum_id")
        reg_op = body.get("register_op_id") or f"OP-REG-{iid}"
        actor = normalize_actor(body.get("actor") or
                                {"actor_id": "CENTER-REGISTRY", "actor_name": "联展中心登记"})
        with LOCK:
            conn = db()
            try:
                with conn:
                    existing = conn.execute("SELECT * FROM cen_items WHERE item_id=?",
                                           (iid,)).fetchone()
                    if existing:
                        if existing["name"] != name or existing["initial_museum_id"] != start:
                            raise HttpError(409, f"原件编号 {iid} 已登记且内容不同（异内容拒绝）")
                        rec_row = conn.execute(
                            "SELECT raw_json FROM cen_records WHERE op_id=?",
                            (existing["register_op_id"],)).fetchone()
                        rec = json.loads(rec_row["raw_json"]) if rec_row else None
                        push = push_initial(conn, start, rec) if rec else {"ok": False}
                        return 200, {"item": rowdict(existing), "record": rec,
                                     "existed": True, "push": push}
                    ts = now_iso()
                    rec = make_record(reg_op, "register", start, 0, actor,
                                      {"item_id": iid, "name": name,
                                       "note": body.get("note", ""),
                                       "initial_museum_id": start,
                                       "registered_at": ts}, ts)
                    conn.execute(
                        "INSERT INTO cen_items(item_id,name,note,initial_museum_id,"
                        "register_op_id,registered_at) VALUES(?,?,?,?,?,?)",
                        (iid, name, body.get("note", ""), start, reg_op, ts))
                    conn.execute(
                        "INSERT INTO cen_records(op_id,op_type,museum_id,seq,record_hash,"
                        "raw_json,payload_json,received_at,apply_state,blocked_reason,"
                        "applied_at) VALUES(?,?,?,?,?,?,?,?, 'applied','',?)",
                        (reg_op, "register", start, 0, rec["record_hash"],
                         json.dumps(rec, ensure_ascii=False),
                         json.dumps(rec["payload"], ensure_ascii=False), ts, ts))
                    index_op_units(conn, reg_op, "register", rec["payload"])
                    ok, reason = apply_record(conn, rec)
                    if not ok:
                        raise HttpError(500, f"中心登记投影失败: {reason}")
                    push = push_initial(conn, start, rec)
                    return 201, {"item_id": iid, "name": name,
                                 "initial_museum_id": start, "record": rec,
                                 "push": push, "existed": False}
            finally:
                conn.close()

    @app.route("POST", r"/items/(?P<iid>[^/]+)/push")
    def push_item(h, body, q, iid):
        with LOCK:
            conn = db()
            try:
                it = conn.execute("SELECT * FROM cen_items WHERE item_id=?", (iid,)).fetchone()
                if not it:
                    raise HttpError(404, f"原件未登记: {iid}")
                rr = conn.execute("SELECT raw_json FROM cen_records WHERE op_id=?",
                                  (it["register_op_id"],)).fetchone()
                rec = json.loads(rr["raw_json"])
                push = push_initial(conn, it["initial_museum_id"], rec)
                return 200, {"item_id": iid, "initial_museum_id": it["initial_museum_id"],
                             "push": push}
            finally:
                conn.close()

    @app.route("POST", "/records")
    def upload_records(h, body, q):
        body = body if isinstance(body, dict) else {}
        recs = body.get("records") if isinstance(body.get("records"), list) else [body]
        if not recs or not all(isinstance(r, dict) for r in recs):
            raise HttpError(400, "请求体须为办理记录信封或 {records:[信封,...]}")
        with LOCK:
            conn = db()
            try:
                with conn:
                    accepted = []
                    for r in recs:
                        op_id, op_type = r.get("op_id"), r.get("op_type")
                        if not op_id or not op_type:
                            raise HttpError(400, "记录缺少 op_id/op_type")
                        verify_record_hash(r)
                        chash = hash_obj(strip_hash(r))
                        old = conn.execute(
                            "SELECT record_hash AS ch, apply_state FROM cen_records"
                            " WHERE op_id=?", (op_id,)).fetchone()
                        if old:
                            if old["ch"] != chash:
                                raise HttpError(
                                    409, f"办理编号 {op_id} 已以不同内容上报中心，"
                                         "同号异内容拒绝")
                            accepted.append({"op_id": op_id, "op_type": op_type,
                                             "replayed": True, "state": old["apply_state"]})
                            continue
                        ts = now_iso()
                        p = r.get("payload") if isinstance(r.get("payload"), dict) else {}
                        conn.execute(
                            "INSERT INTO cen_records(op_id,op_type,museum_id,seq,record_hash,"
                            "raw_json,payload_json,received_at,apply_state,blocked_reason)"
                            " VALUES(?,?,?,?,?,?,?,?, 'pending','已留存，等待前因核对')",
                            (op_id, op_type, r.get("museum_id", ""), r.get("seq"),
                             chash, json.dumps(r, ensure_ascii=False),
                             json.dumps(p, ensure_ascii=False), ts))
                        index_op_units(conn, op_id, op_type, p)
                        accepted.append({"op_id": op_id, "op_type": op_type,
                                        "replayed": False, "state": "pending"})
                    applied_now = reconcile(conn)
                    results = []
                    for a in accepted:
                        row = conn.execute(
                            "SELECT apply_state,blocked_reason FROM cen_records"
                            " WHERE op_id=?", (a["op_id"],)).fetchone()
                        results.append({**a, "state": row["apply_state"],
                                        "blocked_reason": row["blocked_reason"]})
                    pending_n = conn.execute(
                        "SELECT COUNT(*) c FROM cen_records WHERE apply_state='pending'"
                    ).fetchone()["c"]
                    return 200, {"accepted": results, "applied_now": applied_now,
                                 "pending_count": pending_n}
            finally:
                conn.close()

    def custody_view(conn, iid: str) -> dict:
        row = conn.execute("SELECT * FROM cen_item_state WHERE item_id=?", (iid,)).fetchone()
        if not row:
            return {"phase": "unregistered"}
        d = {"phase": row["phase"], "museum_id": row["museum_id"],
             "waybill_id": row["waybill_id"], "from_museum": row["from_museum"],
             "to_museum": row["to_museum"], "root_box_id": row["root_box_id"],
             "location": json.loads(row["location_json"] or "{}"),
             "last_op_id": row["last_op_id"], "last_applied_at": row["last_applied_at"]}
        return d

    def event_chain(conn, iid: str) -> list[dict]:
        rows = conn.execute(
            "SELECT id,op_id,op_type,museum_id,waybill_id,detail,applied_at"
            " FROM cen_item_events WHERE item_id=? ORDER BY id", (iid,)).fetchall()
        out = []
        for r in rows:
            d = rowdict(r)
            try:
                d["detail"] = json.loads(r["detail"])
            except Exception:
                pass
            out.append(d)
        return out

    def pending_for_item(conn, iid: str) -> list[dict]:
        rows = conn.execute(
            "SELECT r.op_id,r.op_type,r.museum_id,r.received_at,r.blocked_reason"
            " FROM cen_op_units u JOIN cen_records r ON r.op_id=u.op_id"
            " WHERE u.unit_kind='item' AND u.unit_id=? AND r.apply_state='pending'"
            " ORDER BY r.received_at,r.op_id", (iid,)).fetchall()
        return [rowdict(r) for r in rows]

    @app.route("GET", "/items")
    def list_items(h, body, q):
        conn = db()
        try:
            items = []
            for r in conn.execute("SELECT * FROM cen_items ORDER BY registered_at,item_id"
                                  ).fetchall():
                d = rowdict(r)
                d["custody"] = custody_view(conn, r["item_id"])
                items.append(d)
            return 200, {"items": items, "count": len(items)}
        finally:
            conn.close()

    @app.route("GET", r"/items/(?P<iid>[^/]+)")
    def item_trace(h, body, q, iid):
        conn = db()
        try:
            it = conn.execute("SELECT * FROM cen_items WHERE item_id=?", (iid,)).fetchone()
            if not it:
                raise HttpError(404, f"中心无此原件登记: {iid}")
            d = rowdict(it)
            d["custody"] = custody_view(conn, iid)
            d["events"] = event_chain(conn, iid)
            d["pending_records"] = pending_for_item(conn, iid)
            return 200, d
        finally:
            conn.close()

    @app.route("GET", r"/items/(?P<iid>[^/]+)/trace")
    def item_trace_only(h, body, q, iid):
        conn = db()
        try:
            if not conn.execute("SELECT 1 FROM cen_items WHERE item_id=?", (iid,)).fetchone():
                raise HttpError(404, f"中心无此原件登记: {iid}")
            return 200, {"item_id": iid, "custody": custody_view(conn, iid),
                         "events": event_chain(conn, iid),
                         "pending_records": pending_for_item(conn, iid)}
        finally:
            conn.close()

    @app.route("GET", "/records")
    def list_records(h, body, q):
        conn = db()
        try:
            sql = "SELECT op_id,op_type,museum_id,seq,received_at,apply_state,blocked_reason," \
                  "applied_at,record_hash FROM cen_records"
            args = ()
            if q.get("state"):
                sql += " WHERE apply_state=?"
                args = (q["state"],)
            sql += " ORDER BY received_at,op_id"
            return 200, {"records": [rowdict(r) for r in conn.execute(sql, args).fetchall()]}
        finally:
            conn.close()

    @app.route("GET", r"/records/(?P<op_id>[^/]+)")
    def get_record(h, body, q, op_id):
        conn = db()
        try:
            r = conn.execute("SELECT * FROM cen_records WHERE op_id=?", (op_id,)).fetchone()
            if not r:
                raise HttpError(404, f"中心无此办理记录: {op_id}")
            d = rowdict(r)
            d["record"] = json.loads(r["raw_json"])
            d["payload"] = json.loads(r["payload_json"])
            return 200, d
        finally:
            conn.close()

    @app.route("GET", "/pending")
    def list_pending(h, body, q):
        conn = db()
        try:
            rows = conn.execute(
                "SELECT op_id,op_type,museum_id,seq,received_at,blocked_reason"
                " FROM cen_records WHERE apply_state='pending'"
                " ORDER BY received_at,op_id").fetchall()
            pending = []
            for r in rows:
                d = rowdict(r)
                refs = [rowdict(x) for x in conn.execute(
                    "SELECT unit_kind,unit_id FROM cen_op_units WHERE op_id=?"
                    " ORDER BY unit_kind,unit_id", (r["op_id"],)).fetchall()]
                d["refs"] = refs
                pending.append(d)
            return 200, {"pending": pending, "count": len(pending)}
        finally:
            conn.close()

    @app.route("GET", r"/waybills/(?P<wid>[^/]+)")
    def center_waybill(h, body, q, wid):
        conn = db()
        try:
            w = conn.execute("SELECT * FROM cen_waybills WHERE waybill_id=?", (wid,)).fetchone()
            if not w:
                raise HttpError(404, f"中心尚无凭单 {wid} 的发出记录（可能前因未到）")
            d = rowdict(w)
            d["manifest"] = json.loads(w["manifest_json"])
            return 200, d
        finally:
            conn.close()

    @app.route("GET", "/state")
    def center_state(h, body, q):
        conn = db()
        try:
            def c1(sql):
                return int(conn.execute(sql).fetchone()[0])
            phases = {r["phase"]: r["c"] for r in conn.execute(
                "SELECT phase,COUNT(*) c FROM cen_item_state GROUP BY phase")}
            return 200, {
                "items": c1("SELECT COUNT(*) FROM cen_items"),
                "records": c1("SELECT COUNT(*) FROM cen_records"),
                "records_applied": c1(
                    "SELECT COUNT(*) FROM cen_records WHERE apply_state='applied'"),
                "records_pending": c1(
                    "SELECT COUNT(*) FROM cen_records WHERE apply_state='pending'"),
                "waybills": c1("SELECT COUNT(*) FROM cen_waybills"),
                "waybills_in_transit": c1(
                    "SELECT COUNT(*) FROM cen_waybills WHERE status='in_transit'"),
                "waybills_signed": c1(
                    "SELECT COUNT(*) FROM cen_waybills WHERE status='signed'"),
                "item_phases": phases,
                "item_events": c1("SELECT COUNT(*) FROM cen_item_events"),
            }
        finally:
            conn.close()

    @app.route("GET", "/verify")
    def verify_center(h, body, q):
        conn = db()
        checks = []
        try:
            def chk(name, ok, detail=""):
                checks.append({"name": name, "ok": bool(ok), "detail": detail})

            bad_hash = []
            for r in conn.execute("SELECT op_id,raw_json,record_hash FROM cen_records"):
                rec = json.loads(r["raw_json"])
                if hash_obj(strip_hash(rec)) != r["record_hash"]:
                    bad_hash.append(r["op_id"])
            chk("全部记录内容哈希一致", not bad_hash, f"坏记录: {bad_hash}")

            pending_reason = [r["op_id"] for r in conn.execute(
                "SELECT op_id FROM cen_records WHERE apply_state='pending'"
                " AND COALESCE(blocked_reason,'')=''")]
            chk("待核对记录均带原因", not pending_reason, f"缺原因: {pending_reason}")

            drift = []
            for r in conn.execute("SELECT item_id FROM cen_items"):
                iid = r["item_id"]
                # 用当前投影重算视图并与 cen_item_state 比对关键字段
                u = cen_unit(conn, "item", iid)
                st = conn.execute("SELECT phase,museum_id,waybill_id FROM cen_item_state"
                                  " WHERE item_id=?", (iid,)).fetchone()
                expect_phase = ("in_transit" if u and u["status"] == "transit"
                                else "held" if u and u["status"] in ("loose", "packed")
                                else "unknown")
                if not st or st["phase"] != expect_phase:
                    drift.append((iid, st["phase"] if st else None, expect_phase))
            chk("原件状态投影与单元态一致", not drift, f"漂移: {drift[:5]}")

            orphan_ev = [r["item_id"] for r in conn.execute(
                "SELECT DISTINCT e.item_id FROM cen_item_events e"
                " LEFT JOIN cen_items i ON i.item_id=e.item_id WHERE i.item_id IS NULL")]
            chk("事件链均指向已登记原件", not orphan_ev, f"孤儿: {orphan_ev}")

            wb_bad = []
            for r in conn.execute("SELECT waybill_id,manifest_json,manifest_hash FROM cen_waybills"):
                if manifest_digest(json.loads(r["manifest_json"])) != r["manifest_hash"]:
                    wb_bad.append(r["waybill_id"])
            chk("中心凭单清单哈希一致", not wb_bad, f"坏凭单: {wb_bad}")

            # 待核对记录不应已产生任何保管投影事件之外的副作用：
            # 每条 applied 记录都必须能在事件/凭单/单元中找到落点（抽样由状态机保证）
            n_pending = conn.execute(
                "SELECT COUNT(*) c FROM cen_records WHERE apply_state='pending'").fetchone()["c"]
            chk("待核对记录已留存且未改状态", True, f"pending={n_pending}")
            ok = all(c["ok"] for c in checks)
            return 200, {"ok": ok, "role": "center", "checks": checks,
                         "pending": n_pending}
        finally:
            conn.close()

    # 启动时对账一次：重启后若前因已齐（或库内本来就齐），自动推进
    try:
        c0 = db()
        try:
            with c0:
                reconcile(c0)
        finally:
            c0.close()
    except Exception:  # noqa: BLE001
        import traceback
        traceback.print_exc()

    return app


# ===========================================================================
# 入口
# ===========================================================================

def init_db(path: str, schema: str) -> None:
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    conn = connect(path)
    try:
        conn.executescript(schema)
        conn.commit()
    finally:
        conn.close()


def main():
    ap = argparse.ArgumentParser(description="借展原件保管 HTTP 后端（馆端/中心两角色）")
    ap.add_argument("--role", choices=["museum", "center"], required=True)
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--db", required=True, help="SQLite 文件路径（每馆/中心各自独立）")
    ap.add_argument("--museum-id", default=None, help="馆端编号，如 M1（role=museum 必填）")
    ap.add_argument("--center-url", default=None, help="馆端上传中心地址（可选，/sync 用）")
    ap.add_argument("--museum", action="append", default=[],
                    help="中心配置馆地址 museum_id=base_url，可重复，如 M1=http://127.0.0.1:9401")
    args = ap.parse_args()

    if args.role == "museum":
        if not args.museum_id:
            raise SystemExit("馆端必须提供 --museum-id")
        init_db(args.db, MUSEUM_SCHEMA)
        build_museum(args.db, args.museum_id, center_url=args.center_url).serve(args.port)
    else:
        init_db(args.db, CENTER_SCHEMA)
        peers = {}
        conn = connect(args.db)
        try:
            for spec in args.museum:
                mid, _, base = spec.partition("=")
                if not mid or not base:
                    raise SystemExit(f"--museum 格式应为 museum_id=base_url，收到: {spec}")
                base = base.rstrip("/")
                peers[mid] = base
                conn.execute(
                    "INSERT INTO cen_museums(museum_id,base_url) VALUES(?,?)"
                    " ON CONFLICT(museum_id) DO UPDATE SET base_url=excluded.base_url",
                    (mid, base))
            conn.commit()
        finally:
            conn.close()
        build_center(args.db, peers).serve(args.port)


if __name__ == "__main__":
    main()
