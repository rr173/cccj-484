#!/usr/bin/env python3
"""可复跑示例：借展原件保管（三馆离线交接 + 中心乱序对账）。

每次运行重建工作目录、动态端口，拉起 4 个 custody_server 进程（同一脚本两角色）：
  center  联展保管中心（登记原件、接收乱序/迟到/重送记录、逐件去向追溯）
  M1/M2/M3 三家馆端（各自独立 SQLite，断网可封箱/拆箱/发出/签收）

覆盖任务要求的全部主线：
  1. 中心按唯一编号登记 6 件原件、指定起始馆 M1，联网把初始保管记录下发 M1；
  2. M1 离线封箱：BX-A 装 ART-01/02；BX-B 装 ART-03；BX-OUT 装 ART-04 与
     已封好的 BX-B（箱可套装，各用新封签号）；
  3. M1 把最外层 BX-OUT 发出 M2（凭单 WB-0001 标交接身份 HD-2026-0001 与
     实际随行闭包）；发出后立即停止处置整批（拆/另发/装件全 409，不可取消）；
  4. 人工经 HTTP 转交凭单信封到 M2（同时落盘 relay/*.json，等价 curl 转交）；
     非指定接收馆 M3 导入被拒；M2 凭单整批签收（含 M2 进程重启后续办与重放）；
  5. M2 拆最外层 BX-OUT，取出散件 ART-04 与仍封好的内箱 BX-B，随即拆箱分送：
     ART-04 → M3（WB-0002）、BX-B（含 ART-03）→ M3（WB-0003），M3 整批签收；
  6. 中心对账重头戏：先把 M3 签收 WB-0003 的记录单独报到中心 → 留存 pending
     待核对、不改 ART-03 保管状态；再依次补 dispatch/open/sign/dispatch/seal
     等前因，中途重启中心（pending 持久）；最后一条封箱前因到齐后，一次
     reconcile 内按因果级联推进 7 条记录，馆员无需重送；
  7. 旧凭单重送：WB-0001 再次 HTTP 转交 M2 返回首次签收结果；同办理编号
     同内容重放查回首次结果、异内容 409；旧记录整批重送中心全部 replayed，
     已转运原件不回移；同号异内容篡改被中心 409；
  8. 迟到记录：M3 拆 BX-B 的记录最后上传，中心照常推进；M3 /sync 服务端上传；
  9. 并发等价逐笔：16 线程同发一件散件恰 1 笔成功；8 件并行封箱+发出全成，
     逐馆签收后整批记录上中心对账；
  10. M1 进程重启后旧幂等重放成功，并用仍在馆的 ART-05/06 新封箱 BX-RESTART
      发 M3，证明重启后可继续办理及对账；
  11. 四个服务 /verify 自检 + 直接只读 SQLite 复核中心/三馆落库与事件链。

用法: python3 custody_demo.py [--dir /tmp/custody-demo]
"""
import argparse
import json
import os
import shutil
import socket
import sqlite3
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from common import HttpError, hash_obj, http_json  # noqa: E402

STEP = 0


def step(msg):
    global STEP
    STEP += 1
    print(f"\n=== 步骤 {STEP}: {msg} ===")


def check(cond, msg):
    if not cond:
        raise AssertionError(msg)
    print("  ✓", msg)


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def wait_health(base, name, timeout=25.0):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            st, _ = http_json("GET", base + "/health", timeout=2)
            if st == 200:
                return
        except Exception:
            time.sleep(0.2)
    raise RuntimeError(f"{name} 未就绪（见日志目录 {os.path.join(WORKDIR, name + '.log')}）")


def try_call(method, url, body=None):
    try:
        st, payload = http_json(method, url, body)
        return st, payload
    except HttpError as e:
        return e.status, {"error": e.message}


def call(method, url, body=None, expect=(200, 201)):
    st, payload = try_call(method, url, body)
    if st not in expect:
        raise AssertionError(f"{method} {url} 状态 {st}，预期 {expect}: {payload}")
    return payload


def expect_status(want, method, url, body=None):
    st, payload = try_call(method, url, body)
    if st != want:
        raise AssertionError(f"{method} {url} 状态 {st}，预期 {want}: {payload}")
    return payload


class Service:
    def __init__(self, name, script, args):
        self.name = name
        self.script = script
        self.args = args
        self.log = None
        self.p = None

    def start(self):
        self.log = open(os.path.join(WORKDIR, self.name + ".log"), "a")
        self.p = subprocess.Popen(
            [sys.executable, os.path.join(HERE, self.script)] + self.args,
            stdout=self.log, stderr=subprocess.STDOUT)

    def stop(self):
        if self.p:
            self.p.terminate()
            try:
                self.p.wait(timeout=10)
            except Exception:
                try:
                    self.p.kill()
                    self.p.wait(timeout=10)
                except Exception:
                    pass
        if self.log:
            try:
                self.log.close()
            except Exception:
                pass
        self.log = None
        self.p = None

    def restart(self):
        self.stop()
        self.start()
        wait_health(BASES[self.name], self.name + "(重启)")


SVCS = {}
WORKDIR = ""
BASES = {}


def relay(src, dst, wid, file_path=None):
    """模拟可信馆员经 HTTP 转交系统生成的凭单：GET 原凭单 → POST 接收馆导入。"""
    st, ticket = http_json("GET", f"{src}/waybills/{wid}", timeout=10)
    if st != 200 or not isinstance(ticket, dict):
        raise AssertionError(f"从 {src} 取凭单 {wid} 失败: {st}")
    if file_path:
        with open(file_path, "w", encoding="utf-8") as f:
            json.dump(ticket, f, ensure_ascii=False, indent=2)
    st, imp = http_json("POST", f"{dst}/waybills/import", ticket, timeout=10)
    if st not in (200, 201):
        raise AssertionError(f"转交凭单 {wid} 到 {dst} 失败: {st} {imp}")
    return ticket, imp


def upload(center, records):
    if isinstance(records, dict):
        records = [records]
    return call("POST", center + "/records", {"records": records})


def ops_map(base):
    return {r["op_id"]: r for r in call("GET", base + "/ops")["records"]}


def main():
    global WORKDIR
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", default="/tmp/custody-demo", help="演示工作目录（每次重建）")
    args = ap.parse_args()
    WORKDIR = os.path.abspath(args.dir)
    shutil.rmtree(WORKDIR, ignore_errors=True)
    os.makedirs(WORKDIR, exist_ok=True)
    relay_dir = os.path.join(WORKDIR, "relay")
    os.makedirs(relay_dir, exist_ok=True)

    # ---------- 启动中心 + 三馆（动态端口、独立 SQLite） ----------
    step("启动联展中心与 M1/M2/M3 三个馆端（动态端口、各自独立持库）")
    pc, p1, p2, p3 = free_port(), free_port(), free_port(), free_port()
    C = f"http://127.0.0.1:{pc}"
    M1 = f"http://127.0.0.1:{p1}"
    M2 = f"http://127.0.0.1:{p2}"
    M3 = f"http://127.0.0.1:{p3}"
    BASES.update({"C": C, "M1": M1, "M2": M2, "M3": M3})
    c_db = os.path.join(WORKDIR, "center.sqlite")
    m1_db = os.path.join(WORKDIR, "m1.sqlite")
    m2_db = os.path.join(WORKDIR, "m2.sqlite")
    m3_db = os.path.join(WORKDIR, "m3.sqlite")
    SVCS["C"] = Service("C", "custody_server.py",
                         ["--role", "center", "--port", str(pc), "--db", c_db,
                          "--museum", f"M1={M1}"])
    SVCS["M1"] = Service("M1", "custody_server.py",
                         ["--role", "museum", "--museum-id", "M1", "--port", str(p1),
                          "--db", m1_db, "--center-url", C])
    SVCS["M2"] = Service("M2", "custody_server.py",
                         ["--role", "museum", "--museum-id", "M2", "--port", str(p2),
                          "--db", m2_db, "--center-url", C])
    SVCS["M3"] = Service("M3", "custody_server.py",
                         ["--role", "museum", "--museum-id", "M3", "--port", str(p3),
                          "--db", m3_db, "--center-url", C])
    for s in SVCS.values():
        s.start()
    for name in ("C", "M1", "M2", "M3"):
        wait_health(BASES[name], name)
    print(f"  ✓ 四服务就绪: center={pc} M1={p1} M2={p2} M3={p3}")

    WANG = {"actor_id": "LIB-WANG", "actor_name": "王馆员（M1）"}
    CHEN = {"actor_id": "LIB-CHEN", "actor_name": "陈馆员（M2）"}
    ZHAO = {"actor_id": "LIB-ZHAO", "actor_name": "赵馆员（M3）"}
    RELAY_NOTE = {"mode": "trusted_librarian_relay",
                  "note": "库房断网：可信馆员经 HTTP 人工转交系统凭单与实物，不接物流设备",
                  "relayed_by": "当值馆员"}

    # ---------- 1. 中心登记 6 件原件，起始馆 M1，联网下发初始保管信息 ----------
    step("中心按唯一编号登记 6 件借展原件并指定起始馆 M1；联网把初始保管记录发给 M1")
    items = [("ART-01", "山水图轴（清）"), ("ART-02", "书法手卷（明）"),
             ("ART-03", "青铜器铭文拓片"), ("ART-04", "瓷板画"),
             ("ART-05", "善本古籍"), ("ART-06", "名家印章")]
    for iid, name in items:
        r = call("POST", C + "/items",
                 {"item_id": iid, "name": name, "initial_museum_id": "M1",
                  "register_op_id": f"OP-REG-{iid}"})
        check(r["push"]["ok"] is True,
              f"{iid}《{name}》登记成功，初始保管记录已联网下发 M1"
              f"（push http {r['push'].get('http_status')}）")
        a = call("GET", f"{M1}/items/{iid}")
        check(a["custody"]["phase"] == "held" and a["custody"]["type"] == "loose"
              and a["custody"]["museum_id"] == "M1",
              f"M1 已持 {iid} 为可处置散件")
    expect_status(404, "GET", f"{M2}/items/ART-01")
    check(True, "M2/M3 独立持库：未收到初始信息前查不到 ART-01（404）")
    dup = call("POST", C + "/items",
               {"item_id": "ART-01", "name": "山水图轴（清）", "initial_museum_id": "M1",
                "register_op_id": "OP-REG-ART-01"})
    check(dup.get("existed") is True, "同编号同内容重复登记查回既有结果（existed=true）")
    expect_status(409, "POST", C + "/items",
                  {"item_id": "ART-01", "name": "被篡改的名字", "initial_museum_id": "M1",
                   "register_op_id": "OP-REG-ART-01"})
    check(True, "同编号异内容登记被 409 拒绝")

    # ---------- 2. M1 离线封箱（新箱新封签、箱可套装） ----------
    step("M1 断网办理封箱：BX-A 装 ART-01/02；BX-B 装 ART-03；BX-OUT 装 ART-04 与 BX-B")
    body_seal_bxa = {"op_id": "OP-M1-SEAL-BXA", "box_id": "BX-A", "seal_no": "SEAL-A-001",
                     "contents": [{"kind": "item", "id": "ART-01"},
                                  {"kind": "item", "id": "ART-02"}], "actor": WANG}
    body_seal_bxb = {"op_id": "OP-M1-SEAL-BXB", "box_id": "BX-B", "seal_no": "SEAL-B-001",
                     "contents": [{"kind": "item", "id": "ART-03"}], "actor": WANG}
    body_seal_out = {"op_id": "OP-M1-SEAL-BXOUT", "box_id": "BX-OUT",
                     "seal_no": "SEAL-OUT-001",
                     "contents": [{"kind": "item", "id": "ART-04"},
                                  {"kind": "box", "id": "BX-B"}], "actor": WANG}
    s_bxa = call("POST", M1 + "/seals", body_seal_bxa)
    s_bxb = call("POST", M1 + "/seals", body_seal_bxb)
    s_out = call("POST", M1 + "/seals", body_seal_out)
    check(s_bxa["box"]["seal_no"] == "SEAL-A-001", "BX-A 封箱成功，封签 SEAL-A-001")
    check(s_out["box"]["inner_boxes"][0]["box_id"] == "BX-B"
          and len(s_out["box"]["direct_items"]) == 1,
          "BX-OUT 内装散件 ART-04 与仍封好的内箱 BX-B（箱可套装）")
    disp = call("GET", M1 + "/disposable")
    loose_ids = {x["item_id"] for x in disp["loose_items"]}
    outer_ids = {x["box_id"] for x in disp["sealed_boxes"]}
    check(loose_ids == {"ART-05", "ART-06"},
          f"当前可处置散件恰为 ART-05/ART-06，实际 {sorted(loose_ids)}")
    check(outer_ids == {"BX-A", "BX-OUT"},
          f"当前可处置最外层封箱恰为 BX-A/BX-OUT（BX-B 已被套装不可单独处置），"
          f"实际 {sorted(outer_ids)}")
    a3 = call("GET", f"{M1}/items/ART-03")
    path_ids = [p["box_id"] for p in a3["custody"]["path"]]
    check(path_ids == ["BX-OUT", "BX-B"],
          f"ART-03 可查在箱路径 外→内 = {path_ids}（封签 SEAL-OUT-001/SEAL-B-001）")
    check(a3["actions"] == [] and call("GET", f"{M1}/boxes/BX-B")["actions"] == [],
          "箱内原件与被套装内箱均无直接办理动作（只能随最外层整箱移动）")
    check(set(call("GET", f"{M1}/boxes/BX-OUT")["actions"]) == {"open", "dispatch"},
          "最外层 BX-OUT 当前可办理 open / dispatch")
    # 封箱闸门与幂等
    e1 = expect_status(409, "POST", M1 + "/seals",
                       {"op_id": "OP-NEG-SEAL-DUPSEAL", "box_id": "BX-NEW",
                        "seal_no": "SEAL-A-001",
                        "contents": [{"kind": "item", "id": "ART-05"}], "actor": WANG})
    check("封签号" in e1["error"], "重复封签号被拒（每次封箱用新封签号）")
    e2 = expect_status(409, "POST", M1 + "/seals",
                       {"op_id": "OP-NEG-SEAL-PACKED", "box_id": "BX-NEW2",
                        "seal_no": "SEAL-NEW2",
                        "contents": [{"kind": "item", "id": "ART-03"}], "actor": WANG})
    check("ART-03" in e2["error"], "把已装箱的 ART-03 再装入新箱被拒")
    expect_status(404, "POST", M1 + "/seals",
                  {"op_id": "OP-NEG-SEAL-MISSING", "box_id": "BX-NEW3",
                   "seal_no": "SEAL-NEW3",
                   "contents": [{"kind": "item", "id": "ART--X"}], "actor": WANG})
    check(True, "封入本馆不存在的单元 → 404")
    replay_seal = call("POST", M1 + "/seals", body_seal_bxa)
    check(replay_seal["op_id"] == "OP-M1-SEAL-BXA"
          and replay_seal["box"]["box_id"] == "BX-A",
          "同一办理编号+同一内容重送封箱 → 查回首次办理结果（不新建箱）")
    expect_status(409, "POST", M1 + "/seals",
                  {**body_seal_bxa, "contents": [{"kind": "item", "id": "ART-05"}]})
    check(True, "同一办理编号不同内容 → 409 拒绝")

    # ---------- 3. M1 发出 BX-OUT → M2，凭单身份与随行清单 ----------
    step("M1 选择最外层封箱 BX-OUT 指定 M2 办理发出，生成凭单 WB-0001（交接身份 HD-2026-0001）")
    body_disp_wb1 = {"op_id": "OP-M1-DISP-WB1", "waybill_id": "WB-0001",
                     "handover_id": "HD-2026-0001",
                     "target": {"kind": "box", "id": "BX-OUT"}, "to_museum": "M2",
                     "actor": WANG, "carrier": RELAY_NOTE}
    d1 = call("POST", M1 + "/dispatch", body_disp_wb1)
    t1 = d1["ticket"]
    check(t1["manifest_hash"] == hash_obj(t1["manifest"]), "凭单清单哈希自洽")
    man_ids = {(e["kind"], e["id"]) for e in t1["manifest"]}
    check(man_ids == {("box", "BX-OUT"), ("item", "ART-04"),
                      ("box", "BX-B"), ("item", "ART-03")},
          f"凭单标明实际随行箱件闭包: {sorted(man_ids)}")
    check(t1["handover_id"] == "HD-2026-0001" and t1["actor"]["actor_id"] == "LIB-WANG"
          and t1["to_museum"] == "M2",
          "凭单标明本次交接身份、经办可信馆员与指定接收馆")
    a3t = call("GET", f"{M1}/items/ART-03")
    check(a3t["custody"]["phase"] == "in_transit"
          and a3t["custody"]["waybill_id"] == "WB-0001",
          "发出成功后整批随行物（含嵌套 ART-03）在发出馆立即置为在途")
    # 发出馆停止处置整批
    e = expect_status(409, "POST", f"{M1}/boxes/BX-OUT/open",
                      {"op_id": "OP-NEG-OPEN-TRANSIT", "actor": WANG})
    check("transit" in e["error"] or "不可拆" in e["error"] or "状态" in e["error"],
          "凭单送达延迟也不能拆箱（BX-OUT 在途）→ 409")
    expect_status(409, "POST", M1 + "/dispatch",
                  {"op_id": "OP-NEG-DISP-AGAIN", "waybill_id": "WB-DUP",
                   "handover_id": "HD-DUP", "target": {"kind": "box", "id": "BX-OUT"},
                   "to_museum": "M2", "actor": WANG})
    check(True, "对已发出的 BX-OUT 另发 → 409（不能另发）")
    expect_status(409, "POST", M1 + "/seals",
                  {"op_id": "OP-NEG-SEAL-TRANSIT-ITEM", "box_id": "BX-NEW4",
                   "seal_no": "SEAL-NEW4",
                   "contents": [{"kind": "item", "id": "ART-04"}], "actor": WANG})
    check(True, "把在途散件 ART-04 另装入新箱 → 409")
    expect_status(404, "POST", f"{M1}/waybills/WB-0001/cancel", {})
    check(True, "系统不提供取消端点：发出后不可取消，只能重取原凭单（404）")
    replay_d1 = call("POST", M1 + "/dispatch", body_disp_wb1)
    check(replay_d1["ticket"]["waybill_id"] == "WB-0001", "发出办理同号同内容重放 → 原凭单")
    expect_status(409, "POST", M1 + "/dispatch", {**body_disp_wb1, "to_museum": "M3"})
    check(True, "发出办理同号异内容（改接收馆）→ 409")

    # ---------- 4. 人工 HTTP 转交凭单到 M2；非接收馆被拒；M2 整批签收 + 重启 ----------
    step("断网人工经 HTTP 转交 WB-0001 凭单到 M2（落盘 relay/WB-0001.json）；M2 整批签收")
    _, imp1 = relay(M1, M2, "WB-0001", os.path.join(relay_dir, "WB-0001.json"))
    check(imp1["status"] == "offered" and imp1["existed"] is False,
          "M2 凭单入库待签（status=offered）")
    wrong = expect_status(409, "POST", M3 + "/waybills/import", t1)
    check("指定接收馆为 M2" in wrong["error"],
          f"非指定接收馆 M3 导入 WB-0001 被拒: {wrong['error'][:60]}")
    _, imp1b = relay(M1, M2, "WB-0001")
    check(imp1b.get("existed") is True and imp1b["status"] == "offered",
          "同一凭单重复人工转交 M2 → 幂等返回已登记，不重复入账")
    expect_status(404, "GET", f"{M2}/items/ART-03")
    check(True, "签收前 M2 库中尚无 ART-03（凭单到达不等于交接完成）")
    body_sign_wb1 = {"op_id": "OP-M2-SIGN-WB1", "actor": CHEN}
    sg1 = call("POST", f"{M2}/waybills/WB-0001/sign", body_sign_wb1)
    check(sg1["waybill"]["status"] == "signed" and sg1["received_units"] == 4,
          "仅指定接收馆 M2 凭单整批签收成功（4 个随行单元）")
    a3_m2 = call("GET", f"{M2}/items/ART-03")
    check([p["box_id"] for p in a3_m2["custody"]["path"]] == ["BX-OUT", "BX-B"]
          and a3_m2["custody"]["museum_id"] == "M2",
          "签收后 M2 立即持有 BX-OUT>BX-B>ART-03 的完整箱件关系，无需等待中心")
    sg1r = call("POST", f"{M2}/waybills/WB-0001/sign", body_sign_wb1)
    check(sg1r["op_id"] == "OP-M2-SIGN-WB1"
          and sg1r["waybill"]["sign_op_id"] == "OP-M2-SIGN-WB1",
          "签收办理同号同内容重送 → 查回首次签收结果")
    expect_status(409, "POST", f"{M2}/waybills/WB-0001/sign",
                  {"op_id": "OP-M2-SIGN-WB1", "actor": {"actor_id": "LIB-X", "actor_name": "X"}})
    check(True, "签收同号异内容 → 409")
    expect_status(409, "POST", f"{M2}/waybills/WB-0001/sign",
                  {"op_id": "OP-M2-SIGN-WB1-AGAIN", "actor": CHEN})
    check(True, "凭单已签后用新办理号重复签收 → 409（只能重取原凭单）")

    step("重启 M2 馆端进程（同一 SQLite）：幂等记录与保管状态保持，可继续拆箱")
    SVCS["M2"].restart()
    sg1r2 = call("POST", f"{M2}/waybills/WB-0001/sign", body_sign_wb1)
    check(sg1r2["waybill"]["status"] == "signed", "重启后旧签收办理编号重放仍为首次结果")
    check(call("GET", f"{M2}/items/ART-03")["custody"]["museum_id"] == "M2",
          "重启后 M2 保管关系保持")

    # ---------- 5. M2 拆外层 BX-OUT，拆箱分送 ART-04 与 BX-B 到 M3 ----------
    step("M2 拆开最外层 BX-OUT：取出散件 ART-04 与仍封好的内箱 BX-B")
    op_open1 = call("POST", f"{M2}/boxes/BX-OUT/open",
                    {"op_id": "OP-M2-OPEN-BXOUT", "actor": CHEN})
    ext = {(e["kind"], e["id"]) for e in op_open1["extracted"]}
    check(ext == {("item", "ART-04"), ("box", "BX-B")},
          f"拆箱取出: {sorted(ext)}（散件 + 仍封好的内箱）")
    a4_m2 = call("GET", f"{M2}/items/ART-04")
    check(a4_m2["custody"]["type"] == "loose" and a4_m2["actions"] == ["seal", "dispatch"],
          "ART-04 成为 M2 可处置散件")
    a3_m2b = call("GET", f"{M2}/items/ART-03")
    check([p["box_id"] for p in a3_m2b["custody"]["path"]] == ["BX-B"],
          "内箱 BX-B 成为新的最外层封箱，ART-03 路径缩短为 [BX-B]")
    bxb_m2 = call("GET", f"{M2}/boxes/BX-B")
    check(set(bxb_m2["actions"]) == {"open", "dispatch"}, "BX-B 在 M2 可拆或可发")
    expect_status(409, "POST", f"{M2}/boxes/BX-OUT/open",
                  {"op_id": "OP-NEG-REOPEN", "actor": CHEN})
    check(True, "已拆封的 BX-OUT 再拆 → 409")

    step("M2 拆箱分送：ART-04 单独发 M3（WB-0002）；BX-B 整箱发 M3（WB-0003）")
    body_disp_wb2 = {"op_id": "OP-M2-DISP-WB2", "waybill_id": "WB-0002",
                     "handover_id": "HD-2026-0002",
                     "target": {"kind": "item", "id": "ART-04"}, "to_museum": "M3",
                     "actor": CHEN, "carrier": RELAY_NOTE}
    body_disp_wb3 = {"op_id": "OP-M2-DISP-WB3", "waybill_id": "WB-0003",
                     "handover_id": "HD-2026-0003",
                     "target": {"kind": "box", "id": "BX-B"}, "to_museum": "M3",
                     "actor": CHEN, "carrier": RELAY_NOTE}
    d2 = call("POST", M2 + "/dispatch", body_disp_wb2)
    d3 = call("POST", M2 + "/dispatch", body_disp_wb3)
    check([(e["kind"], e["id"]) for e in d2["ticket"]["manifest"]] == [("item", "ART-04")],
          "WB-0002 实际随行物为散件 ART-04")
    check({(e["kind"], e["id"]) for e in d3["ticket"]["manifest"]}
          == {("box", "BX-B"), ("item", "ART-03")},
          "WB-0003 实际随行物为 BX-B 及其内 ART-03（整箱）")
    expect_status(409, "POST", f"{M2}/boxes/BX-B/open",
                  {"op_id": "OP-NEG-OPEN-WB3-TRANSIT", "actor": CHEN})
    check(True, "WB-0003 发出后 M2 不能再拆 BX-B")

    step("M3 经 HTTP 分别转交并整批签收 WB-0002 / WB-0003（三馆离线交接闭环）")
    _, imp2 = relay(M2, M3, "WB-0002", os.path.join(relay_dir, "WB-0002.json"))
    check(imp2["status"] == "offered", "WB-0002 转交 M3 待签")
    sg2 = call("POST", f"{M3}/waybills/WB-0002/sign",
               {"op_id": "OP-M3-SIGN-WB2", "actor": ZHAO})
    check(sg2["waybill"]["status"] == "signed", "M3 签收 WB-0002（ART-04）")
    _, imp3 = relay(M2, M3, "WB-0003", os.path.join(relay_dir, "WB-0003.json"))
    check(imp3["status"] == "offered", "WB-0003 转交 M3 待签")
    sg3 = call("POST", f"{M3}/waybills/WB-0003/sign",
               {"op_id": "OP-M3-SIGN-WB3", "actor": ZHAO})
    check(sg3["waybill"]["status"] == "signed" and sg3["received_units"] == 2,
          "M3 签收 WB-0003（BX-B + ART-03 整批）")
    a4_m3 = call("GET", f"{M3}/items/ART-04")
    a3_m3 = call("GET", f"{M3}/items/ART-03")
    check(a4_m3["custody"]["phase"] == "held" and a4_m3["custody"]["type"] == "loose"
          and a4_m3["custody"]["museum_id"] == "M3",
          "ART-04 现由 M3 保管（散件）")
    check([p["box_id"] for p in a3_m3["custody"]["path"]] == ["BX-B"]
          and a3_m3["custody"]["museum_id"] == "M3",
          "ART-03 随 BX-B 由 M3 保管，箱路径 [BX-B]")

    # 汇总三馆本地办理记录（默认只含各馆产生的 local 记录）
    rec_m1 = ops_map(M1)
    rec_m2 = ops_map(M2)
    rec_m3 = ops_map(M3)
    REC = {**rec_m1, **rec_m2, **rec_m3}
    chain7 = ["OP-M1-SEAL-BXB", "OP-M1-SEAL-BXOUT", "OP-M1-DISP-WB1",
              "OP-M2-SIGN-WB1", "OP-M2-OPEN-BXOUT", "OP-M2-DISP-WB3",
              "OP-M3-SIGN-WB3"]
    check(all(op in REC for op in chain7), f"三馆本地记录齐备，WB-0003 因果链 7 条均可取")

    # ---------- 6. 中心：下游签收先到、前因后补、乱序迟到、级联推进 ----------
    step("中心对账场景 A：M3 的 WB-0003 签收记录最先上报 → 留存待核对，不改保管状态")
    r = upload(C, REC["OP-M3-SIGN-WB3"])
    acc = r["accepted"][0]
    check(acc["state"] == "pending", f"先到的下游签收被留存为 pending：{acc['blocked_reason'][:70]}")
    pend = call("GET", C + "/pending")
    check(pend["count"] == 1 and pend["pending"][0]["op_id"] == "OP-M3-SIGN-WB3",
          "GET /center/pending 显示 1 条待核对记录及缺失前因")
    a3c = call("GET", C + "/items/ART-03")
    check(a3c["custody"]["phase"] == "held" and a3c["custody"]["museum_id"] == "M1",
          "缺少前因的签收不更改保管状态：中心仍确认 ART-03 在起始馆 M1")
    check([e["op_id"] for e in a3c["events"]] == ["OP-REG-ART-03"],
          "ART-03 事件链目前只有中心登记事件")
    check(len(a3c["pending_records"]) == 1
          and a3c["pending_records"][0]["op_id"] == "OP-M3-SIGN-WB3",
          "原件视图可关联到引用它的待核对记录")

    step("中心对账场景 B：继续乱序补报 dispatch/open/sign/dispatch/seal，全部先留存")
    for op in ("OP-M2-DISP-WB3", "OP-M2-OPEN-BXOUT", "OP-M2-SIGN-WB1",
               "OP-M1-DISP-WB1", "OP-M1-SEAL-BXOUT"):
        rr = upload(C, REC[op])
        check(rr["accepted"][0]["state"] == "pending",
              f"{op} 到达时前因仍不齐 → pending（{rr['accepted'][0]['blocked_reason'][:48]}）")
    check(call("GET", C + "/pending")["count"] == 6, "待核对累计 6 条（含最先签收）")

    step("重启中心进程：pending 记录持久，启动对账不会凭空推进缺因记录")
    SVCS["C"].restart()
    check(call("GET", C + "/pending")["count"] == 6, "重启后 6 条待核对记录仍在")
    check(call("GET", C + "/state")["records_pending"] == 6, "中心 /state 计数一致")

    step("中心对账场景 C：最后一条前因 OP-M1-SEAL-BXB 到齐 → 一次 reconcile 级联推进 7 条")
    rr_f = upload(C, REC["OP-M1-SEAL-BXOUT"])
    check(rr_f["accepted"][0]["state"] == "pending",
          "先到的 SEAL-BXOUT 仍因内箱 BX-B 封箱记录缺失而 pending")
    g = upload(C, REC["OP-M1-SEAL-BXB"])
    applied = set(g["applied_now"])
    check(applied == set(chain7),
          f"前因到齐后级联应用全部 7 条相关记录，实际推进 {len(g['applied_now'])} 条")
    check(call("GET", C + "/pending")["count"] == 0, "待核对队列清空，无需馆员重送")
    a3c = call("GET", C + "/items/ART-03")
    trace = [e["op_id"] for e in a3c["events"]]
    check(trace == ["OP-REG-ART-03"] + chain7,
          f"ART-03 逐件历史按因果完整有序: {trace}")
    check(a3c["custody"]["phase"] == "held" and a3c["custody"]["museum_id"] == "M3"
          and [p["box_id"] for p in a3c["custody"]["location"]["path"]] == ["BX-B"],
          "中心最终确认 ART-03 由 M3 保管、在 BX-B 箱中（与馆端一致）")

    step("中心补齐 WB-0002 链与 BX-A 封箱记录（分批上传、顺序无关）")
    g2 = upload(C, [REC["OP-M2-DISP-WB2"], REC["OP-M3-SIGN-WB2"]])
    check(set(g2["applied_now"]) == {"OP-M2-DISP-WB2", "OP-M3-SIGN-WB2"},
          "WB-0002 发出+签收一批到达后按序推进")
    a4c = call("GET", C + "/items/ART-04")
    check(a4c["custody"]["museum_id"] == "M3" and a4c["custody"]["location"]["type"] == "loose",
          "中心确认 ART-04 已由 M3 签收为散件")
    g3 = upload(C, REC["OP-M1-SEAL-BXA"])
    check(g3["applied_now"] == ["OP-M1-SEAL-BXA"], "BX-A 封箱记录上传并应用")
    a1c = call("GET", C + "/items/ART-01")
    check(a1c["custody"]["museum_id"] == "M1"
          and [p["box_id"] for p in a1c["custody"]["location"]["path"]] == ["BX-A"],
          "ART-01/02 仍在 M1 的 BX-A 中（未参与跨馆流转）")

    # ---------- 7. 旧凭单/旧记录重送 + 同号异内容 ----------
    step("旧凭单与旧记录重送：查回首次结果，已转运原件不回移")
    _, imp_old1 = relay(M1, M2, "WB-0001", os.path.join(relay_dir, "WB-0001-resend.json"))
    check(imp_old1.get("existed") is True and imp_old1["status"] == "signed",
          "旧凭单 WB-0001 再次人工转交 M2 → 返回已签收状态，不重复入账/不回移")
    sg_old = call("POST", f"{M2}/waybills/WB-0001/sign", body_sign_wb1)
    check(sg_old["waybill"]["status"] == "signed", "旧签收办理号重放仍查回首次结果")
    _, imp_old2 = relay(M2, M3, "WB-0002")
    check(imp_old2.get("existed") is True and imp_old2["status"] == "signed",
          "旧凭单 WB-0002 重送 M3 同样幂等")
    before_len = {iid: len(call("GET", C + f"/items/{iid}")["events"])
                  for iid, _ in items}
    rr_all = upload(C, list(REC.values()))
    check(all(a["replayed"] for a in rr_all["accepted"]),
          f"三馆 {len(REC)} 条旧记录整批重送中心 → 全部按 op_id 查回首次结果")
    after_len = {iid: len(call("GET", C + f"/items/{iid}")["events"])
                 for iid, _ in items}
    check(before_len == after_len, f"重送后各原件事件链长度不变 {after_len}")
    rr_one = upload(C, REC["OP-M3-SIGN-WB3"])
    check(rr_one["accepted"][0]["replayed"] is True
          and rr_one["accepted"][0]["state"] == "applied",
          "单条旧签收记录再次上报 → replayed/applied")
    import copy
    tampered = copy.deepcopy(REC["OP-M3-SIGN-WB3"])
    tampered["actor"] = {"actor_id": "LIB-FAKE", "actor_name": "伪造馆员"}
    tampered["record_hash"] = hash_obj({k: v for k, v in tampered.items()
                                        if k != "record_hash"})
    tam = expect_status(409, "POST", C + "/records", {"records": [tampered]})
    check("同号异内容" in tam["error"], f"同办理编号异内容上报中心被 409: {tam['error'][:60]}")
    a3c_after = call("GET", C + "/items/ART-03")
    check(a3c_after["custody"]["museum_id"] == "M3",
          "篡改/重送未使 ART-03 从 M3 移回 M1/M2")

    # ---------- 8. 迟到的 M3 拆箱记录 + 服务端 /sync ----------
    step("迟到记录：M3 拆 BX-B（取出 ART-03）稍后上报，中心照常推进；M3 /sync 上传")
    op_m3_open = call("POST", f"{M3}/boxes/BX-B/open",
                      {"op_id": "OP-M3-OPEN-BXB", "actor": ZHAO})
    check({e["id"] for e in op_m3_open["extracted"]} == {"ART-03"}, "M3 拆开 BX-B 取出 ART-03")
    up_open = upload(C, op_m3_open["record"])
    check(up_open["applied_now"] == ["OP-M3-OPEN-BXB"], "迟到拆箱记录到中心后立即应用")
    a3_final = call("GET", C + "/items/ART-03")
    check(a3_final["custody"]["phase"] == "held"
          and a3_final["custody"]["location"]["type"] == "loose"
          and a3_final["custody"]["museum_id"] == "M3",
          "中心确认 ART-03 最终为 M3 散件（事件链以 M3 拆箱收尾）")
    sync3 = call("POST", M3 + "/sync", {"center_url": C})
    check(sync3["sent"] == 3
          and all(r["state"] == "applied" for r in sync3["center"]["accepted"]),
          f"M3 服务端 /sync 上传本馆 3 条记录（签收×2+拆箱×1），中心全部幂等确认")

    # ---------- 9. 并发等价逐笔 ----------
    step("并发验证：16 线程同发一件散件恰 1 笔成功；8 件并行封箱+发出全部成功")
    race_iid = "ART-RACE-01"
    call("POST", C + "/items", {"item_id": race_iid, "name": "并发争用原件",
                                "initial_museum_id": "M1",
                                "register_op_id": f"OP-REG-{race_iid}"})
    cc_ids = [f"ART-CC{i:02d}" for i in range(1, 9)]
    for iid in cc_ids:
        call("POST", C + "/items", {"item_id": iid, "name": f"并发装箱原件 {iid}",
                                    "initial_museum_id": "M1",
                                    "register_op_id": f"OP-REG-{iid}"})

    def race_attempt(i):
        body = {"op_id": f"OP-RACE-DISP-{i:02d}", "waybill_id": f"WB-RACE-{i:02d}",
                "handover_id": f"HD-RACE-{i:02d}",
                "target": {"kind": "item", "id": race_iid}, "to_museum": "M2",
                "actor": {"actor_id": "LIB-CONC"}}
        return try_call("POST", M1 + "/dispatch", body)

    with ThreadPoolExecutor(max_workers=16) as ex:
        race_results = list(ex.map(race_attempt, range(16)))
    race_ok = [p for st, p in race_results if st == 201]
    race_409 = [p for st, p in race_results if st == 409]
    check(len(race_ok) == 1 and len(race_409) == 15,
          f"16 笔并发发出同一散件：恰 1 笔 201、15 笔 409（全局锁+事务等价逐笔）")
    win = race_ok[0]
    win_wb = win["ticket"]["waybill_id"]
    race_item = call("GET", f"{M1}/items/{race_iid}")
    check(race_item["custody"]["phase"] == "in_transit"
          and race_item["custody"]["waybill_id"] == win_wb,
          f"争用结果唯一：{race_iid} 仅在凭单 {win_wb} 在途")
    wb_list = call("GET", M1 + "/waybills")["waybills"]
    race_wbs = [w for w in wb_list if w["target_id"] == race_iid]
    check(len(race_wbs) == 1, f"该原件在 M1 仅生成 1 张凭单: {[w['waybill_id'] for w in race_wbs]}")
    _, imp_race = relay(M1, M2, win_wb)
    sg_race = call("POST", f"{M2}/waybills/{win_wb}/sign",
                    {"op_id": "OP-M2-SIGN-RACE", "actor": CHEN})
    check(sg_race["waybill"]["status"] == "signed", "并发胜出凭单在 M2 正常签收")

    def seal_cc(i):
        iid = f"ART-CC{i:02d}"
        body = {"op_id": f"OP-SEAL-CC{i:02d}", "box_id": f"BX-CC{i:02d}",
                "seal_no": f"SEAL-CC{i:02d}",
                "contents": [{"kind": "item", "id": iid}],
                "actor": {"actor_id": "LIB-CONC"}}
        return try_call("POST", M1 + "/seals", body)

    with ThreadPoolExecutor(max_workers=8) as ex:
        seal_res = list(ex.map(seal_cc, range(1, 9)))
    check(all(st == 201 for st, _ in seal_res), "8 件互不相交原件并发封箱全部 201")

    def disp_cc(i):
        body = {"op_id": f"OP-DISP-CC{i:02d}", "waybill_id": f"WB-CC{i:02d}",
                "handover_id": f"HD-CC{i:02d}",
                "target": {"kind": "box", "id": f"BX-CC{i:02d}"}, "to_museum": "M2",
                "actor": {"actor_id": "LIB-CONC"}}
        return try_call("POST", M1 + "/dispatch", body)

    with ThreadPoolExecutor(max_workers=8) as ex:
        disp_res = list(ex.map(disp_cc, range(1, 9)))
    check(all(st == 201 for st, _ in disp_res), "8 只新箱并发发出 M2 全部 201")
    disp_now = call("GET", M1 + "/disposable")
    remain_cc = {x["item_id"] for x in disp_now["loose_items"]} | \
                {x["box_id"] for x in disp_now["sealed_boxes"]}
    check(not any(f"CC" in x for x in remain_cc), "并发封发后 M1 可处置集中无 CC 单元残留")
    for i in range(1, 9):
        wid = f"WB-CC{i:02d}"
        relay(M1, M2, wid)
        call("POST", f"{M2}/waybills/{wid}/sign",
             {"op_id": f"OP-M2-SIGN-CC{i:02d}", "actor": CHEN})
    check(True, "8 只并发箱依次人工转交 M2 并整批签收完成")

    step("并发批次记录整包上传中心（含此前已传记录的重送），中心固定点全部对账")
    rec_all_now = {}
    for base in (M1, M2, M3):
        rec_all_now.update(ops_map(base))
    batch_up = upload(C, list(rec_all_now.values()))
    new_applied = set(batch_up["applied_now"])
    cc_expected = {f"OP-SEAL-CC{i:02d}" for i in range(1, 9)} | \
                  {f"OP-DISP-CC{i:02d}" for i in range(1, 9)} | \
                  {f"OP-M2-SIGN-CC{i:02d}" for i in range(1, 9)} | \
                  {win["op_id"], "OP-M2-SIGN-RACE"}
    check(cc_expected <= new_applied,
          f"并发链 {len(cc_expected)} 条新记录全部应用（含级联）；本次新应用 {len(new_applied)} 条")
    check(call("GET", C + "/pending")["count"] == 0, "中心无待核对积压")
    for i in range(1, 9):
        d = call("GET", C + f"/items/ART-CC{i:02d}")
        check(d["custody"]["museum_id"] == "M2"
              and [p["box_id"] for p in d["custody"]["location"]["path"]] == [f"BX-CC{i:02d}"],
              f"ART-CC{i:02d} 中心对账结果：M2 的 BX-CC{i:02d} 内")
    d_race = call("GET", C + f"/items/{race_iid}")
    check(d_race["custody"]["museum_id"] == "M2"
          and d_race["custody"]["location"]["type"] == "loose",
          "并发争用原件 ART-RACE-01 中心最终确认为 M2 散件（唯一胜出笔）")

    # ---------- 10. M1 重启后续办 ----------
    step("重启 M1 馆端：旧幂等重放成功，并用仍在馆的 ART-05/06 新封箱发 M3")
    SVCS["M1"].restart()
    rp = call("POST", M1 + "/seals", body_seal_bxa)
    check(rp["op_id"] == "OP-M1-SEAL-BXA" and rp["box"]["box_id"] == "BX-A",
          "M1 重启后旧封箱办理编号同内容重放仍返回首次结果")
    body_seal_restart = {"op_id": "OP-M1-SEAL-RESTART", "box_id": "BX-RESTART",
                         "seal_no": "SEAL-RESTART-01",
                         "contents": [{"kind": "item", "id": "ART-05"},
                                      {"kind": "item", "id": "ART-06"}], "actor": WANG}
    rs = call("POST", M1 + "/seals", body_seal_restart)
    check(rs["box"]["box_id"] == "BX-RESTART", "重启后 M1 正常办理新封箱（ART-05/06）")
    rd = call("POST", M1 + "/dispatch",
              {"op_id": "OP-M1-DISP-RESTART", "waybill_id": "WB-RESTART",
               "handover_id": "HD-RESTART-01",
               "target": {"kind": "box", "id": "BX-RESTART"}, "to_museum": "M3",
               "actor": WANG, "carrier": RELAY_NOTE})
    check(rd["ticket"]["manifest_hash"] == hash_obj(rd["ticket"]["manifest"]),
          "重启后发出凭单 WB-RESTART 生成成功")
    relay(M1, M3, "WB-RESTART", os.path.join(relay_dir, "WB-RESTART.json"))
    call("POST", f"{M3}/waybills/WB-RESTART/sign",
         {"op_id": "OP-M3-SIGN-RESTART", "actor": ZHAO})
    up_r = upload(C, [rs["record"], rd["record"],
                      call("GET", M3 + "/ops")["records"][-1]])
    check(call("GET", C + "/pending")["count"] == 0, "重启后续办记录上传对账无积压")
    for iid in ("ART-05", "ART-06"):
        d = call("GET", C + f"/items/{iid}")
        check(d["custody"]["museum_id"] == "M3"
              and [p["box_id"] for p in d["custody"]["location"]["path"]] == ["BX-RESTART"],
              f"{iid} 经重启后新链路由中心确认在 M3 的 BX-RESTART 中")

    # ---------- 11. 服务自检 + 直连 SQLite 终检 ----------
    step("四个服务 /verify 自检与直接只读 SQLite 复核")
    for name, base in (("center", C), ("M1", M1), ("M2", M2), ("M3", M3)):
        v = call("GET", base + "/verify")
        bad = [c for c in v["checks"] if not c["ok"]]
        check(v["ok"] and not bad,
              f"{name} 自检全部通过（{len(v['checks'])} 项检查"
              + (f"，失败 {bad}" if bad else "）"))

    def ro_db(path):
        c = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        c.row_factory = sqlite3.Row
        return c

    cc = ro_db(c_db)
    states = {r["apply_state"]: r["c"] for r in cc.execute(
        "SELECT apply_state,COUNT(*) c FROM cen_records GROUP BY apply_state")}
    check(states == {"applied": cc.execute("SELECT COUNT(*) c FROM cen_records").fetchone()["c"]},
          f"中心 {states}：所有上报记录均已应用，无遗留 pending")
    n_ev = cc.execute("SELECT COUNT(*) c FROM cen_item_events").fetchone()["c"]
    n_items_c = cc.execute("SELECT COUNT(*) c FROM cen_items").fetchone()["c"]
    check(n_items_c == 15, f"中心登记原件 15 件（6 主线 + 1 争用 + 8 并发）实际 {n_items_c}")
    # 逐件事件链关键长度
    len_a3 = cc.execute("SELECT COUNT(*) c FROM cen_item_events WHERE item_id='ART-03'"
                        ).fetchone()["c"]
    check(len_a3 == 9, f"ART-03 事件链 9 条（登记+封×2+发×2+签×2+拆×2）实际 {len_a3}")
    len_a4 = cc.execute("SELECT COUNT(*) c FROM cen_item_events WHERE item_id='ART-04'"
                        ).fetchone()["c"]
    check(len_a4 == 7, f"ART-04 事件链 7 条（登记+封外箱+WB1发签拆+WB2发签）实际 {len_a4}")
    len_race = cc.execute("SELECT COUNT(*) c FROM cen_item_events WHERE item_id='ART-RACE-01'"
                          ).fetchone()["c"]
    check(len_race == 3, f"ART-RACE-01 事件链 3 条（登记+发出+签收）实际 {len_race}")
    cc.close()

    for name, path in (("M1", m1_db), ("M2", m2_db), ("M3", m3_db)):
        mc = ro_db(path)
        dup_seals = [r[0] for r in mc.execute(
            "SELECT seal_no FROM cus_boxes GROUP BY seal_no HAVING COUNT(*)>1")]
        check(not dup_seals, f"{name} 封签号无重复（{mc.execute('SELECT COUNT(*) c FROM cus_boxes' ).fetchone()['c']} 只箱）")
        orphan = mc.execute(
            "SELECT COUNT(*) c FROM cus_units u WHERE u.status='packed' AND"
            " NOT EXISTS (SELECT 1 FROM cus_units b WHERE b.unit_kind='box'"
            " AND b.unit_id=u.container_box_id)").fetchone()["c"]
        check(orphan == 0, f"{name} 套装投影无悬空容器")
        n_idem = mc.execute("SELECT COUNT(*) c FROM cus_idem").fetchone()["c"]
        check(n_idem >= 4, f"{name} 幂等办理记录持久化 {n_idem} 条（重启可重放）")
        mc.close()

    # 最终中心逐件去向总览
    step("中心逐件去向总览（最后确认保管馆 / 在途交接）")
    final_items = call("GET", C + "/items")["items"]
    for it in final_items:
        cu = it["custody"]
        if cu["phase"] == "in_transit":
            where = f"在途 {cu.get('from_museum')}→{cu.get('to_museum')} 凭单 {cu.get('waybill_id')}"
        elif cu["phase"] == "held":
            loc = cu.get("location", {})
            box = (loc.get("path") or [{}])[-1].get("box_id") if loc.get("path") else None
            where = f"保管馆 {cu['museum_id']}" + (f"，箱路径 {[p['box_id'] for p in loc['path']]}" if loc.get("path") else "，散件")
        else:
            where = f"状态 {cu['phase']}"
        print(f"  · {it['item_id']:14s} {it['name'][:18]:20s} {where}")
    check(all(it["custody"]["phase"] in ("held", "in_transit") for it in final_items),
          "全部原件在中心都有最后确认的保管或在途状态")
    check(os.path.exists(os.path.join(relay_dir, "WB-0001.json"))
          and os.path.exists(os.path.join(relay_dir, "WB-0003.json")),
          f"人工转交凭单信封已落盘: {relay_dir}")

    print("\n全部检查通过：CUSTODY DEMO PASS")
    print(f"演示产物与日志目录: {WORKDIR}")
    print(f"可直接用 curl 重放的凭单信封: {relay_dir}")
    print("HTTP 用法见 README.md「借展原件保管（custody_server.py）」一节")


if __name__ == "__main__":
    rc = 0
    try:
        main()
    except Exception as e:  # noqa: BLE001
        rc = 1
        import traceback
        traceback.print_exc()
        print(f"\nCUSTODY DEMO FAIL: {type(e).__name__}: {e}", file=sys.stderr)
    finally:
        for s in SVCS.values():
            s.stop()
    sys.exit(rc)
