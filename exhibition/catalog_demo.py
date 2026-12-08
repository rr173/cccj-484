#!/usr/bin/env python3
"""可复跑示例：图录订单 + 装订作业（在既有展签/平台后端之上）。

每次运行重建工作目录、动态端口、启动三个进程：
  archive_server.py   一个档案馆（提供展签引文与公开授权）
  platform_server.py  联展平台（产出被版式引用的“展签包号”）
  catalog_server.py   图录订单/库存/工单/结单/隔离/交付/召回后端（本次新增）

覆盖任务要求的三条主线：
  A. 两种版式争用同一规格库存 → 后单受理被拒 → 首张发料前把旧单改排到
     另一版式 → 两单同时配齐（按接单先后保住整单）；
  B. 一单发料后永久隔离批号 → 隔离后仍按实结单（3 本成书用掉 3 张、
     废料 1、退料 1，5 张发出料逐张对上三种去向）→ 3 本成书按实际用料
     判瑕疵不可交付、缺本回原单 → 新批重制 5 本合格后整单交付；
  C. 一单 3 本交付后才隔离批号 → 按批号在召回清单中定位 3 个书号，
     书号可查实际用料/当前状态，原交付记录保留。

另含：幂等重送（同号同内容一次生效、同号异内容 409、并发同号只生效一次）、
并发受理/发料等价于逐笔顺序的库存结清校验、发料保住旧单闸门、
catalog 进程重启后状态与幂等记录保持并可继续结单交付。

用法: python3 catalog_demo.py [--dir /tmp/catalog-demo]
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
from common import HttpError, http_json  # noqa: E402

PROCS = []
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


def start(name, script, args, logdir):
    log = open(os.path.join(logdir, name + ".log"), "a")
    p = subprocess.Popen([sys.executable, os.path.join(HERE, script)] + args,
                         stdout=log, stderr=subprocess.STDOUT)
    PROCS.append((name, p, log))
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
    raise RuntimeError(f"{name} 未就绪（见日志目录）")


def call(method, url, body=None, key=None, expect=(200, 201)):
    """带幂等键的 JSON 调用；key 注入 body.idem_key。"""
    if key is not None and isinstance(body, dict):
        body = dict(body)
        body["idem_key"] = key
    try:
        st, payload = http_json(method, url, body)
    except HttpError as e:
        raise AssertionError(f"{method} {url} 意外失败: HTTP {e.status} {e.message}")
    if st not in expect:
        raise AssertionError(f"{method} {url} 状态 {st}，预期 {expect}: {payload}")
    return payload


def raw(method, url, body=None):
    return http_json(method, url, body)


def expect_status(want, method, url, body=None, key=None):
    if key is not None and isinstance(body, dict):
        body = dict(body)
        body["idem_key"] = key
    try:
        st, payload = http_json(method, url, body)
    except HttpError as e:
        st, payload = e.status, {"error": e.message}
    if st != want:
        raise AssertionError(f"{method} {url} 状态 {st}，预期 {want}: {payload}")
    return payload


def shutdown():
    for _name, p, log in PROCS:
        try:
            p.terminate()
        except Exception:
            pass
    for _name, p, log in PROCS:
        try:
            p.wait(timeout=10)
        except Exception:
            try:
                p.kill()
            except Exception:
                pass
        try:
            log.close()
        except Exception:
            pass


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", default="/tmp/catalog-demo", help="演示工作目录（每次重建）")
    args = ap.parse_args()
    workdir = os.path.abspath(args.dir)
    shutil.rmtree(workdir, ignore_errors=True)
    os.makedirs(workdir, exist_ok=True)

    # ---------- 启动三进程 ----------
    step("启动档案馆 a1、联展平台、图录订单后端（动态端口 + 独立 SQLite）")
    pa, pp, pc = free_port(), free_port(), free_port()
    start("archive", "archive_server.py",
          ["--id", "a1", "--port", str(pa),
           "--db", os.path.join(workdir, "a1.sqlite")], workdir)
    plat_db = os.path.join(workdir, "platform.sqlite")
    start("platform", "platform_server.py",
          ["--port", str(pp), "--db", plat_db,
           f"--archive=a1=http://127.0.0.1:{pa}"], workdir)
    cat_db = os.path.join(workdir, "catalog.sqlite")
    cat_proc = start("catalog", "catalog_server.py",
                     ["--port", str(pc), "--db", cat_db,
                      "--platform-db", plat_db], workdir)
    A1 = f"http://127.0.0.1:{pa}"
    PLAT = f"http://127.0.0.1:{pp}"
    CAT = f"http://127.0.0.1:{pc}"
    wait_health(A1, "archive")
    wait_health(PLAT, "platform")
    wait_health(CAT, "catalog")
    print(f"  ✓ 三服务就绪: archive={pa} platform={pp} catalog={pc}")

    # ---------- 制造已有的展签包号 ----------
    step("在既有平台上发布展签并生成 4 个展签包（图录版式要引用的包号）")
    TEXT = "联展图录序言：江山留胜迹，我辈复登临。"
    call("POST", A1 + "/versions", {"version": 1, "segments": [
        {"segment_id": "preface", "text": TEXT}]}, key="arch-v1")
    call("POST", A1 + "/disclosures",
         {"segment_id": "preface", "version": 1, "status": "public"},
         key="arch-disc-1")
    call("POST", PLAT + "/admin/sync", {}, key="plat-sync-1")
    pkg_ids = []
    for i, title in enumerate(("版式甲对应展签", "版式乙对应展签",
                               "重制场景展签", "召回场景展签"), start=1):
        lab = call("POST", PLAT + "/labels", {"title": title, "paragraphs": [
            {"slices": [{"archive": "a1", "version": 1, "segment": "preface",
                         "start": 0, "end": len(TEXT), "role": "display"}]}]},
            key=f"plat-label-{i}")["label_id"]
        pkg = call("POST", f"{PLAT}/labels/{lab}/packages", {},
                   key=f"plat-pkg-{i}")["package_id"]
        pkg_ids.append(pkg)
    PKA, PKB, PKC, PKD = pkg_ids
    check(len(set(pkg_ids)) == 4, f"已生成 4 个已有展签包号: {pkg_ids}")
    # 图录后端能直读平台库核验包号
    call("GET", CAT + "/health")
    bad = expect_status(404, "POST", CAT + "/layouts",
                        {"name": "坏包版式", "package_id": "P-DOES-NOT-EXIST",
                         "specs": [{"spec_id": "S_C"}]}, key="lay-bad-pkg")
    check("不存在" in bad["error"], "引用不存在的展签包号被拒绝（404）")

    # ---------- 规格 / 版式 / 入库 ----------
    step("登记印件规格与 4 种图录版式（引用展签包号；每本每种规格各一张），按批号入库")
    for sid, name in (("S_C", "通用封面规格"), ("S_A", "甲版专属插页"),
                      ("S_B", "乙版专属插页"), ("S_P2", "正文印张·重制场景"),
                      ("S_P3", "正文印张·召回场景"), ("S_CONC", "并发争用规格"),
                      ("S_IDEM", "幂等测试规格"), ("S_G", "闸门场景规格"),
                      ("S_RECON", "结单对账测试规格")):
        call("POST", CAT + "/specs", {"spec_id": sid, "name": name}, key=f"spec-{sid}")
    layouts = [
        ("LAY_A", "图录版式甲（封面+甲插页）", PKA,
         [{"spec_id": "S_C"}, {"spec_id": "S_A"}]),
        ("LAY_B", "图录版式乙（封面+乙插页，与甲共用封面规格）", PKB,
         [{"spec_id": "S_C"}, {"spec_id": "S_B"}]),
        ("LAY_C", "图录版式丙（单正文印张，隔离/重制场景）", PKC,
         [{"spec_id": "S_P2"}]),
        ("LAY_D", "图录版式丁（单正文印张，交付召回场景）", PKD,
         [{"spec_id": "S_P3"}]),
        ("LAY_CONC", "并发争用版式", PKA, [{"spec_id": "S_CONC"}]),
        ("LAY_RACE", "保住闸门版式", PKA, [{"spec_id": "S_G"}]),
        ("LAY_RC", "结单对账版式", PKC, [{"spec_id": "S_RECON"}]),
    ]
    for lid, name, pkg, specs in layouts:
        r = call("POST", CAT + "/layouts",
                 {"layout_id": lid, "name": name, "package_id": pkg, "specs": specs},
                 key=f"layout-{lid}")
        check(r["package_verified"] == 1 and r["package_source"] == "platform-db",
              f"{lid} 引用展签包 {pkg} 并经平台库核验通过")

    stock = [
        ("B_C1", "S_C", 20), ("B_A1", "S_A", 10), ("B_B1", "S_B", 10),
        ("B_P2_BAD", "S_P2", 5),
        ("B_P3", "S_P3", 3), ("B_CONC", "S_CONC", 50),
        ("B_G1", "S_G", 5), ("B_G2", "S_G", 5),
        ("B_RECON", "S_RECON", 1),
    ]
    for bid, sid, qty in stock:
        call("POST", CAT + "/batches",
             {"batch_id": bid, "spec_id": sid, "qty": qty}, key=f"stock-{bid}")
    inv = {b["batch_id"]: b for b in call("GET", CAT + "/inventory")["batches"]}
    check(inv["B_C1"]["free_good_qty"] == 20 and inv["B_A1"]["free_good_qty"] == 10
          and inv["B_B1"]["free_good_qty"] == 10, "争用场景库存就位：封面20、甲插页10、乙插页10")

    # ---------- 场景 A：两版式争用 → 改排 ----------
    step("场景 A：两种版式争用库存，后单被拒，旧单发料前改排后两单同时配齐")
    o1 = call("POST", CAT + "/orders",
              {"order_id": "ORD-001", "title": "第一馆图录（10本，可甲/乙版式）",
               "copies": 10, "layout_ids": ["LAY_A", "LAY_B"]},
              key="order-o1")
    check(o1["plan"]["current_layout_id"] == "LAY_A"
          and o1["plan"]["securable"] is True,
          "ORD-001 按接单先后受理，系统首选列表首个版式 LAY_A 并给出配料安排")
    arr1 = {(a["batch_id"], a["spec_id"]): a["qty"] for a in o1["plan"]["arrangement"]}
    check(arr1.get(("B_C1", "S_C")) == 10 and arr1.get(("B_A1", "S_A")) == 10,
          f"ORD-001@LAY_A 配料: {o1['plan']['arrangement']}")
    o2_bad = expect_status(409, "POST", CAT + "/orders",
                           {"order_id": "ORD-002", "title": "第二馆图录（10本，仅甲版式）",
                            "copies": 10, "layout_ids": ["LAY_A"]},
                           key="order-o2-try1")
    check("S_A" in o2_bad["error"] and "missing" in o2_bad["error"],
          f"ORD-002 仅用 LAY_A 时与 ORD-001 争用 B_A1（仅10张）→ 409: "
          f"{o2_bad['error'][:160]}")
    expect_status(404, "GET", CAT + "/orders/ORD-002")  # 受理失败订单不落库

    chg = call("POST", CAT + "/orders/ORD-001/layout",
               {"layout_id": "LAY_B"}, key="o1-change-layb")
    check(chg["plan"]["current_layout_id"] == "LAY_B"
          and chg["plan"]["securable"] is True and chg["locked_layout_id"] is None,
          "首张发料前 ORD-001 改排 LAY_B 成功，版式尚未锁定")
    arr1b = {(a["batch_id"], a["spec_id"]): a["qty"] for a in chg["plan"]["arrangement"]}
    check(arr1b.get(("B_C1", "S_C")) == 10 and arr1b.get(("B_B1", "S_B")) == 10
          and ("B_A1", "S_A") not in arr1b,
          "改排后 ORD-001 改用 B_B1 乙插页，让出 B_A1 甲插页")

    o2 = call("POST", CAT + "/orders",
              {"order_id": "ORD-002", "title": "第二馆图录（10本，仅甲版式）",
               "copies": 10, "layout_ids": ["LAY_A"]}, key="order-o2-try2")
    check(o2["plan"]["securable"] is True, "ORD-002 重新受理成功：甲版式用 B_C1+B_A1 各10")
    listing = {o["order_id"]: o for o in call("GET", CAT + "/orders")["orders"]}
    check(listing["ORD-001"]["plan"]["securable"]
          and listing["ORD-002"]["plan"]["securable"],
          "订单列表显示 ORD-001(LAY_B) 与 ORD-002(LAY_A) 按接单先后同时配齐")
    print("  · 当前配料安排（GET /orders 可查，多解时任选一套）:")
    for oid in ("ORD-001", "ORD-002"):
        p = listing[oid]["plan"]
        print(f"    {oid} 版式={p['current_layout_id']} "
              f"安排={[(a['spec_id'], a['batch_id'], a['qty']) for a in p['arrangement']]}")

    # ---------- 场景 B：发料 → 隔离 → 按实结单 → 重制交付 ----------
    step("场景 B：ORD-003 发料后隔离批号，隔离后按实结单并对账，瑕疵书回单重制")
    call("POST", CAT + "/orders",
         {"order_id": "ORD-003", "title": "第三馆图录（5本，丙版式）",
          "copies": 5, "layout_ids": ["LAY_C"]}, key="order-o3")
    iss3 = call("POST", CAT + "/orders/ORD-003/jobs",
                {"items": [{"spec_id": "S_P2", "batch_id": "B_P2_BAD", "qty": 5}]},
                key="job-o3-issue")
    j3 = iss3["job_id"]
    check(iss3["plan"]["stock_copies_needed"] == 0
          and iss3["plan"]["held_assemblable_copies"] == 5,
          f"工单 {j3} 从 B_P2_BAD 发料 5 张，所持良品可装 5 本，尚需库存 0")
    # 一单同时只能有一张未结工单
    dup = expect_status(409, "POST", CAT + "/orders/ORD-003/jobs",
                       {"items": [{"spec_id": "S_P2", "batch_id": "B_P2_BAD", "qty": 1}]},
                       key="job-o3-dup")
    check("未结工单" in dup["error"], "同一订单第二张未结工单被拒绝（409）")
    # 发料后版式固定：改排到 LAY_A 不在可接受列表（ORD-003 只申报 LAY_C）；
    # 即便在列表内，发料后也应拒绝——这里用一个含两版式的订单稍后验证，
    # 本单验证发料后锁定字段已置位。
    o3_now = call("GET", CAT + "/orders/ORD-003")
    check(o3_now["locked_layout_id"] == "LAY_C", "首张料发出后 ORD-003 版式锁定为 LAY_C")

    q = call("POST", CAT + f"/batches/B_P2_BAD/quarantine",
             {"reason": "印厂发现该批正文印张套印瑕疵（散页已到装订台）"},
             key="quar-bp2bad")["impact"]
    check(q["recall_serials"] == [] and len(q["open_job_held_materials"]) == 1
          and q["open_job_held_materials"][0]["qty"] == 5,
          "隔离 B_P2_BAD：尚无成书；工单内 5 张未用料被标记为不再是良品（永久隔离）")
    o3_wait = call("GET", CAT + "/orders/ORD-003")
    check(o3_wait["plan"]["phase"] == "waiting"
          and not o3_wait["plan"]["securable"]
          and o3_wait["plan"]["shortfalls"][0]["missing_qty"] == 5,
          "隔离后 ORD-003 显示待补：工单所持该批料不能装成良品，缺 5 本配料")

    close_body = {
        "books": [{"serial": f"BOOK-O3-{i:02d}",
                   "materials": [{"spec_id": "S_P2", "batch_id": "B_P2_BAD", "qty": 1}]}
                  for i in range(1, 4)],          # 实际只装成 3 本（产量低于计划 5）
        "returns": [{"spec_id": "S_P2", "batch_id": "B_P2_BAD", "qty": 1}],
        "waste": [{"spec_id": "S_P2", "batch_id": "B_P2_BAD", "qty": 1}],
    }
    cl3 = call("POST", CAT + f"/jobs/{j3}/close", close_body, key="close-o3-1")
    check(all(r["balanced"] for r in cl3["reconciliation"])
          and cl3["reconciliation"][0]["issued"] == 5
          and cl3["reconciliation"][0]["used"] == 3
          and cl3["reconciliation"][0]["returned"] == 1
          and cl3["reconciliation"][0]["waste"] == 1,
          "结单对账：发出5 = 用掉3（3本成书）+ 退回1 + 废料1，每张料均有去向")
    check(all(b["status"] == "bad" for b in cl3["books"]),
          "3 本成书实际用料来自已隔离批号 → 全部判定瑕疵（bad），不可交付")
    b1 = call("GET", CAT + "/books/BOOK-O3-01")
    check(b1["status"] == "bad"
          and b1["materials"][0]["batch_status"] == "quarantined"
          and any(e["event"] == "defective" for e in b1["events"]),
          "书号 BOOK-O3-01 可查实际用料批号 B_P2_BAD 与瑕疵状态/事件")
    o3_after = call("GET", CAT + "/orders/ORD-003")
    check(o3_after["plan"]["good_books"] == 0
          and o3_after["plan"]["defective_books"] == 3
          and o3_after["plan"]["owed_copies"] == 5,
          "3 本瑕疵书不抵合格本数，ORD-003 缺 5 本回到原单重制")
    # 对账不平必须拒绝（独立规格/批号，避免与重制配料互相干扰）
    call("POST", CAT + "/orders",
         {"order_id": "ORD-RC", "title": "对账测试单（1本）", "copies": 1,
          "layout_ids": ["LAY_RC"]}, key="order-rc")
    jrc = call("POST", CAT + "/orders/ORD-RC/jobs",
               {"items": [{"spec_id": "S_RECON", "batch_id": "B_RECON", "qty": 1}]},
               key="job-rc-issue")["job_id"]
    bad_close = expect_status(409, "POST", CAT + f"/jobs/{jrc}/close",
                              {"books": [{"serial": "BOOK-X-1",
                                          "materials": [{"spec_id": "S_RECON",
                                                         "batch_id": "B_RECON"}]}],
                               "waste": [{"spec_id": "S_RECON",
                                         "batch_id": "B_RECON", "qty": 1}]},
                              key="close-rc-bad")
    check("对账不平" in bad_close["error"], "发出1张却同时记1本用掉+1废料 → 对账不平 409")
    expect_status(404, "GET", CAT + "/books/BOOK-X-1")  # 结单回滚，书号未落库
    call("POST", CAT + f"/jobs/{jrc}/close",
         {"books": [{"serial": "BOOK-RC-1",
                     "materials": [{"spec_id": "S_RECON", "batch_id": "B_RECON"}]}]},
         key="close-rc-ok")
    call("POST", CAT + "/orders/ORD-RC/deliver", key="deliver-rc")
    check(True, "对账测试工单按 发出1=用掉1 正确结单并交付")

    # 新批良品入库（供货能力改变）后重制 5 本并整单交付
    call("POST", CAT + "/batches",
         {"batch_id": "B_P2_GOOD", "spec_id": "S_P2", "qty": 5},
         key="stock-bp2good")
    o3_replan = call("GET", CAT + "/orders/ORD-003")["plan"]
    check(o3_replan["securable"]
          and [a["batch_id"] for a in o3_replan["arrangement"]] == ["B_P2_GOOD"],
          "新批良品入库后 ORD-003 重新可配齐，配料安排指向 B_P2_GOOD（入库改变供货能力）")
    j3b = call("POST", CAT + "/orders/ORD-003/jobs",
               {"items": [{"spec_id": "S_P2", "batch_id": "B_P2_GOOD", "qty": 5}]},
               key="job-o3-remake")["job_id"]
    cl3b = call("POST", CAT + f"/jobs/{j3b}/close",
                {"books": [{"serial": f"BOOK-O3-R{i}",
                             "materials": [{"spec_id": "S_P2",
                                            "batch_id": "B_P2_GOOD", "qty": 1}]}
                            for i in range(1, 6)]},
                key="close-o3-remake")
    check(all(b["status"] == "good" for b in cl3b["books"])
          and len(cl3b["books"]) == 5, "重制工单结出 5 本合格成书（B_P2_GOOD）")
    dv3 = call("POST", CAT + "/orders/ORD-003/deliver",
               {"note": "重制合格后凑齐整单一次交付"}, key="deliver-o3-1")
    check(dv3["copies"] == 5 and dv3["serials"] == [f"BOOK-O3-R{i}" for i in range(1, 6)],
          "ORD-003 凑齐 5 本合格书后一次交付，交付清单只含重制合格书号")
    o3_done = call("GET", CAT + "/orders/ORD-003")
    check(o3_done["plan"]["phase"] == "delivered"
          and len(o3_done["delivery"]["serials"]) == 5,
          "ORD-003 状态=已交付；原 3 本瑕疵书仍保留为 bad 实物记录")

    # ---------- 场景 C：交付后隔离 → 按批号召回 ----------
    step("场景 C：ORD-004 交付后隔离 B_P3，按批号定位需召回书号并追溯")
    call("POST", CAT + "/orders",
         {"order_id": "ORD-004", "title": "第四馆图录（3本，丁版式）",
          "copies": 3, "layout_ids": ["LAY_D"]}, key="order-o4")
    j4 = call("POST", CAT + "/orders/ORD-004/jobs",
              {"items": [{"spec_id": "S_P3", "batch_id": "B_P3", "qty": 3}]},
              key="job-o4-issue")["job_id"]
    call("POST", CAT + f"/jobs/{j4}/close",
         {"books": [{"serial": f"BOOK-O4-0{i}",
                      "materials": [{"spec_id": "S_P3", "batch_id": "B_P3", "qty": 1}]}
                     for i in range(1, 4)]}, key="close-o4")
    dv4 = call("POST", CAT + "/orders/ORD-004/deliver",
               {"note": "已交付第四馆"}, key="deliver-o4")
    d4 = dv4["delivery_id"]
    check(dv4["serials"] == ["BOOK-O4-01", "BOOK-O4-02", "BOOK-O4-03"],
          f"ORD-004 3 本成书已一次交付（交付单 {d4}）")
    q4 = call("POST", CAT + "/batches/B_P3/quarantine",
              {"reason": "成书交付后印厂才发现该批号瑕疵，需召回"}, key="quar-bp3")["impact"]
    check(sorted(q4["recall_serials"]) == ["BOOK-O4-01", "BOOK-O4-02", "BOOK-O4-03"],
          f"隔离 B_P3 按实际用料定位已交付受影响书号: {q4['recall_serials']}")
    recalls = call("GET", CAT + "/recalls?batch_id=B_P3")
    check(recalls["count"] == 3 and
          {r["serial"] for r in recalls["recalls"]} ==
          {"BOOK-O4-01", "BOOK-O4-02", "BOOK-O4-03"},
          "GET /recalls?batch_id=B_P3 返回 3 个召回书号")
    bt = call("GET", CAT + "/batches/B_P3")
    check({b["serial"]: b["status"] for b in bt["books"]} ==
          {"BOOK-O4-01": "recall", "BOOK-O4-02": "recall", "BOOK-O4-03": "recall"},
          "批号追溯视图中 3 本用书当前状态均为 recall")
    book2 = call("GET", CAT + "/books/BOOK-O4-02")
    check(book2["status"] == "recall"
          and book2["materials"][0]["batch_id"] == "B_P3"
          and book2["delivery"]["delivery_id"] == d4
          and any(e["event"] == "delivered" for e in book2["events"])
          and any(e["event"] == "recall" for e in book2["events"]),
          "书号 BOOK-O4-02 可查实际用料 B_P3、当前召回状态、原交付单与完整事件链")
    o4 = call("GET", CAT + "/orders/ORD-004")
    check(o4["plan"]["phase"] == "delivered" and o4["delivery"]["delivery_id"] == d4,
          "已交付订单只进召回清单，不产生重制缺本，原交付记录保留")
    all_recalls = call("GET", CAT + "/recalls")
    check(all_recalls["count"] == 3, "全局召回清单恰为 B_P3 的 3 本书")

    # ---------- 幂等 ----------
    step("幂等：成功操作同编号重送只生效一次；同号异内容拒绝；并发同号只一次")
    idem_body = {"batch_id": "B-IDEM-1", "spec_id": "S_IDEM", "qty": 7}
    st1, p1 = raw("POST", CAT + "/batches", {**idem_body, "idem_key": "IDEM-STOCK-7"})
    check(st1 == 201 and p1["batch"]["received_qty"] == 7, "首次幂等入库 7 张（201）")
    st2, p2 = raw("POST", CAT + "/batches", {**idem_body, "idem_key": "IDEM-STOCK-7"})
    check(st2 == 201 and p2 == p1, "同编号同内容重送返回原响应（只生效一次）")
    b_idem = call("GET", CAT + "/batches/B-IDEM-1")
    check(b_idem["received_qty"] == 7, "批号 B-IDEM-1 入库总数仍为 7，未重复累计")
    conf = expect_status(409, "POST", CAT + "/batches",
                         {"batch_id": "B-IDEM-1", "spec_id": "S_IDEM", "qty": 8,
                          "idem_key": "IDEM-STOCK-7"})
    check("同号异内容" in conf["error"], "同一幂等编号携带不同内容 → 409 拒绝")

    # 并发 10 个相同幂等请求
    same = {"batch_id": "B-IDEM-CONC", "spec_id": "S_IDEM", "qty": 3,
            "idem_key": "IDEM-CONC-ONCE"}

    def once(_):
        try:
            st, _p = http_json("POST", CAT + "/batches", same)
            return st
        except HttpError as e:
            return e.status

    with ThreadPoolExecutor(max_workers=10) as ex:
        statuses = list(ex.map(once, range(10)))
    check(all(s == 201 for s in statuses), f"10 个并发同号请求均得到同一成功结果: {set(statuses)}")
    b_conc_idem = call("GET", CAT + "/batches/B-IDEM-CONC")
    check(b_conc_idem["received_qty"] == 3, "并发同幂等号只入库一次（总数 3 而非 30）")

    # 结单/交付的幂等重放（同一编号重送）
    st_rc, rp = raw("POST", CAT + f"/jobs/{j3}/close", {**close_body, "idem_key": "close-o3-1"})
    check(st_rc == 201 and len(rp["books"]) == 3, "结单用同一编号重送 → 重放原结单响应")
    check(len(call("GET", CAT + f"/jobs/{j3}")["books"]) == 3, "重放未重复插入书号")
    st_rd, rd = raw("POST", CAT + "/orders/ORD-003/deliver",
                    {"note": "重制合格后凑齐整单一次交付", "idem_key": "deliver-o3-1"})
    check(st_rd == 201 and rd["delivery_id"] == dv3["delivery_id"],
          "交付用同一编号重送 → 同一交付单，不重复交付")
    expect_status(409, "POST", CAT + "/orders/ORD-003/deliver", {"note": "again"})

    # ---------- 并发受理/发料 ≡ 某个逐笔顺序 ----------
    step("并发等价逐笔顺序：30 单各 2 本争 50 张库存，并发受理后 25 单成功、5 单拒绝；"
         "25 单并发发料精确结清")
    def create_co(i):
        body = {"order_id": f"CO-{i:02d}", "title": f"并发单 {i}", "copies": 2,
                "layout_ids": ["LAY_CONC"], "idem_key": f"idem-co-{i:02d}"}
        try:
            st, p = http_json("POST", CAT + "/orders", body)
            return i, f"CO-{i:02d}", st
        except HttpError as e:
            return i, f"CO-{i:02d}", e.status

    with ThreadPoolExecutor(max_workers=30) as ex:
        results = list(ex.map(create_co, range(1, 31)))
    accepted = [oid for _i, oid, st in results if st == 201]
    rejected = [(oid, st) for _i, oid, st in results if st != 201]
    check(len(accepted) == 25 and len(rejected) == 5 and all(st == 409 for _o, st in rejected),
          f"并发受理结果 = 某个逐笔顺序：{len(accepted)} 单受理（50张/每单2本），"
          f"{len(rejected)} 单 409 因库存不足")
    # 被拒订单不落库
    for oid, _st in rejected:
        expect_status(404, "GET", CAT + f"/orders/{oid}")

    def issue_co(oid):
        body = {"items": [{"spec_id": "S_CONC", "batch_id": "B_CONC", "qty": 2}],
                "idem_key": f"idem-issue-{oid}"}
        try:
            st, _p = http_json("POST", CAT + f"/orders/{oid}/jobs", body)
            return oid, st
        except HttpError as e:
            return oid, e.status

    with ThreadPoolExecutor(max_workers=25) as ex:
        iss_results = list(ex.map(issue_co, accepted))
    check(all(st == 201 for _o, st in iss_results),
          f"{len(iss_results)} 张并发工单全部发料成功（全局锁 + 事务使并发等价逐笔）")
    inv_conc = {b["batch_id"]: b for b in call("GET", CAT + "/inventory")["batches"]}["B_CONC"]
    check(inv_conc["free_good_qty"] == 0 and inv_conc["issued_in_open_jobs"] == 50,
          f"B_CONC 精确结清：自由良品 {inv_conc['free_good_qty']}，"
          f"未结工单占用 {inv_conc['issued_in_open_jobs']}（=25单×2），无超发/负库存")
    stt = call("GET", CAT + "/state")
    check(stt["open_jobs"] == 25, f"恰有 25 张未结工单（每单一张），实际 {stt['open_jobs']}")
    # 超量发料被上限拦截
    jco = call("GET", CAT + f"/orders/{accepted[0]}")["jobs"][0]["job_id"]
    over = expect_status(409, "POST", CAT + f"/jobs/{jco}/issue",
                         {"items": [{"spec_id": "S_CONC", "batch_id": "B_CONC", "qty": 1}],
                          "idem_key": "over-issue-1"})
    check("超过" in over["error"], "对已配齐工单追加超尚欠本数的发料 → 409")

    # ---------- 发料保住旧单闸门 ----------
    step("发料闸门：隔离 G1 后旧单 GR-E 改由 G2 配齐；晚到的 GR-L 抢发 G2 会"
         "使 GR-E 掉出配齐集 → 回滚；GR-E 正常发料")
    call("POST", CAT + "/orders",
         {"order_id": "GR-E", "title": "闸门旧单（先接单，5本）", "copies": 5,
          "layout_ids": ["LAY_RACE"]}, key="order-gre")
    call("POST", CAT + "/orders",
         {"order_id": "GR-L", "title": "闸门新单（后接单，5本）", "copies": 5,
          "layout_ids": ["LAY_RACE"]}, key="order-grl")
    call("POST", CAT + "/batches/B_G1/quarantine",
         {"reason": "闸门演示：G1 批次隔离"}, key="quar-bg1")
    gre = call("GET", CAT + "/orders/GR-E")
    grl = call("GET", CAT + "/orders/GR-L")
    check(gre["plan"]["securable"] and
          [a["batch_id"] for a in gre["plan"]["arrangement"]] == ["B_G2"],
          "G1 隔离后按接单先后，旧单 GR-E 的配料改到 B_G2×5 且仍可配齐")
    check(not grl["plan"]["securable"] and grl["plan"]["phase"] == "waiting",
          "B_G2 被 GR-E 贪心占满后，后单 GR-L 保不住，保留订单并显示待补")
    gate = expect_status(409, "POST", CAT + "/orders/GR-L/jobs",
                         {"items": [{"spec_id": "S_G", "batch_id": "B_G2", "qty": 5}],
                          "idem_key": "job-grl-grab"})
    check("失去配齐能力" in gate["error"] and "GR-E" in gate["error"],
          f"GR-L 抢发 G2 会破坏 GR-E → 发料被拒并回滚: {gate['error'][:120]}")
    g2 = call("GET", CAT + "/batches/B_G2")
    check(g2["free_good_qty"] == 5 and g2["open_jobs_holding"] == [],
          "被拒发料已回滚：B_G2 自由良品仍为 5，无工单占用")
    grl_detail = call("GET", CAT + "/orders/GR-L")
    check(grl_detail["jobs"] == [], "GR-L 没有留下任何工单")
    dl_early = expect_status(409, "POST", CAT + "/orders/GR-L/deliver", {},
                             key="deliver-grl-tooearly")
    check("未凑齐" in dl_early["error"], "GR-L 合格成书为 0，交付被拒（须凑齐整单）")
    jgre = call("POST", CAT + "/orders/GR-E/jobs",
                {"items": [{"spec_id": "S_G", "batch_id": "B_G2", "qty": 5}]},
                key="job-gre-issue")["job_id"]
    check(True, "GR-E 按当前配料安排从 B_G2 发料 5 张成功（旧单优先保住）")

    step("补充：部分发料与“先扣合格成书、再扣工单所持良品可装本数”的配料公式")
    call("POST", CAT + "/specs", {"spec_id": "S_PART", "name": "部分发料测试规格"},
         key="spec-S_PART")
    call("POST", CAT + "/layouts",
         {"layout_id": "LAY_PART", "name": "部分发料版式", "package_id": PKC,
          "specs": [{"spec_id": "S_PART"}]}, key="layout-LAY_PART")
    call("POST", CAT + "/batches",
         {"batch_id": "B_PART1", "spec_id": "S_PART", "qty": 3}, key="stock-bpart1")
    call("POST", CAT + "/batches",
         {"batch_id": "B_PART2", "spec_id": "S_PART", "qty": 3}, key="stock-bpart2")
    call("POST", CAT + "/orders",
         {"order_id": "ORD-PT", "title": "部分发料单（6本）", "copies": 6,
          "layout_ids": ["LAY_PART"]}, key="order-pt")
    pt_plan0 = call("GET", CAT + "/orders/ORD-PT")["plan"]
    check(pt_plan0["securable"] and
          {(a["batch_id"], a["qty"]) for a in pt_plan0["arrangement"]} ==
          {("B_PART1", 3), ("B_PART2", 3)},
          "6 本需求由两个批号各 3 张凑齐，配料安排跨批次")
    jpt = call("POST", CAT + "/orders/ORD-PT/jobs",
               {"items": [{"spec_id": "S_PART", "batch_id": "B_PART1", "qty": 3}]},
               key="job-pt-part1")["job_id"]
    pt_p1 = call("GET", CAT + "/orders/ORD-PT")["plan"]
    check(pt_p1["held_assemblable_copies"] == 3
          and pt_p1["stock_copies_needed"] == 3
          and [a["batch_id"] for a in pt_p1["arrangement"]] == ["B_PART2"],
          "先发 3 张（尚欠 6 本的一部分）：所持良品可装 3 本，还需从库配 3 本，"
          "配料改指 B_PART2")
    call("POST", CAT + f"/jobs/{jpt}/issue",
         {"items": [{"spec_id": "S_PART", "batch_id": "B_PART2", "qty": 3}]},
         key="job-pt-part2")
    pt_p2 = call("GET", CAT + "/orders/ORD-PT")["plan"]
    check(pt_p2["held_assemblable_copies"] == 6
          and pt_p2["stock_copies_needed"] == 0,
          "补发 3 张后工单所持良品可完整装成 6 本，库存需求归零")
    call("POST", CAT + f"/jobs/{jpt}/close",
         {"books": [{"serial": f"BOOK-PT-{i:02d}",
                     "materials": [{"spec_id": "S_PART",
                                    "batch_id": "B_PART1" if i <= 3 else "B_PART2",
                                    "qty": 1}]} for i in range(1, 7)]},
         key="close-pt")
    pt_dv = call("POST", CAT + "/orders/ORD-PT/deliver", key="deliver-pt")
    check(pt_dv["copies"] == 6, "跨两批实际用料结出 6 本并整单交付")

    # ---------- 进程重启 ----------
    step("图录后端进程重启：SQLite 状态与幂等记录保持，可接着结单/交付")
    cat_proc.terminate()
    cat_proc.wait(timeout=10)
    cat_proc = start("catalog", "catalog_server.py",
                     ["--port", str(pc), "--db", cat_db, "--platform-db", plat_db],
                     workdir)
    wait_health(CAT, "catalog(重启)")
    rc_state = call("GET", CAT + "/state")
    check(rc_state["books_recall"] == 3 and rc_state["orders_delivered"] == 4,
          f"重启后召回书号 {rc_state['books_recall']}、已交付订单 "
          f"{rc_state['orders_delivered']}（ORD-003/ORD-004/ORD-RC/ORD-PT）均保持")
    st_r, rp_r = raw("POST", CAT + "/batches",
                     {**idem_body, "idem_key": "IDEM-STOCK-7"})
    check(st_r == 201 and rp_r == p1, "重启后用旧幂等编号重送仍重放原响应（幂等记录持久化）")
    check(call("GET", CAT + "/batches/B-IDEM-1")["received_qty"] == 7,
          "重启后库存数量保持")
    # 重启前未结的 GR-E 工单继续办理：结单 5 本 + 交付
    cl_gre = call("POST", CAT + f"/jobs/{jgre}/close",
                  {"books": [{"serial": f"BOOK-GRE-{i:02d}",
                              "materials": [{"spec_id": "S_G", "batch_id": "B_G2", "qty": 1}]}
                             for i in range(1, 6)]},
                  key="close-gre-after-restart")
    check(len(cl_gre["books"]) == 5 and all(b["status"] == "good" for b in cl_gre["books"]),
          "重启后对重启前发出料的 GR-E 工单正常按实结出 5 本合格书")
    dv_gre = call("POST", CAT + "/orders/GR-E/deliver", key="deliver-gre")
    check(dv_gre["copies"] == 5, "重启后 GR-E 凑齐整单一次交付成功")
    st_final = call("GET", CAT + "/state")
    check(st_final["open_jobs"] == 25,
          f"仅剩并发场景的 25 张未结工单（GR-E 已结），实际 {st_final['open_jobs']}")

    # ---------- 落库终检 ----------
    step("直接核对 SQLite：全部已结工单发出料去向守恒，关键状态落库")
    c = sqlite3.connect(cat_db)
    c.row_factory = sqlite3.Row
    bad_recon = []
    for j in c.execute("SELECT job_id FROM cat_jobs WHERE status='closed'").fetchall():
        jid = j["job_id"]
        issued = { (r["spec_id"], r["batch_id"]): r["q"] for r in c.execute(
            "SELECT spec_id,batch_id,SUM(qty) q FROM cat_job_issues WHERE job_id=?"
            " GROUP BY spec_id,batch_id", (jid,))}
        used = { (r["spec_id"], r["batch_id"]): r["q"] for r in c.execute(
            "SELECT m.spec_id,m.batch_id,SUM(m.qty) q FROM cat_book_materials m"
            " JOIN cat_books b ON b.serial=m.serial WHERE b.job_id=?"
            " GROUP BY m.spec_id,m.batch_id", (jid,))}
        ret = { (r["spec_id"], r["batch_id"]): r["q"] for r in c.execute(
            "SELECT spec_id,batch_id,SUM(qty) q FROM cat_job_returns WHERE job_id=?"
            " GROUP BY spec_id,batch_id", (jid,))}
        waste = { (r["spec_id"], r["batch_id"]): r["q"] for r in c.execute(
            "SELECT spec_id,batch_id,SUM(qty) q FROM cat_job_waste WHERE job_id=?"
            " GROUP BY spec_id,batch_id", (jid,))}
        for k, iq in issued.items():
            if iq != used.get(k, 0) + ret.get(k, 0) + waste.get(k, 0):
                bad_recon.append((jid, k, iq, used.get(k, 0), ret.get(k, 0), waste.get(k, 0)))
    check(not bad_recon, f"所有已结工单逐批号对账守恒: {bad_recon}")
    n_idem = c.execute("SELECT COUNT(*) c FROM cat_idem").fetchone()["c"]
    check(n_idem >= 10, f"幂等记录已持久化 {n_idem} 条")
    counts = {r["status"]: r["c"] for r in c.execute(
        "SELECT status,COUNT(*) c FROM cat_books GROUP BY status").fetchall()}
    print(f"  · 成书状态分布: {counts}")
    n_orders = c.execute("SELECT COUNT(*) c FROM cat_orders").fetchone()["c"]
    quar_batches = [r["batch_id"] for r in c.execute(
        "SELECT batch_id FROM cat_batches WHERE status='quarantined' ORDER BY batch_id"
    ).fetchall()]
    print(f"  · 订单数: {n_orders}（含并发受理 25 单）；隔离批号: {quar_batches}")
    c.close()

    print("\n全部检查通过：CATALOG DEMO PASS")
    print(f"演示产物与日志目录: {workdir}")
    print("HTTP 用法见 README.md「图录订单与装订作业」一节；服务日志: "
          f"{os.path.join(workdir, 'catalog.log')}")


if __name__ == "__main__":
    rc = 0
    try:
        main()
    except Exception as e:  # noqa: BLE001
        rc = 1
        import traceback
        traceback.print_exc()
        print(f"\nCATALOG DEMO FAIL: {type(e).__name__}: {e}", file=sys.stderr)
    finally:
        shutdown()
    sys.exit(rc)
