#!/usr/bin/env python3
"""可重跑演示：三个独立档案源 + 联展平台（SQLite 持久化）。

演示要点：
  1) 三馆独立启动，发布单调递增底稿版本与逐段公开决定；
  2) 跨馆组合引文（含仅用于署名核验、不展示的切片）；
  3) 版本包生成与离线校验；
  4) 跨版本拆并迁移：一变多（拆段）、多变一（并段）、重新排版直接迁移；
  5) 正文改写与多义对应 → 编辑审定；
  6) 撤回授权立即生效：公开索引/包目录/文件端点的缓存旧链接一律 410，
     仍授权的展签独立可下；
  7) 迟报旧版不覆盖新版授权（seq 守卫 + 版本单调守卫）；
  8) 平台进程重启后状态保持；
  9) 已下载包离线还原发布时证据；编辑端可查看但不视为仍公开。

用法: python3 demo.py [--dir /tmp/exhibition-demo]
"""
import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import time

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


def wait_health(base, name, timeout=20.0):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            st, _ = http_json("GET", base + "/health", timeout=2)
            if st == 200:
                return
        except Exception:
            time.sleep(0.2)
    raise RuntimeError(f"{name} 未就绪（见日志）")


def must(method, url, body=None, expect=(200, 201)):
    try:
        st, payload = http_json(method, url, body)
    except HttpError as e:
        raise AssertionError(f"{method} {url} 意外失败: HTTP {e.status} {e.message}")
    if st not in expect:
        raise AssertionError(f"{method} {url} 状态 {st}，预期 {expect}")
    return payload


def expect_status(want, method, url, body=None):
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
    ap.add_argument("--dir", default="/tmp/exhibition-demo", help="演示工作目录（每次重建）")
    args = ap.parse_args()
    workdir = os.path.abspath(args.dir)
    shutil.rmtree(workdir, ignore_errors=True)
    os.makedirs(workdir, exist_ok=True)

    # ---------- 启动 ----------
    step("启动三个独立档案源与联展平台")
    ports = {aid: free_port() for aid in ("a1", "a2", "a3")}
    plat_port = free_port()
    for aid, port in ports.items():
        start(aid, "archive_server.py",
              ["--id", aid, "--port", str(port),
               "--db", os.path.join(workdir, f"{aid}.sqlite")], workdir)
    plat_db = os.path.join(workdir, "platform.sqlite")
    plat_proc = start("platform", "platform_server.py",
                      ["--port", str(plat_port), "--db", plat_db] +
                      [f"--archive={aid}=http://127.0.0.1:{p}"
                       for aid, p in ports.items()], workdir)
    BASE = {aid: f"http://127.0.0.1:{p}" for aid, p in ports.items()}
    PLAT = f"http://127.0.0.1:{plat_port}"
    for aid, b in BASE.items():
        wait_health(b, aid)
    wait_health(PLAT, "platform")
    print("  ✓ 三个档案源与平台均已就绪（平台端口", plat_port, "）")

    # ---------- 底稿 v1 与公开决定 ----------
    step("各馆发布 v1 底稿与逐段公开决定，平台同步")
    INTRO = "春眠不觉晓，处处闻啼鸟。"   # a1: 12 字符
    NOTES = "甲库校记第一号。"
    P1T, P2T = "床前明月光，", "疑是地上霜。"
    COLOPHON = "乙库藏卷第七"
    NOTE = "临时借用展品说明"
    must("POST", BASE["a1"] + "/versions", {"version": 1, "segments": [
        {"segment_id": "intro", "text": INTRO},
        {"segment_id": "notes", "text": NOTES}]})
    must("POST", BASE["a2"] + "/versions", {"version": 1, "segments": [
        {"segment_id": "p1", "text": P1T},
        {"segment_id": "p2", "text": P2T}]})
    must("POST", BASE["a3"] + "/versions", {"version": 1, "segments": [
        {"segment_id": "colophon", "text": COLOPHON},
        {"segment_id": "note", "text": NOTE}]})
    for aid, segs in (("a1", ("intro", "notes")), ("a2", ("p1", "p2")),
                      ("a3", ("colophon", "note"))):
        for s in segs:
            must("POST", BASE[aid] + "/disclosures",
                 {"segment_id": s, "version": 1, "status": "public"})
    rep = must("POST", PLAT + "/admin/sync")
    check(all(rep["archives"][a]["latest_version"] == 1 for a in ("a1", "a2", "a3")),
          "平台已同步三馆 v1 与公开决定")

    # ---------- 组合引文 ----------
    step("作者创建展签：跨馆组合引文 + 署名核验切片（不展示）")
    i1 = INTRO.index("处处")
    L1 = must("POST", PLAT + "/labels", {"title": "联展·合璧", "paragraphs": [{"slices": [
        {"archive": "a1", "version": 1, "segment": "intro",
         "start": i1, "end": len(INTRO), "role": "display"},
        {"archive": "a2", "version": 1, "segment": "p1",
         "start": 0, "end": len(P1T), "role": "display"},
        {"archive": "a3", "version": 1, "segment": "colophon",
         "start": 0, "end": 4, "role": "attribution"},
    ]}]})["label_id"]
    L2 = must("POST", PLAT + "/labels", {"title": "春晓句", "paragraphs": [{"slices": [
        {"archive": "a1", "version": 1, "segment": "intro",
         "start": 0, "end": i1, "role": "display"}]}]})["label_id"]
    L3 = must("POST", PLAT + "/labels", {"title": "明月霜", "paragraphs": [{"slices": [
        {"archive": "a2", "version": 1, "segment": "p1",
         "start": 0, "end": len(P1T), "role": "display"},
        {"archive": "a2", "version": 1, "segment": "p2",
         "start": 0, "end": len(P2T), "role": "display"}]}]})["label_id"]
    L4 = must("POST", PLAT + "/labels", {"title": "借展说明", "paragraphs": [{"slices": [
        {"archive": "a3", "version": 1, "segment": "note",
         "start": 0, "end": len(NOTE), "role": "display"}]}]})["label_id"]
    check(True, f"已创建 4 条展签: {L1}, {L2}, {L3}, {L4}")
    det = must("GET", f"{PLAT}/public/labels/{L1}")
    check(det["paragraphs"][0]["display_text"] == "处处闻啼鸟。床前明月光，",
          "L1 展示文字由 a1、a2 两馆切片连成")
    check("乙库藏卷" not in json.dumps(det, ensure_ascii=False),
          "署名核验切片（a3 colophon）不在公开视图中展示")

    # ---------- 版本包 ----------
    step("生成版本包并离线校验")
    def make_package(lid):
        return must("POST", f"{PLAT}/labels/{lid}/packages")["package_id"]

    def download(pid, fname):
        pkg = must("GET", f"{PLAT}/packages/{pid}")
        path = os.path.join(workdir, fname)
        with open(path, "w", encoding="utf-8") as f:
            json.dump(pkg, f, ensure_ascii=False, indent=1)
        return pkg, path

    def verify(path, label):
        r = subprocess.run([sys.executable, os.path.join(HERE, "verify_package.py"),
                            path], capture_output=True, text=True)
        if r.returncode != 0:
            print(r.stdout)
            print(r.stderr, file=sys.stderr)
            raise AssertionError(f"{label} 离线校验失败")
        print(f"  ✓ {label} 离线校验通过")

    P1 = make_package(L1)
    P3 = make_package(L3)
    P4 = make_package(L4)
    pkg1, pkg1_path = download(P1, "pkg_L1_v1.json")
    _pkg3, pkg3_path = download(P3, "pkg_L3.json")
    _pkg4, pkg4_path = download(P4, "pkg_L4.json")
    m1 = pkg1["manifest"]
    check(m1["exact_versions"] == {"a1": [1], "a2": [1], "a3": [1]},
          f"P1 附引用的精确版次: {m1['exact_versions']}")
    check(len(m1["paragraphs"][0]["slices"]) == 3 and
          any(s["role"] == "attribution" for s in m1["paragraphs"][0]["slices"]),
          "P1 附段落明细（含署名核验切片）")
    verify(pkg1_path, "P1(L1@v1)")
    verify(pkg3_path, "P3(L3@v1)")
    verify(pkg4_path, "P4(L4@v1)")
    # 缓存旧链接（撤回前均可访问）
    cached = {
        "L4 详情": f"{PLAT}/public/labels/{L4}",
        "L4 包目录": f"{PLAT}/public/labels/{L4}/packages",
        "P4 包": f"{PLAT}/packages/{P4}",
        "P4 文件": f"{PLAT}/packages/{P4}/file",
    }
    for name, url in cached.items():
        must("GET", url)
    check(True, "撤回前的链接均已记录（稍后将作为缓存旧链接复访）")

    # ---------- 跨版本拆并 ----------
    step("a1 拆段（一变多）、a2 并段（多变一）：重新排版直接迁移")
    INTRO1, INTRO2 = INTRO[:i1], INTRO[i1:]
    must("POST", BASE["a1"] + "/versions", {"version": 2, "segments": [
        {"segment_id": "intro.1", "text": INTRO1},
        {"segment_id": "intro.2", "text": INTRO2},
        {"segment_id": "notes", "text": NOTES}]})
    must("POST", BASE["a1"] + "/corrections", {"from_version": 1, "to_version": 2,
         "entries": [{"old": {"segment": "intro", "start": 0, "end": len(INTRO)},
                      "new": [{"segment": "intro.1", "start": 0, "end": len(INTRO1)},
                              {"segment": "intro.2", "start": 0, "end": len(INTRO2)}]}]})
    for s in ("intro.1", "intro.2"):
        must("POST", BASE["a1"] + "/disclosures",
             {"segment_id": s, "version": 2, "status": "public"})
    P12 = P1T + P2T
    must("POST", BASE["a2"] + "/versions", {"version": 2, "segments": [
        {"segment_id": "p12", "text": P12}]})
    must("POST", BASE["a2"] + "/corrections", {"from_version": 1, "to_version": 2,
         "entries": [
             {"old": {"segment": "p1", "start": 0, "end": len(P1T)},
              "new": [{"segment": "p12", "start": 0, "end": len(P1T)}]},
             {"old": {"segment": "p2", "start": 0, "end": len(P2T)},
              "new": [{"segment": "p12", "start": len(P1T), "end": len(P12)}]}]})
    must("POST", BASE["a2"] + "/disclosures",
         {"segment_id": "p12", "version": 2, "status": "public"})
    rep = must("POST", PLAT + "/admin/sync")
    migrated = set(rep["migration"]["migrated"])
    check({L1, L2, L3} <= migrated and L4 not in migrated,
          f"L1/L2/L3 自动迁移，L4 不受影响: {sorted(migrated)}")
    det1 = must("GET", f"{PLAT}/public/labels/{L1}")
    check(det1["paragraphs"][0]["display_text"] == "处处闻啼鸟。床前明月光，",
          "L1 迁移后引文文字与顺序保持不变")
    check(det1["exact_versions"] == {"a1": [2], "a2": [2], "a3": [1]},
          f"L1 精确版次更新: {det1['exact_versions']}")
    refs3 = must("GET", f"{PLAT}/public/labels/{L3}")["paragraphs"][0]["references"]
    check(all(r["segment"] == "p12" and r["version"] == 2 for r in refs3),
          "L3 两切片沿并段对应迁入新段 p12@v2")
    P1b = make_package(L1)
    pkg1b, pkg1b_path = download(P1b, "pkg_L1_v2.json")
    check(pkg1b["manifest"]["exact_versions"] == {"a1": [2], "a2": [2], "a3": [1]},
          "新包 P1b 记录迁移后的精确版次")
    verify(pkg1b_path, "P1b(L1@迁移后)")

    # ---------- 正文改写与多义 → 编辑审定 ----------
    step("a1 正文改写、a3 多义对应：进入编辑审定")
    INTRO2_NEW = "处处闻啼鸟声。"
    must("POST", BASE["a1"] + "/versions", {"version": 3, "segments": [
        {"segment_id": "intro.1", "text": INTRO1},
        {"segment_id": "intro.2", "text": INTRO2_NEW},
        {"segment_id": "notes", "text": NOTES}]})
    must("POST", BASE["a1"] + "/corrections", {"from_version": 2, "to_version": 3,
         "entries": [{"old": {"segment": "intro.2", "start": 0, "end": len(INTRO2)},
                      "new": [{"segment": "intro.2", "start": 0,
                               "end": len(INTRO2_NEW)}]}]})
    must("POST", BASE["a3"] + "/versions", {"version": 2, "segments": [
        {"segment_id": "colophon", "text": COLOPHON},
        {"segment_id": "note.a", "text": NOTE[:4]},
        {"segment_id": "note.b", "text": NOTE[4:]},
        {"segment_id": "note.ab", "text": NOTE}]})
    must("POST", BASE["a3"] + "/corrections", {"from_version": 1, "to_version": 2,
         "entries": [{"old": {"segment": "note", "start": 0, "end": len(NOTE)},
                      "alternatives": [
                          [{"segment": "note.a", "start": 0, "end": 4},
                           {"segment": "note.b", "start": 0, "end": 4}],
                          [{"segment": "note.ab", "start": 0, "end": len(NOTE)}]]}]})
    for s in ("note.a", "note.b", "note.ab"):
        must("POST", BASE["a3"] + "/disclosures",
             {"segment_id": s, "version": 2, "status": "public"})
    rep = must("POST", PLAT + "/admin/sync")
    check(L2 in rep["migration"]["migrated"],
          "L2 未触及改写，沿恒等对应直接迁至 a1 v3")
    review = {r["label_id"]: r for r in rep["migration"]["review"]}
    check(L1 in review and "正文改写" in review[L1]["reason"],
          f"L1 遇正文改写 → 编辑审定: {review[L1]['reason']}")
    check(L4 in review and "多义" in review[L4]["reason"],
          f"L4 遇多义对应 → 编辑审定: {review[L4]['reason']}")
    det1 = must("GET", f"{PLAT}/public/labels/{L1}")
    check(det1["exact_versions"] == {"a1": [2], "a2": [2], "a3": [1]},
          "审定期内 L1 保持旧版引用，仍可公开服务")
    open_items = must("GET", PLAT + "/admin/review")["open"]
    rid_l1 = [r for r in open_items if r["label_id"] == L1][0]["review_id"]
    rid_l4 = [r for r in open_items if r["label_id"] == L4][0]["review_id"]
    must("POST", f"{PLAT}/admin/review/{rid_l1}/resolve", {"action": "accept_new"})
    det1 = must("GET", f"{PLAT}/public/labels/{L1}")
    check(det1["paragraphs"][0]["display_text"] == "处处闻啼鸟声。床前明月光，",
          "编辑接受改写后，L1 迁至 a1 v3 新文字")
    P1c = make_package(L1)
    pkg1c, pkg1c_path = download(P1c, "pkg_L1_v3.json")
    check(pkg1c["manifest"]["exact_versions"] == {"a1": [3], "a2": [2], "a3": [2]},
          f"P1c 精确版次: {pkg1c['manifest']['exact_versions']}")
    verify(pkg1c_path, "P1c(L1@编辑审定后)")
    must("POST", f"{PLAT}/admin/review/{rid_l4}/resolve", {"action": "stay"})
    check(True, "L4 多义项经编辑审定：维持旧版引用")

    # ---------- 撤回授权 ----------
    step("a3 撤回 note 授权：受影响展签立即停止服务，缓存旧链接失效")
    must("POST", BASE["a3"] + "/disclosures",
         {"segment_id": "note", "version": 1, "status": "withdrawn"})
    # 不做显式同步：公共端点会在服务前先应用当前已获撤回依据
    idx = must("GET", PLAT + "/public/labels")["labels"]
    check(L4 not in [x["label_id"] for x in idx] and
          {L1, L2, L3} <= {x["label_id"] for x in idx},
          "公开索引立即移除 L4，其余展签仍在")
    for name, url in cached.items():
        expect_status(410, "GET", url)
    check(True, "缓存旧链接（详情/包目录/包/文件端点）一律 410，不再服务被撤部分")
    must("GET", f"{PLAT}/packages/{P1c}")
    must("GET", f"{PLAT}/packages/{P3}")
    must("GET", f"{PLAT}/packages/{P1}")
    check(True, "仍授权的展签（含其历史版本包）独立可下")
    r = expect_status(409, "POST", PLAT + "/labels", {"title": "x", "paragraphs": [
        {"slices": [{"archive": "a3", "version": 1, "segment": "note",
                     "start": 0, "end": 2}]}]})
    check("授权" in r["error"], "新展签引用被撤段落被拒绝")

    # ---------- 迟报旧版不得覆盖新版授权 ----------
    step("迟报旧版不覆盖新版授权")
    expect_status(409, "POST", BASE["a1"] + "/versions",
                  {"version": 1, "segments": [{"segment_id": "x", "text": "y"}]})
    check(True, "档案馆拒绝单调递增之外的旧版本号（409）")
    rep = must("POST", PLAT + "/admin/sync?full=1")   # 全量重放公开决定流（模拟迟报）
    skipped = sum(rep["archives"][a].get("skipped_stale", 0) for a in rep["archives"])
    check(skipped > 0, f"平台跳过迟报的旧决定 {skipped} 条（seq 守卫）")
    auth = {(a["archive_id"], a["segment_id"]): a["status"]
            for a in must("GET", PLAT + "/admin/auth")["auth"]}
    check(auth[("a3", "note")] == "withdrawn" and
          auth[("a1", "intro.2")] == "public",
          "授权状态未被旧决定回滚：note 仍撤回、intro.2 仍公开")
    expect_status(410, "GET", cached["P4 包"])

    # ---------- 进程重启 ----------
    step("平台进程重启：状态保持，旧链接仍失效")
    plat_proc.terminate()
    plat_proc.wait(timeout=10)
    plat_proc = start("platform", "platform_server.py",
                      ["--port", str(plat_port), "--db", plat_db], workdir)  # 同一 SQLite，无需重传档案源
    wait_health(PLAT, "platform(重启)")
    expect_status(410, "GET", cached["P4 包"])
    expect_status(410, "GET", cached["L4 详情"])
    must("GET", f"{PLAT}/packages/{P1c}")
    idx = must("GET", PLAT + "/public/labels")["labels"]
    check(L4 not in [x["label_id"] for x in idx],
          "重启后撤回状态保持：L4 仍不可见，P1c 仍可下载")

    # ---------- 证据与编辑端 ----------
    step("已下载包离线还原发布时证据；编辑端可查看但不视为仍公开")
    adm = must("GET", f"{PLAT}/admin/packages/{P4}")
    check(adm["public"] is False and adm["manifest"]["label_id"] == L4,
          "编辑端可查看 P4 证据，public=false 标明不视为仍公开")
    print("  —— 对已下载的 P4 离线校验（撤回后证据仍可还原）——")
    verify(pkg4_path, "P4(已撤回展签的历史包)")
    labels = must("GET", PLAT + "/admin/labels")["labels"]
    for l in labels:
        print(f"  · {l['label_id']} 《{l['title']}》 servable={l['servable']} "
              f"refs={l['references']} {l['reason']}")
    check(all(l["servable"] for l in labels if l["label_id"] != L4),
          "其余展签均可服务")

    print("\n全部检查通过：DEMO PASS")
    print(f"演示产物与日志目录: {workdir}")


if __name__ == "__main__":
    rc = 0
    try:
        main()
    except Exception as e:  # noqa: BLE001
        rc = 1
        print(f"\nDEMO FAIL: {type(e).__name__}: {e}", file=sys.stderr)
    finally:
        shutdown()
    sys.exit(rc)
