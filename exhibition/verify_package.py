#!/usr/bin/env python3
"""离线校验版本包并还原发布时证据（不访问任何服务器）。

用法: python3 verify_package.py <package.json>
包文件即平台 /packages/<id> 的响应: {"manifest": ..., "manifest_hash": ...}。
"""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import hash_obj, hash_text  # noqa: E402

DECISION_FIELDS = ("archive", "seq", "segment", "version", "status", "decided_at")


def main() -> int:
    if len(sys.argv) != 2:
        print("用法: verify_package.py <package.json>", file=sys.stderr)
        return 2
    with open(sys.argv[1], encoding="utf-8") as f:
        pkg = json.load(f)
    m = pkg.get("manifest") or {}
    checks = []

    def ck(name, ok):
        checks.append((name, bool(ok)))

    ck("清单哈希 manifest_hash", hash_obj(m) == pkg.get("manifest_hash"))

    src_ok = True
    for _aid, vers in (m.get("sources") or {}).items():
        for _v, segs in vers.items():
            for _sid, s in segs.items():
                if hash_text(s["text"]) != s["sha256"]:
                    src_ok = False
    ck("来源段文字哈希", src_ok)

    sl_ok = True
    for p in m.get("paragraphs", []):
        for s in p["slices"]:
            try:
                src = m["sources"][s["archive"]][str(s["version"])][s["segment"]]["text"]
            except KeyError:
                sl_ok = False
                continue
            if src[s["start"]:s["end"]] != s["text"] or \
                    hash_text(s["text"]) != s["text_hash"]:
                sl_ok = False
    ck("切片文字与来源区间一致", sl_ok)

    dp_ok = True
    for p in m.get("paragraphs", []):
        ss = sorted(p["slices"], key=lambda x: x["ord"])
        disp = "".join(s["text"] for s in ss if s["role"] == "display")
        attr = "".join(s["text"] for s in ss if s["role"] == "attribution")
        if disp != p["display_text"] or hash_text(disp) != p["display_hash"]:
            dp_ok = False
        if hash_text(attr) != p["attribution_hash"]:
            dp_ok = False
    ck("段落展示文字与署名核验哈希", dp_ok)

    basis = {(b["archive"], b["segment"]): b
             for b in m.get("authorization_basis", [])}
    auth_ok = True
    for p in m.get("paragraphs", []):
        for s in p["slices"]:
            b = basis.get((s["archive"], s["segment"]))
            if not b or b["status"] != "public":
                auth_ok = False
    ck("发布时授权依据覆盖全部引用", auth_ok)

    dh_ok = all(
        b.get("decision_hash") == hash_obj({k: b[k] for k in DECISION_FIELDS})
        for b in m.get("authorization_basis", []))
    ck("授权决定哈希", dh_ok)

    ev = {}
    for p in m.get("paragraphs", []):
        for s in p["slices"]:
            ev.setdefault(s["archive"], set()).add(s["version"])
    ck("引用的精确版次",
       {a: sorted(v) for a, v in ev.items()} == m.get("exact_versions"))

    print("== 发布时证据还原 ==")
    print(f"  版本包: {m.get('package_id')}  展签: {m.get('label_id')}  "
          f"标题: {m.get('title')}")
    print(f"  生成时间: {m.get('created_at')}  精确版次: {m.get('exact_versions')}")
    for b in m.get("authorization_basis", []):
        print(f"  授权依据: {b['archive']}/{b['segment']} seq={b['seq']} "
              f"{b['status']} @ {b['decided_at']}")
    for p in m.get("paragraphs", []):
        print(f"  段落{p['ord']} 展示文字: {p['display_text']}")
    print("== 校验结果 ==")
    for name, ok in checks:
        print(f"  {'PASS' if ok else 'FAIL'}  {name}")
    ok_all = all(ok for _, ok in checks)
    print("总体:", "PASS" if ok_all else "FAIL")
    return 0 if ok_all else 1


if __name__ == "__main__":
    sys.exit(main())
