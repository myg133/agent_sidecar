#!/usr/bin/env python3
"""生成 / 校验 contracts/manifest.json。

manifest 是下游（其他项目）pin 本契约的凭据：逐文件 sha256 + 版本。
下游只需把 manifest.json 存进自己的 `contracts.lock` 并在 CI 里比对，
即可发现「契约变了但没同步」——这就是 §3.18 的「校验生成物不漂移」在分发侧的样子。

用法：
    python tools/gen-manifest.py            # 生成/更新 manifest.json
    python tools/gen-manifest.py --check    # 只校验，不写盘；不一致则退出码 1
"""
import hashlib
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
CONTRACTS = os.path.dirname(HERE)
SPEC = os.path.join(CONTRACTS, "spec")
MANIFEST = os.path.join(CONTRACTS, "manifest.json")

# 契约正文：这些文件构成 L1 协议
TRACKED = [
    "spec/envelope.schema.json",
    "spec/events.schema.json",
    "spec/tool.schema.json",
    "spec/step.schema.json",
    "spec/audit.schema.json",
    "spec/openapi.yaml",
]


def sha256(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def build() -> dict:
    files = {}
    for rel in TRACKED:
        p = os.path.join(CONTRACTS, rel)
        if not os.path.isfile(p):
            print(f"missing tracked file: {rel}", file=sys.stderr)
            sys.exit(2)
        files[rel] = sha256(p)
    return {
        "contract": "agent-sidecar-l1",
        "version": "v1",
        "protocolVersion": 1,
        "note": [
            "下游项目 pin 本契约时存本文件到自己的 contracts.lock，并比对 sha256。",
            "本文件只记录元数据与哈希，不含契约正文（正文随版本演进，避免本地副本过期误导）。",
            "契约正文真值在 spec/ 下；改动正文必须 bump version 并写 CHANGELOG.md。",
        ],
        "files": files,
    }


def main() -> int:
    check = "--check" in sys.argv
    want = build()
    if check:
        if not os.path.isfile(MANIFEST):
            print("manifest.json 不存在", file=sys.stderr)
            return 1
        have = json.load(open(MANIFEST, encoding="utf-8"))
        if have.get("files") != want["files"]:
            print("契约已变更但 manifest.json 未重新生成 —— 契约漂移！", file=sys.stderr)
            for k in sorted(set(want["files"]) | set(have.get("files", {}))):
                a, b = have.get("files", {}).get(k), want["files"].get(k)
                if a != b:
                    print(f"  {k}: {a} -> {b}", file=sys.stderr)
            return 1
        print("manifest 一致 ✓")
        return 0
    with open(MANIFEST, "w", encoding="utf-8") as fh:
        json.dump(want, fh, ensure_ascii=False, indent=2)
        fh.write("\n")
    print(f"manifest 已生成：{MANIFEST}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
