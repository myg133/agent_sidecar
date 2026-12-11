#!/usr/bin/env python3
"""L1 契约校验：解析、元校验、$ref 解析、一致性检查。

用法：
    python contracts/tools/validate.py

退出码 0 = 全部通过；1 = 有失败项。
依赖：PyYAML、jsonschema
"""
import glob
import json
import os
import sys

import yaml
from jsonschema import Draft202012Validator

HERE = os.path.dirname(os.path.abspath(__file__))
CONTRACTS = os.path.dirname(HERE)
SPEC = os.path.join(CONTRACTS, "spec")

errs = []


def E(msg):
    errs.append(msg)
    print("  ✗ " + msg)


def load():
    docs = {}
    for path in sorted(glob.glob(os.path.join(SPEC, "*.json"))):
        name = os.path.basename(path)
        try:
            docs[name] = json.load(open(path, encoding="utf-8"))
            print(f"  ✓ JSON 解析 {name}")
        except Exception as exc:
            E(f"JSON 解析失败 {name}: {exc}")
    openapi = None
    try:
        openapi = yaml.safe_load(open(os.path.join(SPEC, "openapi.yaml"), encoding="utf-8"))
        print("  ✓ YAML 解析 openapi.yaml")
    except Exception as exc:
        E(f"YAML 解析失败 openapi.yaml: {exc}")
    return docs, openapi


def make_resolver(docs):
    def resolve(ref, base):
        if ref.startswith("#/"):
            cur = base
            for part in ref[2:].split("/"):
                part = part.replace("~1", "/").replace("~0", "~")
                if not isinstance(cur, dict) or part not in cur:
                    return None
                cur = cur[part]
            return cur
        if "#" in ref:
            fpath, frag = ref.split("#", 1)
            target = os.path.basename(fpath)
            if target not in docs:
                return None
            if not frag.startswith("/"):
                return docs[target]
            cur = docs[target]
            for part in frag[1:].split("/"):
                if not isinstance(cur, dict) or part not in cur:
                    return None
                cur = cur[part]
            return cur
        target = os.path.basename(ref)
        return docs.get(target)

    return resolve


def walk(node, base, path, out):
    if isinstance(node, dict):
        for k, v in node.items():
            if k == "$ref" and isinstance(v, str):
                out.append((v, base, path))
            else:
                walk(v, base, path + "/" + str(k), out)
    elif isinstance(node, list):
        for i, v in enumerate(node):
            walk(v, base, path + "/" + str(i), out)


def main():
    print("── 解析 ──")
    docs, openapi = load()
    if not docs:
        E("没有可校验的 schema")
        return 1

    print("── 元校验（JSON Schema draft 2020-12）──")
    for name, d in docs.items():
        try:
            Draft202012Validator.check_schema(d)
            print(f"  ✓ 元校验 {name}")
        except Exception as exc:
            E(f"元校验失败 {name}: {str(exc)[:200]}")

    resolve = make_resolver(docs)

    print("── $ref 解析 ──")
    for name, d in docs.items():
        refs = []
        walk(d, d, "", refs)
        for ref, base, path in refs:
            if resolve(ref, base) is None:
                E(f"悬空 $ref @ {name}{path} -> {ref}")
        print(f"  ✓ 引用检查 {name}: {len(refs)} 个 $ref")
    if openapi:
        refs = []
        walk(openapi, openapi, "", refs)
        for ref, base, path in refs:
            if resolve(ref, base) is None:
                E(f"悬空 $ref @ openapi.yaml{path} -> {ref}")
        print(f"  ✓ 引用检查 openapi.yaml: {len(refs)} 个 $ref")

    print("── OpenAPI 结构 ──")
    if openapi:
        if openapi.get("openapi") != "3.1.0":
            E(f"openapi 版本应为 3.1.0，实际 {openapi.get('openapi')}")
        else:
            print("  ✓ openapi 3.1.0")
        if not openapi.get("paths"):
            E("openapi 缺少 paths")
        for p, item in (openapi.get("paths") or {}).items():
            for m, op in item.items():
                if m in ("get", "post", "put", "delete", "patch"):
                    if "responses" not in op:
                        E(f"缺少 responses: {m.upper()} {p}")
        print("  ✓ 每个 operation 都有 responses")

    print("── 一致性 ──")
    env = docs.get("envelope.schema.json")
    ev = docs.get("events.schema.json")
    if env and ev:
        kinds = set(ev["properties"]["kind"]["enum"])
        branches = set()
        for br in ev.get("oneOf", []):
            node = resolve(br.get("$ref", ""), ev)
            if node and "properties" in node and "kind" in node["properties"]:
                branches.add(node["properties"]["kind"].get("const"))
        missing = kinds - branches
        if missing:
            E(f"events.kind 有分支未覆盖: {missing}")
        else:
            print(f"  ✓ events oneOf 覆盖全部 kind: {sorted(kinds)}")
        env_kinds = set(env["$defs"]["Kind"]["enum"])
        extra = env_kinds - kinds - {"run", "audit"}
        if extra:
            E(f"envelope.Kind 有事件未覆盖: {extra}")
        else:
            print("  ✓ envelope.Kind 与 events 一致（run/audit 为非流式）")
    tool = docs.get("tool.schema.json")
    if tool:
        need = {"name", "description", "scope", "inputSchema", "minTrust"}
        got = set(tool["$defs"]["ToolSpec"]["required"])
        if not need <= got:
            E(f"ToolSpec 必填缺失: {need - got}")
        else:
            print(f"  ✓ ToolSpec 必填齐全: {sorted(need)}")
    step = docs.get("step.schema.json")
    if step:
        for name in ("StepSpec", "StepOutcome", "StepAction"):
            if name not in step["$defs"]:
                E(f"step.schema.json 缺少 $defs/{name}")
        print("  ✓ step 定义齐全")

    print()
    print("=" * 52)
    print("校验结果：" + ("全部通过 ✅" if not errs else f"失败 {len(errs)} 项 ❌"))
    for e in errs:
        print(" - " + e)
    return 1 if errs else 0


if __name__ == "__main__":
    sys.exit(main())
