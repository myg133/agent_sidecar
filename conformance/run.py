#!/usr/bin/env python3
"""一致性套件入口。

    python conformance/run.py            # 跑全部用例
    python conformance/run.py -k lifecycle   # 只跑匹配用例

**它对被测 sidecar 的要求只有一条**：实现 L1 契约的控制面 HTTP 端点，并能拉起外部
agent 进程（引擎）。套件不关心被测实现用什么语言、用什么内部结构。
"""

from __future__ import annotations

import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))


def main(argv: list[str]) -> int:
    import os

    import pytest

    # 只有「真实存在的路径」才当收集目标；其余（-k/-m/--tb=… 等）原样透传给 pytest
    targets = [a for a in argv if os.path.exists(a)]
    opts = [a for a in argv if not os.path.exists(a)]
    # rootdir 锁在本目录，避免 pytest 向上扫到仓库根把别的项目的用例也收进来
    args = [
        "-q",
        "--tb=short",
        "-p", "no:cacheprovider",
        f"--rootdir={HERE}",
        *opts,
        *(targets or [HERE]),
    ]
    print(f"[conformance] pytest {' '.join(args)}", flush=True)
    code = pytest.main(args)
    print(f"\n[conformance] pytest exit={code}", flush=True)
    return int(code)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
