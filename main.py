#!/usr/bin/env python3
"""仓库根入口：默认运行完整剧本（等价于 ``python -m delivery demo``）。

也可透传子命令，例如 ``python3 main.py compare --json report.json``。
"""

import sys

from delivery.cli import main

if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
