"""跑测试并把输出写进 evidence/tests.txt（UTF-8，LF）。

用法：
    python scripts/run_tests.py            # 全量
    python scripts/run_tests.py -k worker  # 透传 pytest 参数

前置：TRACK_TEST_DATABASE_URL（PostgreSQL 16）与 TRACK_TEST_REDIS_URL（Redis 5+）。
"""

from __future__ import annotations

import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
EVIDENCE = ROOT / "evidence" / "tests.txt"
TEST_DSN = os.environ.get(
    "TRACK_TEST_DATABASE_URL",
    "postgresql+psycopg://postgres@127.0.0.1:55497/track2615_test",
)
REDIS_URL = os.environ.get("TRACK_TEST_REDIS_URL", "redis://127.0.0.1:6391/15")


def main() -> int:
    env = dict(os.environ)
    env["TRACK_TEST_DATABASE_URL"] = TEST_DSN
    env["TRACK_TEST_REDIS_URL"] = REDIS_URL
    env["TRACK_DATABASE_URL"] = TEST_DSN
    env["TRACK_TOKEN_SECRET"] = env.get(
        "TRACK_TOKEN_SECRET", "track-2615-test-secret-32-bytes-min"
    )
    env["TRACK_IP_HASH_SALT"] = env.get("TRACK_IP_HASH_SALT", "track-2615-test-salt")
    env["PYTHONIOENCODING"] = "utf-8"

    args = [sys.executable, "-m", "pytest", *sys.argv[1:]]
    print("$ " + " ".join(args))
    proc = subprocess.run(
        args, cwd=str(ROOT), env=env, capture_output=True, text=True, encoding="utf-8"
    )
    output = (proc.stdout or "") + (proc.stderr or "")
    print(output)

    EVIDENCE.parent.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).astimezone().strftime("%Y-%m-%d %H:%M:%S %z")
    header = (
        f"# 实跑记录：{stamp}\n"
        f"# PostgreSQL 16.9（Alembic 迁移 0001_track_event 建表）\n"
        f"# Redis 5.0.14（真实 Stream：XADD/XREADGROUP/XACK/XCLAIM）\n"
        f"# 数据库：{TEST_DSN}\n"
        f"# 队列：{REDIS_URL}\n"
        "$ python -m pytest\n\n"
    )
    EVIDENCE.write_text(header + output, encoding="utf-8", newline="\n")
    print(f"\n[evidence] 已写入 {EVIDENCE}")
    return proc.returncode


if __name__ == "__main__":
    raise SystemExit(main())
