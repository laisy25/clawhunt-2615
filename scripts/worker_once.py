"""单轮消费：适合 cron/K8s 定时任务或排障。

    python scripts/worker_once.py            # 处理当前积压后退出
    python scripts/worker_once.py --count 50 # 每轮最多 50 条
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.config import Settings  # noqa: E402
from app.db import make_engine  # noqa: E402
from app.queue import get_queue  # noqa: E402
from app.worker import Worker, log_alert, make_webhook_alert  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=20)
    parser.add_argument("--consumer", default="worker-once")
    parser.add_argument("--reclaim-idle-ms", type=int, default=60_000)
    args = parser.parse_args()

    settings = Settings.from_env()
    engine = make_engine(settings.database_url)
    queue = get_queue(settings)
    alert = make_webhook_alert(settings.alert_webhook) if settings.alert_webhook else log_alert
    worker = Worker(
        engine,
        queue,
        max_attempts=settings.worker_max_attempts,
        backoff_seconds=settings.worker_retry_backoff_seconds,
        batch_size=args.count,
        consumer=args.consumer,
        alert_sink=alert,
    )
    stats = worker.process_once(count=args.count, reclaim_idle_ms=args.reclaim_idle_ms)
    print(
        f"messages={stats.messages} written={stats.written} "
        f"failed_attempts={stats.failed_attempts} dead={stats.dead_lettered} "
        f"pending={queue.pending_count()}"
    )
    queue.close()
    engine.dispose()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
