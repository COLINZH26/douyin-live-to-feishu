#!/usr/bin/env python3
"""
CDP 采集测试脚本（不写飞书，仅控制台输出）

用法：
    python scripts/test_cdp.py --room-id <房间号> [--duration 60]
"""
from __future__ import annotations

import argparse
import logging
import os
import signal
import sys
import threading
import time

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
if SCRIPT_DIR not in sys.path:
    sys.path.insert(0, SCRIPT_DIR)

from cdp_collector import CdpDanmakuCollector  # noqa: E402

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("test")


def main() -> None:
    parser = argparse.ArgumentParser(description="CDP 弹幕采集测试")
    parser.add_argument("--room-id", required=True, help="抖音直播间房间号")
    parser.add_argument("--duration", type=int, default=60, help="采集时长(秒)，默认60")
    args = parser.parse_args()

    counters = {"total": 0}

    def on_message(msg: dict) -> None:
        counters["total"] += 1
        nickname = msg.get("nickname", "")
        content = msg.get("content", "")
        print(f"#{counters['total']:>4} 💬 {nickname}: {content}")

    collector = CdpDanmakuCollector(
        room_num=str(args.room_id),
        on_message=on_message,
    )

    stopping = False

    def graceful_stop(signum=None, frame=None):
        nonlocal stopping
        if stopping:
            return
        stopping = True
        logger.info("正在停止采集 ...")
        collector.stop()

    signal.signal(signal.SIGINT, graceful_stop)
    signal.signal(signal.SIGTERM, graceful_stop)

    logger.info("=" * 56)
    logger.info("CDP 弹幕采集测试（仅控制台输出）")
    logger.info("  房间号: %s", args.room_id)
    logger.info("  时长: %d 秒", args.duration)
    logger.info("=" * 56)

    thread = threading.Thread(target=collector.start, daemon=True)
    thread.start()
    start = time.time()
    try:
        while thread.is_alive() and not stopping:
            if time.time() - start >= args.duration:
                logger.info("达到测试时长 %d 秒，停止", args.duration)
                collector.stop()
                break
            time.sleep(1)
    finally:
        graceful_stop()
        thread.join(timeout=5)

    elapsed = time.time() - start
    logger.info("=" * 56)
    logger.info("测试结束：耗时 %.0f 秒，共收到 %d 条弹幕", elapsed, counters["total"])
    logger.info("=" * 56)


if __name__ == "__main__":
    main()
