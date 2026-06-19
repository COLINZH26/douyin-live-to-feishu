#!/usr/bin/env python3
"""
抖音弹幕采集测试脚本 (test_collect.py)

用途：只测试抖音弹幕采集链路，不写入飞书。
     弹幕实时打印到控制台，方便验证 WebSocket 连接、protobuf 解析是否正常。

用法：
    python scripts/test_collect.py --room-id <房间号> [--duration 60] [--msg-types chat,gift]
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

from douyin_fetcher import DouyinLiveFetcher  # noqa: E402

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("test")

# 类型统计
TYPE_CN = {
    "WebcastChatMessage": "💬聊天",
    "WebcastGiftMessage": "🎁礼物",
    "WebcastLikeMessage": "👍点赞",
    "WebcastMemberMessage": "🚪进入",
    "WebcastSocialMessage": "❤️关注",
    "WebcastRoomUserSeqMessage": "📊观众统计",
    "WebcastRoomStatsMessage": "📈房间统计",
    "WebcastControlMessage": "⚙️控制",
    "WebcastEmojiChatMessage": "😀表情",
}


def main() -> None:
    parser = argparse.ArgumentParser(description="抖音弹幕采集测试（不写飞书）")
    parser.add_argument("--room-id", required=True, help="抖音直播间房间号")
    parser.add_argument("--duration", type=int, default=60, help="采集时长(秒)，默认60")
    parser.add_argument(
        "--msg-types",
        default="",
        help="弹幕类型过滤(逗号分隔): chat,gift,like,member,social,room_user_seq,room_stats,control,emoji_chat",
    )
    args = parser.parse_args()

    type_to_method = {
        "chat": "WebcastChatMessage",
        "gift": "WebcastGiftMessage",
        "like": "WebcastLikeMessage",
        "member": "WebcastMemberMessage",
        "social": "WebcastSocialMessage",
        "room_user_seq": "WebcastRoomUserSeqMessage",
        "room_stats": "WebcastRoomStatsMessage",
        "control": "WebcastControlMessage",
        "emoji_chat": "WebcastEmojiChatMessage",
    }
    msg_types = []
    if args.msg_types:
        msg_types = [type_to_method[t] for t in args.msg_types.split(",") if t in type_to_method]

    counters: dict[str, int] = {"total": 0}

    def on_message(msg: dict) -> None:
        counters["total"] += 1
        method = msg.get("type", "")
        cn = TYPE_CN.get(method, method)
        nickname = msg.get("nickname", "")
        content = msg.get("content", "")
        gift = msg.get("gift")
        extra = ""
        if gift:
            extra = f" [{gift.get('name')} x{gift.get('count')} 💎{gift.get('price')}]"
        print(f"#{counters['total']:>4} {cn} {nickname}: {content}{extra}")
        counters[method] = counters.get(method, 0) + 1

    fetcher = DouyinLiveFetcher(
        room_num=str(args.room_id),
        on_message=on_message,
        msg_types=msg_types if msg_types else None,
    )

    stopping = False

    def graceful_stop(signum=None, frame=None):
        nonlocal stopping
        if stopping:
            return
        stopping = True
        logger.info("正在停止采集 ...")
        fetcher.stop()

    signal.signal(signal.SIGINT, graceful_stop)
    signal.signal(signal.SIGTERM, graceful_stop)

    logger.info("=" * 56)
    logger.info("抖音弹幕采集测试（仅控制台输出，不写飞书）")
    logger.info("  房间号: %s", args.room_id)
    logger.info("  时长: %d 秒", args.duration)
    logger.info("  类型过滤: %s", msg_types if msg_types else "全部")
    logger.info("=" * 56)

    thread = threading.Thread(target=fetcher.start, daemon=True)
    thread.start()
    start = time.time()
    try:
        while thread.is_alive() and not stopping:
            if time.time() - start >= args.duration:
                logger.info("达到测试时长 %d 秒，停止", args.duration)
                fetcher.stop()
                break
            time.sleep(1)
    finally:
        graceful_stop()
        thread.join(timeout=5)

    elapsed = time.time() - start
    logger.info("=" * 56)
    logger.info("测试结束：耗时 %.0f 秒，共收到 %d 条弹幕", elapsed, counters["total"])
    if counters["total"] > 0:
        logger.info("类型分布：")
        for method, cnt in sorted(counters.items()):
            if method == "total":
                continue
            cn = TYPE_CN.get(method, method)
            logger.info("  %s: %d 条", cn, cnt)
    logger.info("=" * 56)


if __name__ == "__main__":
    main()
