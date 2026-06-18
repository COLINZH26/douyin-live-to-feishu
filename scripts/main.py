#!/usr/bin/env python3
"""
抖音直播间弹幕采集 → 飞书多维表格 (main.py)

用法：
    # 方式一：命令行参数
    python main.py \
        --room-id 123456789 \
        --feishu-app-id cli_xxx \
        --feishu-app-secret xxx \
        --feishu-app-token BASExxx \
        --feishu-table-id tblxxx

    # 方式二：配置文件（复制 config.example.yaml 为 config.yaml 后修改）
    python main.py --config config.yaml

    # 可选参数
    --duration 300        # 采集 300 秒后自动停止（0 = 持续到直播结束）
    --msg-types chat,gift # 只采集聊天和礼物弹幕
    --batch-size 100      # 飞书每批写入条数
    --batch-interval 5    # 飞书写入间隔（秒）
"""

from __future__ import annotations

import argparse
import logging
import os
import signal
import sys
import time

# 确保能导入同目录下的模块
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
if SCRIPT_DIR not in sys.path:
    sys.path.insert(0, SCRIPT_DIR)

from douyin_fetcher import DouyinLiveFetcher  # noqa: E402
from feishu_bitable import AsyncBatchWriter, FeishuBitable  # noqa: E402

# ---------- 日志配置 ----------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("main")


def load_config(config_path: str) -> dict:
    """从 YAML 文件加载配置"""
    import yaml  # type: ignore

    with open(config_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="抖音直播间弹幕采集并保存到飞书多维表格"
    )
    parser.add_argument("--config", help="YAML 配置文件路径")
    parser.add_argument("--room-id", help="抖音直播间房间号")
    parser.add_argument("--duration", type=int, default=0, help="采集时长(秒)，0=持续")
    parser.add_argument("--msg-types", help="弹幕类型，逗号分隔")
    # 飞书配置
    parser.add_argument("--feishu-app-id", help="飞书应用 App ID")
    parser.add_argument("--feishu-app-secret", help="飞书应用 App Secret")
    parser.add_argument("--feishu-app-token", help="飞书多维表格 App Token")
    parser.add_argument("--feishu-table-id", default="", help="飞书数据表 ID")
    parser.add_argument("--feishu-table-name", default="抖音弹幕记录", help="数据表名称")
    parser.add_argument("--batch-size", type=int, default=100, help="每批写入条数")
    parser.add_argument("--batch-interval", type=float, default=5, help="写入间隔(秒)")
    return parser.parse_args()


def build_config(args: argparse.Namespace) -> dict:
    """合并配置文件和命令行参数（命令行优先）"""
    cfg: dict = {}
    if args.config and os.path.exists(args.config):
        cfg = load_config(args.config)

    # 命令行参数覆盖
    for key, val in {
        "room_id": args.room_id,
        "duration": args.duration,
        "msg_types": args.msg_types,
        "feishu_app_id": args.feishu_app_id,
        "feishu_app_secret": args.feishu_app_secret,
        "feishu_app_token": args.feishu_app_token,
        "feishu_table_id": args.feishu_table_id,
        "feishu_table_name": args.feishu_table_name,
        "batch_size": args.batch_size,
        "batch_interval": args.batch_interval,
    }.items():
        if val is not None:
            cfg[key] = val

    # msg_types 字符串转列表
    if isinstance(cfg.get("msg_types"), str):
        cfg["msg_types"] = [t.strip() for t in cfg["msg_types"].split(",") if t.strip()]

    # 校验必填项
    required = ["room_id", "feishu_app_id", "feishu_app_secret", "feishu_app_token"]
    missing = [k for k in required if not cfg.get(k)]
    if missing:
        raise SystemExit(f"❌ 缺少必填配置: {', '.join(missing)}。请通过命令行参数或配置文件提供。")

    return cfg


def main() -> None:
    args = parse_args()
    cfg = build_config(args)

    room_id = str(cfg["room_id"])
    duration = int(cfg.get("duration", 0))
    msg_types_raw = cfg.get("msg_types") or []
    # 将中文类型名转为 method 名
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
    msg_types = [type_to_method[t] for t in msg_types_raw if t in type_to_method]

    logger.info("=" * 60)
    logger.info("抖音弹幕采集 → 飞书多维表格")
    logger.info("  房间号: %s", room_id)
    logger.info("  采集时长: %s 秒 (%s)", duration, "持续" if duration == 0 else "限时")
    logger.info("  弹幕类型: %s", msg_types if msg_types else "全部")
    logger.info("  飞书表: %s / %s", cfg["feishu_app_token"], cfg.get("feishu_table_id") or "(自动创建)")
    logger.info("=" * 60)

    # 初始化飞书写入器
    bitable = FeishuBitable(
        app_id=cfg["feishu_app_id"],
        app_secret=cfg["feishu_app_secret"],
        app_token=cfg["feishu_app_token"],
        table_id=cfg.get("feishu_table_id", ""),
        table_name=cfg.get("feishu_table_name", "抖音弹幕记录"),
        auto_create=True,
    )
    writer = AsyncBatchWriter(
        bitable=bitable,
        batch_size=int(cfg.get("batch_size", 100)),
        batch_interval=float(cfg.get("batch_interval", 5)),
    )
    writer.start()
    logger.info("飞书批量写入器已启动")

    # 弹幕计数
    counters = {"total": 0}

    def on_message(msg: dict) -> None:
        counters["total"] += 1
        # 控制台预览
        nickname = msg.get("nickname", "")
        content = msg.get("content", "")
        type_name = msg.get("type_name", "")
        logger.info("[%s] %s: %s", type_name, nickname, content)
        # 转为飞书记录并写入缓冲区
        record = FeishuBitable.danmaku_to_record(msg)
        writer.add(record)

    # 初始化采集器
    fetcher = DouyinLiveFetcher(
        room_num=room_id,
        on_message=on_message,
        msg_types=msg_types if msg_types else None,
    )

    # 优雅退出
    stopping = False

    def graceful_stop(signum=None, frame=None) -> None:
        nonlocal stopping
        if stopping:
            return
        stopping = True
        logger.info("正在停止采集 ...")
        fetcher.stop()

    signal.signal(signal.SIGINT, graceful_stop)
    signal.signal(signal.SIGTERM, graceful_stop)

    # 启动采集（阻塞）
    start_time = time.time()
    try:
        if duration > 0:
            # 限时采集：在子线程中运行，主线程计时
            import threading

            thread = threading.Thread(target=fetcher.start, daemon=True)
            thread.start()
            while thread.is_alive() and not stopping:
                elapsed = time.time() - start_time
                if elapsed >= duration:
                    logger.info("已达采集时长 %d 秒，停止采集", duration)
                    fetcher.stop()
                    break
                time.sleep(1)
            thread.join(timeout=5)
        else:
            fetcher.start()
    except Exception as e:
        logger.error("采集异常: %s", e)
    finally:
        graceful_stop()
        # 刷新剩余记录
        writer.stop()
        elapsed = time.time() - start_time
        logger.info("=" * 60)
        logger.info("采集结束：共收到 %d 条弹幕，已写入飞书 %d 条，耗时 %.0f 秒",
                     counters["total"], writer.total_written, elapsed)
        logger.info("=" * 60)


if __name__ == "__main__":
    main()
