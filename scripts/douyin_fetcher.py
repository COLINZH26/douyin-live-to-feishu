"""
抖音直播间弹幕采集器 (douyin_fetcher.py)

技术方案（参考 https://github.com/skmcj/dycast）：
    1. 请求 https://live.douyin.com/{房间号} 获取直播间真实信息
       （roomId、user_unique_id、直播状态）
    2. 通过 Node.js 执行 sign.js 计算 WebSocket 连接签名 (X-Bogus)
    3. 建立 wss 连接，接收二进制数据
    4. 数据流：PushFrame(protobuf) → gzip 解压 payload → Response(protobuf)
       → messages[] → 逐条解析 payload 得到 ChatMessage/GiftMessage 等
    5. 提取弹幕信息通过回调函数返回

依赖：
    - requests, websocket-client, protobuf, grpcio-tools
    - Node.js（用于执行签名脚本 scripts/sign.js）

注意：签名算法可能随抖音更新失效，失效时需更新 scripts/sign.js。
"""

from __future__ import annotations

import gzip
import json
import logging
import os
import re
import subprocess
import sys
import threading
import time
import urllib.parse
from typing import Any, Callable

import requests
import websocket  # type: ignore

logger = logging.getLogger("douyin")

# ---------- 路径常量 ----------
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_DIR = os.path.dirname(SCRIPT_DIR)
PROTO_DIR = os.path.join(PROJECT_DIR, "proto")
SIGN_RUNNER = os.path.join(SCRIPT_DIR, "sign_runner.js")

# ---------- 协议常量 ----------
WSS_HOST = "wss://webcast100-ws-web-lq.douyin.com/webcast/im/push/v2/"
SDK_VERSION = "1.0.15"
VERSION_CODE = "180800"
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/134.0.0.0 Safari/537.36"
)
HEARTBEAT_INTERVAL = 10  # 心跳间隔（秒）

# PushFrame.payloadType 取值
PAYLOAD_TYPE_MSG = "msg"
PAYLOAD_TYPE_HB = "hb"
PAYLOAD_TYPE_ACK = "ack"
PAYLOAD_TYPE_CLOSE = "close"

# 消息类型映射（method -> 中文类型名）
MSG_TYPE_MAP = {
    "WebcastChatMessage": "聊天",
    "WebcastGiftMessage": "礼物",
    "WebcastLikeMessage": "点赞",
    "WebcastMemberMessage": "进入",
    "WebcastSocialMessage": "关注",
    "WebcastRoomUserSeqMessage": "统计",
    "WebcastRoomStatsMessage": "统计",
    "WebcastControlMessage": "控制",
    "WebcastEmojiChatMessage": "表情",
}


# ============ Protobuf 模块加载 ============

def _ensure_proto_compiled() -> None:
    """确保 douyin.proto 已编译为 douyin_pb2.py"""
    pb2_path = os.path.join(PROTO_DIR, "douyin_pb2.py")
    if os.path.exists(pb2_path):
        return
    proto_file = os.path.join(PROTO_DIR, "douyin.proto")
    if not os.path.exists(proto_file):
        raise FileNotFoundError(f"找不到 proto 文件: {proto_file}")
    logger.info("首次运行，正在编译 douyin.proto ...")
    try:
        from grpc_tools import protoc  # type: ignore

        ret = protoc.main([
            "grpc_tools.protoc",
            f"-I{PROTO_DIR}",
            f"--python_out={PROTO_DIR}",
            proto_file,
        ])
        if ret != 0:
            raise RuntimeError(f"protoc 编译失败，返回码 {ret}")
        logger.info("douyin.proto 编译完成")
    except ImportError:
        raise RuntimeError(
            "缺少 grpcio-tools，请先安装：pip install grpcio-tools"
        )


def _load_pb2():
    """加载编译后的 douyin_pb2 模块"""
    _ensure_proto_compiled()
    if PROTO_DIR not in sys.path:
        sys.path.insert(0, PROTO_DIR)
    import douyin_pb2  # type: ignore

    return douyin_pb2


# ============ 直播间信息获取 ============

def fetch_live_info(room_num: str) -> dict[str, Any]:
    """
    请求抖音直播页面，解析出真实的 roomId、user_unique_id、直播状态等。

    :param room_num: 直播间房间号（URL 中的数字）
    :return: dict，含 room_id / unique_id / status / nickname / title 等
    """
    url = f"https://live.douyin.com/{room_num}"
    headers = {
        "User-Agent": USER_AGENT,
        "Referer": "https://live.douyin.com/",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    }
    session = requests.Session()
    # 第一次请求获取 cookie（如 __ac_nonce、ttwid）
    resp = session.get(url, headers=headers, timeout=15)
    html = resp.text

    info = _parse_live_html(html)
    if not info:
        # 第二次请求（带 cookie）再试
        logger.info("首次解析失败，带 cookie 重试...")
        resp = session.get(url, headers=headers, timeout=15)
        info = _parse_live_html(resp.text)
    if not info:
        raise RuntimeError(
            f"无法解析直播间信息，请确认房间号 {room_num} 是否正确且主播正在直播"
        )
    info["room_num"] = room_num
    logger.info(
        "直播间信息: roomId=%s, uniqueId=%s, 昵称=%s, 状态=%s",
        info.get("room_id"), info.get("unique_id"),
        info.get("nickname"), info.get("status"),
    )
    return info


def _parse_live_html(html: str) -> dict[str, Any] | None:
    """
    从直播页 HTML 中解析直播间信息。
    抖音将数据放在 <script id="RENDER_DATA" type="application/json"> 或内联 JSON 中。
    """
    # 方式1: 解析 RENDER_DATA
    match = re.search(
        r'<script[^>]*id="RENDER_DATA"[^>]*>(.*?)</script>',
        html,
        re.DOTALL,
    )
    text = ""
    if match:
        raw = match.group(1).strip()
        # RENDER_DATA 内容是 URL 编码的 JSON
        try:
            text = urllib.parse.unquote(raw)
        except Exception:
            text = raw
    else:
        # 方式2: 直接在 HTML 中搜索 JSON 片段
        text = html

    # 用正则提取关键字段（兼容多种页面结构）
    room_id = _extract_json_value(text, "roomId") or _extract_json_value(text, "room_id")
    unique_id = _extract_json_value(text, "user_unique_id") or _extract_json_value(
        text, "uniqueId"
    )
    nickname = _extract_json_value(text, "nickname") or _extract_json_value(text, "name")
    title = _extract_json_value(text, "title") or _extract_json_value(text, "roomName")
    status_str = _extract_json_value(text, "status") or _extract_json_value(
        text, "live_status"
    )

    if not room_id or not unique_id:
        return None

    try:
        status = int(status_str) if status_str else 0
    except (ValueError, TypeError):
        status = 0

    return {
        "room_id": str(room_id),
        "unique_id": str(unique_id),
        "nickname": str(nickname or ""),
        "title": str(title or ""),
        "status": status,
    }


def _extract_json_value(text: str, key: str) -> str | None:
    """从文本中提取 "key":"value" 或 "key":value 模式的值"""
    patterns = [
        rf'"{key}"\s*:\s*"([^"]*)"',
        rf'"{key}"\s*:\s*(\d+)',
        rf"'{key}'\s*:\s*'([^']*)'",
    ]
    for pattern in patterns:
        match = re.search(pattern, text)
        if match:
            return match.group(1)
    return None


# ============ 签名计算 ============

def compute_signature(room_id: str, unique_id: str) -> str:
    """
    调用 Node.js 执行 sign_runner.js 计算 X-Bogus 签名。
    失败时返回空字符串（部分情况下不带签名也可能连接成功）。
    """
    node_bin = os.environ.get("NODE_BIN", "node")
    try:
        result = subprocess.run(
            [node_bin, SIGN_RUNNER, "signature", room_id, unique_id],
            capture_output=True,
            text=True,
            timeout=10,
            cwd=SCRIPT_DIR,
        )
        if result.returncode != 0:
            logger.warning("签名计算失败: %s", result.stderr.strip())
            return ""
        data = json.loads(result.stdout.strip().split("\n")[0])
        sig = data.get("signature", "")
        logger.info("签名计算成功: %s", sig[:16] + "...")
        return sig
    except FileNotFoundError:
        logger.warning("未找到 Node.js，跳过签名计算（需安装 Node.js 并加入 PATH）")
        return ""
    except Exception as e:
        logger.warning("签名计算异常: %s", e)
        return ""


def gen_user_unique_id() -> str:
    """生成随机 user_unique_id（当页面未提供时使用）"""
    node_bin = os.environ.get("NODE_BIN", "node")
    try:
        result = subprocess.run(
            [node_bin, SIGN_RUNNER, "uniqueid"],
            capture_output=True, text=True, timeout=10, cwd=SCRIPT_DIR,
        )
        if result.returncode == 0:
            data = json.loads(result.stdout.strip().split("\n")[0])
            return data.get("userUniqueId", "")
    except Exception:
        pass
    # Python 兜底生成
    import random
    return "7" + "".join(str(random.randint(0, 9)) for _ in range(18))


# ============ WebSocket 连接参数构造 ============

def build_wss_url(room_id: str, unique_id: str, signature: str) -> str:
    """构造完整的 wss 连接 URL"""
    params = {
        "app_name": "douyin_web",
        "version_code": VERSION_CODE,
        "webcast_sdk_version": SDK_VERSION,
        "room_id": room_id,
        "user_unique_id": unique_id,
        "cursor": "",
        "internal_ext": "",
        "compress": "gzip",
        "device_platform": "web",
        "did_rule": "3",
        "endpoint": "live_pc",
        "identity": "audience",
        "live_id": "1",
        "need_persist_msg_count": "15",
        "support_wrds": "1",
        "tz_name": "Asia/Shanghai",
        "screen_height": "1080",
        "screen_width": "1920",
        "browser_language": "zh-CN",
        "browser_name": "Mozilla",
        "browser_platform": "Win32",
        "browser_online": "true",
        "cookie_enabled": "true",
        "signature": signature,
    }
    query = urllib.parse.urlencode(params)
    return f"{WSS_HOST}?{query}"


# ============ 消息解析 ============

def decode_message(pb2, msg, room_num: str) -> dict[str, Any] | None:
    """
    解析单条 Message，提取弹幕信息。

    :param pb2: douyin_pb2 模块
    :param msg: douyin_pb2.Message
    :param room_num: 房间号（用户输入的）
    :return: 弹幕信息 dict 或 None（无法解析时）
    """
    method = msg.method
    type_name = MSG_TYPE_MAP.get(method, "")
    if not type_name:
        return None

    payload = msg.payload
    if not payload:
        return None

    base: dict[str, Any] = {
        "id": str(msg.msgId) if msg.msgId else "",
        "time": _now_str(),
        "type": method,
        "type_name": type_name,
        "room_id": room_num,
        "nickname": "",
        "user_id": "",
        "content": "",
    }

    try:
        if method == "WebcastChatMessage":
            m = pb2.ChatMessage()
            m.ParseFromString(payload)
            base["nickname"] = m.user.nickname
            base["user_id"] = m.user.sec_uid or str(m.user.id)
            base["content"] = m.content
            # 富文本补充
            if not base["content"] and m.rtfContentV2.pieces:
                texts = []
                for piece in m.rtfContentV2.pieces:
                    if piece.string_value:
                        texts.append(piece.string_value)
                base["content"] = "".join(texts)

        elif method == "WebcastGiftMessage":
            m = pb2.GiftMessage()
            m.ParseFromString(payload)
            base["nickname"] = m.user.nickname
            base["user_id"] = m.user.sec_uid or str(m.user.id)
            count = m.repeat_count or m.combo_count or 1
            base["content"] = f"送出 {m.gift.name} x{count}"
            base["gift"] = {
                "name": m.gift.name,
                "count": int(count),
                "price": int(m.gift.diamond_count),
            }

        elif method == "WebcastLikeMessage":
            m = pb2.LikeMessage()
            m.ParseFromString(payload)
            base["nickname"] = m.user.nickname
            base["user_id"] = m.user.sec_uid or str(m.user.id)
            base["content"] = f"为主播点赞({m.count})"

        elif method == "WebcastMemberMessage":
            m = pb2.MemberMessage()
            m.ParseFromString(payload)
            base["nickname"] = m.user.nickname
            base["user_id"] = m.user.sec_uid or str(m.user.id)
            base["content"] = "进入直播间"

        elif method == "WebcastSocialMessage":
            m = pb2.SocialMessage()
            m.ParseFromString(payload)
            base["nickname"] = m.user.nickname
            base["user_id"] = m.user.sec_uid or str(m.user.id)
            base["content"] = "关注了主播"

        elif method == "WebcastRoomUserSeqMessage":
            m = pb2.RoomUserSeqMessage()
            m.ParseFromString(payload)
            base["nickname"] = "系统"
            base["content"] = f"在线观众 {m.total}，累计观看 {m.total_user}"

        elif method == "WebcastRoomStatsMessage":
            m = pb2.RoomStatsMessage()
            m.ParseFromString(payload)
            base["nickname"] = "系统"
            base["content"] = f"当前观看人数: {m.display_middle}"

        elif method == "WebcastControlMessage":
            m = pb2.ControlMessage()
            m.ParseFromString(payload)
            base["nickname"] = "系统"
            base["content"] = f"直播间状态变更: {m.action}"

        elif method == "WebcastEmojiChatMessage":
            m = pb2.EmojiChatMessage()
            m.ParseFromString(payload)
            base["nickname"] = m.user.nickname
            base["user_id"] = m.user.sec_uid or str(m.user.id)
            base["content"] = m.default_content or "[表情消息]"

        else:
            return None

    except Exception as e:
        logger.debug("解析 %s 失败: %s", method, e)
        return None

    return base


def _now_str() -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S")


# ============ 采集器主类 ============

MessageCallback = Callable[[dict[str, Any]], None]


class DouyinLiveFetcher:
    """抖音直播间弹幕采集器"""

    def __init__(
        self,
        room_num: str,
        on_message: MessageCallback | None = None,
        msg_types: list[str] | None = None,
    ):
        """
        :param room_num:  直播间房间号
        :param on_message: 弹幕回调，每条弹幕调用一次
        :param msg_types:  需要采集的弹幕类型（method 名），None 表示全部
        """
        self.room_num = str(room_num)
        self.on_message = on_message
        self.msg_types = set(msg_types) if msg_types else None

        self.pb2 = _load_pb2()
        self.ws: websocket.WebSocketApp | None = None
        self._stop = False
        self._heartbeat_thread: threading.Thread | None = None
        self._connected = threading.Event()
        self.live_info: dict[str, Any] = {}

    # ---------- 连接流程 ----------

    def start(self) -> None:
        """启动采集（阻塞，直到连接关闭或调用 stop）"""
        # 1. 获取直播间信息
        self.live_info = fetch_live_info(self.room_num)
        room_id = self.live_info["room_id"]
        unique_id = self.live_info["unique_id"]

        # 2. 计算签名
        signature = compute_signature(room_id, unique_id)

        # 3. 构造 wss 链接
        wss_url = build_wss_url(room_id, unique_id, signature)
        logger.info("正在连接抖音弹幕 WebSocket ...")

        # 4. 建立 WebSocket 连接
        self.ws = websocket.WebSocketApp(
            wss_url,
            header={"User-Agent": USER_AGENT, "Origin": "https://live.douyin.com"},
            on_open=self._on_open,
            on_message=self._on_ws_message,
            on_error=self._on_error,
            on_close=self._on_close,
        )
        self.ws.run_forever(
            ping_interval=0,  # 自行管理心跳
            origin="https://live.douyin.com",
        )

    def stop(self) -> None:
        """停止采集"""
        self._stop = True
        self._connected.clear()
        if self.ws:
            try:
                self.ws.close()
            except Exception:
                pass

    # ---------- WebSocket 回调 ----------

    def _on_open(self, ws):
        logger.info("✅ 弹幕连接已建立，开始接收数据")
        self._connected.set()
        # 启动心跳线程
        self._heartbeat_thread = threading.Thread(
            target=self._heartbeat_loop, args=(ws,), daemon=True
        )
        self._heartbeat_thread.start()

    def _on_ws_message(self, ws, data: bytes):
        """处理收到的二进制数据"""
        try:
            self._handle_frame(data)
        except Exception as e:
            logger.debug("处理帧异常: %s", e)

    def _on_error(self, ws, error):
        logger.error("WebSocket 错误: %s", error)

    def _on_close(self, ws, code, msg):
        logger.info("WebSocket 已关闭 (code=%s, msg=%s)", code, msg)
        self._connected.clear()

    # ---------- 数据帧处理 ----------

    def _handle_frame(self, data: bytes) -> None:
        """解析 PushFrame → gzip 解压 → Response → 遍历 messages"""
        pb2 = self.pb2
        frame = pb2.PushFrame()
        frame.ParseFromString(data)

        payload = frame.payload
        if not payload:
            return

        # gzip 解压
        compress_type = frame.headers.get("compress_type", "")
        if compress_type == "gzip" or payload[0:1] == b"\x1f":
            try:
                payload = gzip.decompress(payload)
            except Exception:
                pass

        response = pb2.Response()
        response.ParseFromString(payload)

        # 处理需要 ack 的情况
        if response.needAck:
            self._send_ack(frame.logId, response.internalExt or frame.headers.get("im-internal_ext", ""))

        # 遍历消息
        for msg in response.messagesList:
            self._dispatch_message(msg)

    def _dispatch_message(self, msg) -> None:
        """分发单条消息"""
        # 类型过滤
        if self.msg_types and msg.method not in self.msg_types:
            return
        decoded = decode_message(self.pb2, msg, self.room_num)
        if decoded and self.on_message:
            try:
                self.on_message(decoded)
            except Exception as e:
                logger.error("弹幕回调异常: %s", e)

    # ---------- 心跳与 ACK ----------

    def _heartbeat_loop(self, ws) -> None:
        """定期发送心跳帧"""
        while not self._stop and self._connected.is_set():
            try:
                heartbeat = self._build_heartbeat()
                ws.send(heartbeat, opcode=websocket.ABNF.OPCODE_BINARY)
            except Exception as e:
                logger.debug("心跳发送异常: %s", e)
                break
            time.sleep(HEARTBEAT_INTERVAL)

    def _build_heartbeat(self) -> bytes:
        """构造心跳 PushFrame"""
        pb2 = self.pb2
        frame = pb2.PushFrame()
        frame.payloadType = PAYLOAD_TYPE_HB
        return frame.SerializeToString()

    def _send_ack(self, log_id: int, internal_ext: str) -> None:
        """发送 ACK 帧"""
        if not self.ws or not self._connected.is_set():
            return
        try:
            pb2 = self.pb2
            frame = pb2.PushFrame()
            frame.payloadType = PAYLOAD_TYPE_ACK
            frame.logId = log_id
            frame.payload = internal_ext.encode("utf-8")
            self.ws.send(frame.SerializeToString(), opcode=websocket.ABNF.OPCODE_BINARY)
        except Exception as e:
            logger.debug("ACK 发送异常: %s", e)
