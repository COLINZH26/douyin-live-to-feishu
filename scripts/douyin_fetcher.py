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
# dycast 使用 wss://live.douyin.com/socket/webcast/im/push/v2/（浏览器环境）
# 但 Python websocket-client 直连时 /socket/ 路由返回 404
# 直连 webcast100-ws-web-lq.douyin.com 返回 auth failed (417)
# 两者的区别：浏览器内同源请求会自动携带 cookie + signature 验证
# 这里保留直连地址，依赖 cookie + 浏览器获取的真实 signature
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

    抖音直播页将数据放在 self.__pace_f 推送的 RSC 数据流中（转义 JSON）。
    本函数从这些数据块中提取 roomId / status / nickname / sec_uid。

    :param room_num: 直播间房间号（URL 中的数字 web_rid）
    :return: dict，含 room_id / unique_id / status / nickname / title 等
    :raises RuntimeError: 房间号无效 或 主播未开播（拿不到 roomId）
    """
    url = f"https://live.douyin.com/{room_num}"
    headers = {
        "User-Agent": USER_AGENT,
        "Referer": "https://live.douyin.com/",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "zh-CN,zh;q=0.9",
    }
    session = requests.Session()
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
            f"无法解析直播间 {room_num}，请确认房间号是否正确"
        )
    info["room_num"] = room_num
    # 保存 cookie 供 WebSocket 握手使用（ttwid 等是必需的）
    info["cookies"] = dict(session.cookies)

    # 主播未开播时 roomId 仍为空 → 给出明确提示
    if not info.get("room_id"):
        nickname = info.get("nickname", "")
        nick_part = f"（主播：{nickname}）" if nickname else ""
        raise RuntimeError(
            f"直播间 {room_num}{nick_part} 当前未开播，无法采集弹幕。"
            f"请在主播直播时再试。"
        )

    logger.info(
        "直播间信息: roomId=%s, uniqueId=%s, 昵称=%s, 状态=%s",
        info.get("room_id"), info.get("unique_id"),
        info.get("nickname"), info.get("status"),
    )
    return info


def _parse_live_html(html: str) -> dict[str, Any] | None:
    """
    从抖音直播页 HTML 中解析直播间信息。

    解析策略（按优先级）：
      1. 提取 self.__pace_f.push([1, "..."]) 数据块，拼成完整文本后正则提取
      2. 兜底：直接在整个 HTML 中正则提取

    关键字段在 RSC 数据流中以转义 JSON 形式出现：
      \"roomId\":\"7319...\"  \"status\":2  \"nickname\":\"xxx\"  \"sec_uid\":\"MS4w...\"
      \"user_unique_id\":\"7...\"（这是访问者 ID，非主播）

    主播未开播时 roomId 为 $undefined，本函数仍会返回 nickname/status，但 room_id 为空。
    """
    # 拼接所有 __pace_f 数据块
    pace_chunks: list[str] = []
    for m in re.finditer(r'self\.__pace_f\.push\(\[1,\s*("(?:[^"\\]|\\.)*")\]\)', html):
        raw = m.group(1)
        try:
            # pace_f 块是 JSON 字符串字面量，json.loads 后转义还原为单层引号
            chunk = json.loads(raw)
            pace_chunks.append(chunk)
        except (json.JSONDecodeError, ValueError):
            pass
    pace_text = "\n".join(pace_chunks)

    # 提取 roomId：只匹配纯数字值（排除 $undefined）
    # pace_text 是单层引号: "roomId":"7319..."
    # html 原文是双层转义: \"roomId\":\"7319...\"
    room_id = ""
    for text_src in (pace_text, html):
        for pattern in [
            r'"roomId":\s*"(\d{15,20})"',
            r'\\"roomId\\":\s*\\"(\d{15,20})\\"',
            r'\\\\"roomId\\\\":\s*\\\\"(\d{15,20})\\\\"',
        ]:
            m = re.search(pattern, text_src)
            if m:
                room_id = m.group(1)
                break
        if room_id:
            break

    # 提取 nickname：排除值为 $undefined 的情况
    nickname = ""
    for text_src in (pace_text, html):
        for pattern in [
            r'"nickname":\s*"((?:[^"$\\]|\\.)+?)"',
            r'\\"nickname\\":\s*\\"((?:[^"$\\]|\\.)+?)\\"',
            r'\\\\"nickname\\\\":\s*\\\\"((?:[^"$\\]|\\.)+?)\\\\"',
        ]:
            for m in re.finditer(pattern, text_src):
                val = m.group(1)
                if val and not val.startswith("$"):
                    nickname = val
                    break
            if nickname:
                break
        if nickname:
            break

    # 提取 sec_uid（主播标识）
    sec_uid = ""
    for text_src in (pace_text, html):
        for pattern in [
            r'"sec_uid":\s*"(MS4w[^"\\]+)"',
            r'\\"sec_uid\\":\s*\\"(MS4w[^"\\]+)\\"',
        ]:
            m = re.search(pattern, text_src)
            if m:
                sec_uid = m.group(1)
                break
        if sec_uid:
            break

    # 提取 status（直播状态：2=直播中，4=已结束）
    status = 0
    for text_src in (pace_text, html):
        for pattern in [
            r'"status":\s*(\d+)',
            r'\\"status\\":\s*(\d+)',
        ]:
            m = re.search(pattern, text_src)
            if m:
                status = int(m.group(1))
                break
        if status:
            break

    # 提取 title
    title = ""
    for text_src in (pace_text, html):
        for pattern in [
            r'"title":\s*"((?:[^"$\\]|\\.)+?)"',
            r'\\"title\\":\s*\\"((?:[^"$\\]|\\.)+?)\\"',
        ]:
            for m in re.finditer(pattern, text_src):
                val = m.group(1)
                if val and not val.startswith("$"):
                    title = val
                    break
            if title:
                break
        if title:
            break

    # 提取 user_unique_id（访问者 ID，作为 wss 连接参数）
    unique_id = ""
    for text_src in (pace_text, html):
        for pattern in [
            r'"user_unique_id":\s*"(\d{15,20})"',
            r'\\"user_unique_id\\":\s*\\"(\d{15,20})\\"',
        ]:
            m = re.search(pattern, text_src)
            if m:
                unique_id = m.group(1)
                break
        if unique_id:
            break
    if not unique_id:
        unique_id = gen_user_unique_id()

    # 至少要拿到 nickname 或 room_id 才算解析成功（证明房间号有效）
    if not nickname and not room_id:
        return None

    return {
        "room_id": room_id,
        "unique_id": unique_id,
        "nickname": nickname,
        "title": title,
        "status": status,
        "sec_uid": sec_uid,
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

    注意：纯 Node.js 的签名算法是参考实现，可能随抖音更新失效。
    完整流程应使用 fetch_live_info_via_browser() 获取浏览器真实签名。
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


# ============ 浏览器 CDP 签名获取（方案A）============

# Edge 浏览器路径
EDGE_PATH = r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"


def fetch_live_info_via_browser(room_num: str) -> dict[str, Any]:
    """
    通过 Edge 浏览器 CDP 获取直播间信息和真实 X-Bogus 签名。

    流程：
      1. 启动 Edge（非 headless，窗口移到屏幕外），打开抖音直播页
      2. 等待 window.byted_acrawler 注入
      3. 通过 fetch 调用 enter API 获取 roomId / nickname / status
      4. 调用 window.byted_acrawler.frontierSign 计算真实签名
      5. 获取 cookies（含 ttwid 等必需 cookie）
      6. 关闭浏览器，返回完整连接信息

    这是唯一可靠获取真实签名的方式，因为 frontierSign 是抖音注入的混淆函数，
    纯 Node.js 环境无法复现。

    :param room_num: 直播间房间号（web_rid）
    :return: dict，含 room_id / unique_id / signature / cookies / nickname / status
    :raises RuntimeError: 浏览器启动失败 或 获取签名失败
    """
    import random as _random

    port = 9200 + _random.randint(0, 999)
    user_data = os.path.join(
        os.environ.get("TEMP", "/tmp"), "edge_douyin_profile"
    )
    url = f"https://live.douyin.com/{room_num}"

    # 1. 启动 Edge
    cmd = [
        EDGE_PATH,
        f"--remote-debugging-port={port}",
        f"--user-data-dir={user_data}",
        "--remote-allow-origins=*",
        "--disable-blink-features=AutomationControlled",
        "--no-first-run",
        "--no-default-browser-check",
        "--disable-extensions",
        "--window-size=1920,1080",
        "--window-position=-32000,-32000",
        url,
    ]
    logger.info("启动 Edge 浏览器获取签名 (port=%d) ...", port)
    proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    try:
        # 2. 等待页面加载
        time.sleep(8)

        # 获取 CDP WebSocket URL
        ws_url = ""
        for i in range(30):
            try:
                resp = requests.get(f"http://127.0.0.1:{port}/json", timeout=2)
                pages = resp.json()
                for page in pages:
                    if "douyin" in page.get("url", "") or page.get("type") == "page":
                        ws_url = page["webSocketDebuggerUrl"]
                        break
                if ws_url:
                    break
            except Exception:
                time.sleep(0.5)
        if not ws_url:
            raise RuntimeError("无法获取 CDP WebSocket URL")

        # 3. 等待 byted_acrawler 注入
        for i in range(30):
            try:
                result = _cdp_evaluate(ws_url,
                    "typeof window.byted_acrawler !== 'undefined' && "
                    "typeof window.byted_acrawler.frontierSign === 'function'",
                    timeout=5)
                if result == "true":
                    logger.info("byted_acrawler 已就绪")
                    break
            except Exception:
                pass
            time.sleep(1)
        else:
            logger.warning("byted_acrawler 未检测到，签名可能失败")

        # 4. 通过 enter API 获取 roomId 等
        live_info_json = _cdp_evaluate(ws_url, f"""(async () => {{
            try {{
                const resp = await fetch('https://live.douyin.com/webcast/room/web/enter/?aid=6383&app_name=douyin_web&device_platform=web&enter_from=web_live&web_rid=' + {json.dumps(room_num)}, {{
                    credentials: 'include'
                }});
                const data = await resp.json();
                const enter = data.data || {{}};
                const user = enter.user || {{}};
                function findRoom(obj, depth) {{
                    if (!obj || depth > 6) return null;
                    if (typeof obj !== 'object') return null;
                    if (obj.id_str && (obj.status !== undefined || obj.title !== undefined)) return obj;
                    if (Array.isArray(obj)) {{
                        for (const v of obj) {{ const r = findRoom(v, depth+1); if (r) return r; }}
                    }} else {{
                        for (const k in obj) {{ const r = findRoom(obj[k], depth+1); if (r) return r; }}
                    }}
                    return null;
                }}
                const room = findRoom(enter, 0) || {{}};
                let uniqueId = '';
                const pageText = document.documentElement.innerHTML;
                const uum = pageText.match(/"user_unique_id":"(\\d{{15,20}})"/);
                if (uum) uniqueId = uum[1];
                if (!uniqueId) {{
                    uniqueId = '7' + Array(18).fill(0).map(() => Math.floor(Math.random()*10)).join('');
                }}
                return JSON.stringify({{
                    roomId: room.id_str || String(room.id || ''),
                    uniqueId: uniqueId,
                    nickname: user.nickname || '',
                    status: room.status || 0,
                    title: room.title || ''
                }});
            }} catch(e) {{
                return JSON.stringify({{ error: e.message }});
            }}
        }})()""", timeout=15)
        live_info = json.loads(live_info_json)

        if live_info.get("error"):
            raise RuntimeError(f"enter API 失败: {live_info['error']}")
        if not live_info.get("roomId"):
            nickname = live_info.get("nickname", "")
            raise RuntimeError(
                f"直播间 {room_num}（{nickname}）未开播，无法获取 roomId"
            )

        room_id = live_info["roomId"]
        unique_id = live_info["uniqueId"]
        nickname = live_info["nickname"]
        status = live_info["status"]
        logger.info(
            "浏览器获取直播间信息: roomId=%s, 昵称=%s, 状态=%s",
            room_id, nickname, status,
        )

        # 5. 调用 frontierSign 计算签名
        # dycast 流程：先对 stubStr 做 MD5 得到 X-MS-STUB，再传给 frontierSign
        import hashlib
        stub_str = (
            f"live_id=1,aid=6383,version_code=180800,webcast_sdk_version=1.0.15,"
            f"room_id={room_id},sub_room_id=,sub_channel_id=,did_rule=3,"
            f"user_unique_id={unique_id},device_platform=web,device_type=,ac=,identity=audience"
        )
        stub_md5 = hashlib.md5(stub_str.encode("utf-8")).hexdigest()
        logger.info("X-MS-STUB (MD5): %s", stub_md5)

        signature = _cdp_evaluate(ws_url, f"""(() => {{
            try {{
                const res = window.byted_acrawler.frontierSign({{
                    'X-MS-STUB': {json.dumps(stub_md5)}
                }});
                return res['X-Bogus'] || '';
            }} catch(e) {{
                return 'ERROR:' + e.message;
            }}
        }})()""", timeout=10)

        if signature.startswith("ERROR"):
            raise RuntimeError(f"frontierSign 失败: {signature}")
        logger.info("浏览器签名获取成功: %s...", signature[:16])

        # 6. 获取 cookies（用 CDP Network.getCookies 获取包括 HttpOnly 的全部 cookie）
        cookies_raw = _cdp_call(ws_url, "Network.getCookies",
                                {"urls": ["https://live.douyin.com", "https://webcast.douyin.com"]},
                                timeout=5)
        cookies = {}
        for c in cookies_raw.get("cookies", []):
            cookies[c["name"]] = c["value"]
        logger.info("获取到 %d 个 cookies (含 HttpOnly)", len(cookies))

        return {
            "room_id": room_id,
            "unique_id": unique_id,
            "nickname": nickname,
            "title": live_info.get("title", ""),
            "status": status,
            "signature": signature,
            "cookies": cookies,
            "room_num": room_num,
        }
    finally:
        logger.info("关闭 Edge 浏览器")
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except Exception:
            proc.kill()


def _cdp_evaluate(ws_url: str, expression: str, timeout: float = 15.0) -> str:
    """通过 CDP WebSocket 执行 JS 表达式并返回结果"""
    ws = websocket.create_connection(ws_url, timeout=timeout, origin="http://127.0.0.1")
    msg_id = 1
    ws.send(json.dumps({
        "id": msg_id,
        "method": "Runtime.evaluate",
        "params": {"expression": expression, "returnByValue": True, "awaitPromise": True},
    }))
    while True:
        raw = ws.recv()
        data = json.loads(raw)
        if data.get("id") == msg_id:
            ws.close()
            if "error" in data:
                raise RuntimeError(f"CDP error: {data['error']}")
            result = data.get("result", {}).get("result", {})
            if result.get("type") == "string":
                return result.get("value", "")
            return json.dumps(result.get("value"), ensure_ascii=False)


def _cdp_call(ws_url: str, method: str, params: dict | None = None, timeout: float = 15.0) -> dict:
    """通过 CDP WebSocket 调用任意方法，返回完整 result dict"""
    ws = websocket.create_connection(ws_url, timeout=timeout, origin="http://127.0.0.1")
    msg_id = 2
    ws.send(json.dumps({
        "id": msg_id,
        "method": method,
        "params": params or {},
    }))
    while True:
        raw = ws.recv()
        data = json.loads(raw)
        if data.get("id") == msg_id:
            ws.close()
            if "error" in data:
                raise RuntimeError(f"CDP error: {data['error']}")
            return data.get("result", {})


# ============ WebSocket 连接参数构造 ============

def build_wss_url(
    room_id: str,
    unique_id: str,
    signature: str,
    cursor: str = "",
    internal_ext: str = "",
) -> str:
    """构造完整的 wss 连接 URL"""
    params = {
        "app_name": "douyin_web",
        "version_code": VERSION_CODE,
        "webcast_sdk_version": SDK_VERSION,
        "room_id": room_id,
        "user_unique_id": unique_id,
        "cursor": cursor,
        "internal_ext": internal_ext,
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


def fetch_im_info(
    room_id: str,
    unique_id: str,
    cookies: dict[str, str] | None = None,
) -> dict[str, str]:
    """
    获取 wss 初次连接所需的 cursor 和 internal_ext。

    优先请求 webcast/im/fetch/ 接口（返回 protobuf，含真实 cursor）；
    请求失败时使用 dycast 的兜底构造逻辑（保证总有值可用）。

    参考：https://github.com/skmcj/dycast/blob/main/src/core/request.ts 的 getImInfo
    """
    now_ms = int(time.time() * 1000)
    # 兜底构造（dycast 的 fallback 逻辑）
    fallback_cursor = f"r-7497180536918546638_d-1_u-1_fh-7497179772733760010_t-{now_ms}"
    fallback_internal_ext = (
        f"internal_src:dim|wss_push_room_id:{room_id}|wss_push_did:{unique_id}"
        f"|first_req_ms:{now_ms}|fetch_time:{now_ms}|seq:1"
        f"|wss_info:0-{now_ms}-0-0|wrds_v:7497180515443673855"
    )

    # 尝试请求 im/fetch 接口获取真实 cursor
    try:
        ms_token = _gen_random_mstoken(128)
        params = {
            "aid": "6383",
            "app_name": "douyin_web",
            "device_platform": "web",
            "did_rule": "3",
            "endpoint": "live_pc",
            "identity": "audience",
            "live_id": "1",
            "need_persist_msg_count": "15",
            "support_wrds": "1",
            "resp_content_type": "protobuf",
            "cursor": "",
            "internal_ext": "",
            "room_id": room_id,
            "user_unique_id": unique_id,
            "msToken": ms_token,
        }
        headers = {
            "User-Agent": USER_AGENT,
            "Referer": f"https://live.douyin.com/",
        }
        if cookies:
            headers["Cookie"] = "; ".join(f"{k}={v}" for k, v in cookies.items())
        resp = requests.get(
            "https://live.douyin.com/webcast/im/fetch/",
            params=params,
            headers=headers,
            timeout=10,
        )
        if resp.status_code == 200 and resp.content:
            # 尝试解析 protobuf Response
            try:
                pb2 = _load_pb2()
                r = pb2.Response()
                r.ParseFromString(resp.content)
                if r.cursor:
                    logger.info("im/fetch 成功获取真实 cursor")
                    return {
                        "cursor": r.cursor,
                        "internal_ext": r.internalExt or fallback_internal_ext,
                    }
            except Exception as e:
                logger.debug("im/fetch protobuf 解析失败: %s", e)
    except Exception as e:
        logger.debug("im/fetch 请求失败，使用兜底 cursor: %s", e)

    logger.info("使用兜底 cursor/internal_ext")
    return {"cursor": fallback_cursor, "internal_ext": fallback_internal_ext}


def _gen_random_mstoken(length: int = 128) -> str:
    """生成随机 msToken"""
    import random
    import string
    chars = string.ascii_letters + string.digits + "-_="
    return "".join(random.choice(chars) for _ in range(length))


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
        """启动采集（阻塞，直到连接关闭或调用 stop）

        优先使用浏览器 CDP 方式获取真实签名（方案A）；
        如果 Edge 浏览器不可用，回退到 Node.js 签名（可能失效）。
        """
        # 1. 通过浏览器获取直播间信息 + 真实签名（方案A）
        use_browser = os.path.exists(EDGE_PATH)
        if use_browser:
            try:
                self.live_info = fetch_live_info_via_browser(self.room_num)
                room_id = self.live_info["room_id"]
                unique_id = self.live_info["unique_id"]
                signature = self.live_info["signature"]
                cookies = self.live_info.get("cookies", {})
                logger.info("✅ 浏览器签名获取成功，使用方案A")
            except Exception as e:
                logger.warning("浏览器签名获取失败(%s)，回退到 Node.js 签名", e)
                use_browser = False

        if not use_browser:
            # 回退方案：requests + Node.js 签名（可能因签名不真实而失败）
            self.live_info = fetch_live_info(self.room_num)
            room_id = self.live_info["room_id"]
            unique_id = self.live_info["unique_id"]
            signature = compute_signature(room_id, unique_id)
            cookies = self.live_info.get("cookies", {})

        # 2. 获取 wss 连接所需的 cursor 和 internal_ext
        im_info = fetch_im_info(room_id, unique_id, cookies)

        # 3. 构造 wss 链接
        wss_url = build_wss_url(
            room_id, unique_id, signature,
            cursor=im_info["cursor"],
            internal_ext=im_info["internal_ext"],
        )

        # 把 cookie 注入 WebSocket 握手 header
        # ttwid 等是抖音 wss 服务端必需的，缺失会返回 handshake-status: 417
        cookie_str = "; ".join(f"{k}={v}" for k, v in cookies.items())
        ws_headers = {
            "User-Agent": USER_AGENT,
            "Origin": "https://live.douyin.com",
            "Cookie": cookie_str,
        }
        logger.info("正在连接抖音弹幕 WebSocket ...")

        # 4. 建立 WebSocket 连接
        self.ws = websocket.WebSocketApp(
            wss_url,
            header=ws_headers,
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
