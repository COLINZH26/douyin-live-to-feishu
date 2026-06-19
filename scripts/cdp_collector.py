"""
抖音直播弹幕采集器 - CDP 真实浏览器方案 (cdp_collector.py)

通过 Edge 浏览器 CDP 远程调试，监听直播页 DOM 中的弹幕元素，
实时提取昵称和内容并回调。不依赖 WebSocket 协议逆向，只读取页面上
已渲染的弹幕，是最稳定的采集方式。

工作流程：
  1. 启动 Edge（持久化 profile，首次需手动登录/过验证码）
  2. 导航到 https://live.douyin.com/{房间号}
  3. 等待弹幕容器加载
  4. 轮询 DOM 提取新弹幕（每 500ms）
  5. 通过 on_message 回调返回结构化弹幕数据

依赖：requests, websocket-client（无需 protobuf/Node.js）
"""

from __future__ import annotations

import json
import logging
import os
import subprocess
import threading
import time
from typing import Any, Callable

import requests
import websocket  # type: ignore

logger = logging.getLogger("cdp_collector")

# Edge 浏览器路径
EDGE_PATH = r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"

# 轮询间隔（秒）
POLL_INTERVAL = 0.5

# 弹幕提取 JS（在浏览器内执行）
# 策略：读取 .webcast-chatroom___item，用 data-index 去重
EXTRACT_JS = """(() => {
    const items = document.querySelectorAll('.webcast-chatroom___item');
    const result = [];
    for (const item of items) {
        // 获取 data-index（父级 div 上）
        const parent = item.closest('[data-index]');
        const dataIdx = parent ? parent.getAttribute('data-index') : '';
        
        // 昵称：v8LY0gZF 类或文本中"："前的部分
        let nickname = '';
        const nickEl = item.querySelector('.v8LY0gZF, [class*=user-name]');
        if (nickEl) {
            nickname = nickEl.textContent.trim().replace(/[：:]$/, '');
        }
        
        // 内容
        let content = '';
        const contentEl = item.querySelector('.webcast-chatroom___content-with-emoji-text');
        if (contentEl) {
            content = contentEl.textContent.trim();
        }
        
        // 兜底：如果没找到结构化元素，用整体文本
        if (!nickname && !content) {
            const fullText = item.textContent.trim();
            const idx = fullText.indexOf('：');
            if (idx > 0) {
                nickname = fullText.substring(0, idx);
                content = fullText.substring(idx + 1);
            } else {
                content = fullText;
            }
        }
        
        // 去掉昵称中的冒号
        nickname = nickname.replace(/[：:]$/, '');
        
        if (content || nickname) {
            result.push({
                dataIndex: dataIdx,
                nickname: nickname,
                content: content,
            });
        }
    }
    return JSON.stringify(result);
})()"""

# 验证码检测 JS
CAPTCHA_CHECK_JS = """(() => {
    const captcha = document.querySelector(
        '#captcha-verify-image, .captcha_verify_container, [class*=captcha_verify], [class*=Captcha]'
    );
    return !!captcha;
})()"""

# 页面状态检测 JS
PAGE_STATE_JS = """(() => {
    const video = document.querySelector('video');
    const chatroom = document.querySelector('.webcast-chatroom');
    const items = document.querySelectorAll('.webcast-chatroom___item');
    const title = document.title;
    return JSON.stringify({
        hasVideo: !!video,
        videoReady: video ? video.readyState > 0 : false,
        hasChatroom: !!chatroom,
        itemCount: items.length,
        title: title,
    });
})()"""


MessageCallback = Callable[[dict[str, Any]], None]


class CdpDanmakuCollector:
    """抖音直播弹幕 CDP 采集器

    通过 CDP 附加到真实 Edge 浏览器，监听 DOM 弹幕元素。
    首次运行需用户手动在浏览器中登录抖音/过验证码，后续复用 profile。
    """

    def __init__(
        self,
        room_num: str,
        on_message: MessageCallback | None = None,
        profile_dir: str | None = None,
        port: int = 9222,
    ):
        """
        :param room_num:  直播间房间号
        :param on_message: 弹幕回调
        :param profile_dir: Edge 用户数据目录（持久化 cookie），默认用临时目录
        :param port: CDP 调试端口
        """
        self.room_num = str(room_num)
        self.on_message = on_message
        self.port = port

        # 持久化 profile：默认用项目下的 .edge_profile
        if profile_dir is None:
            project_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
            profile_dir = os.path.join(project_dir, ".edge_profile")
        self.profile_dir = profile_dir

        self._proc: subprocess.Popen | None = None
        self._cdp_ws: websocket.WebSocket | None = None
        self._ws_url: str = ""
        self._stop = False
        self._poll_thread: threading.Thread | None = None
        self._seen_keys: set[str] = set()  # 去重：dataIndex + content 的哈希
        self._msg_id = 0

    # ---------- CDP 工具 ----------

    def _cdp_call(self, method: str, params: dict | None = None, timeout: float = 15.0) -> dict:
        """通过 CDP WebSocket 调用方法"""
        if not self._cdp_ws:
            raise RuntimeError("CDP 连接未建立")
        self._msg_id += 1
        msg_id = self._msg_id
        self._cdp_ws.send(json.dumps({
            "id": msg_id,
            "method": method,
            "params": params or {},
        }))
        while True:
            raw = self._cdp_ws.recv()
            data = json.loads(raw)
            if data.get("id") == msg_id:
                if "error" in data:
                    raise RuntimeError(f"CDP error: {data['error']}")
                return data.get("result", {})

    def _cdp_eval(self, expression: str, timeout: float = 15.0) -> str:
        """执行 JS 表达式，返回字符串结果"""
        result = self._cdp_call("Runtime.evaluate", {
            "expression": expression,
            "returnByValue": True,
            "awaitPromise": False,
        })
        return result.get("result", {}).get("value", "")

    # ---------- 启动流程 ----------

    def start(self) -> None:
        """启动采集（阻塞，直到调用 stop 或直播结束）"""
        # 1. 启动 Edge
        self._launch_edge()

        # 2. 连接 CDP
        self._connect_cdp()

        # 3. 等待页面加载
        self._wait_page_ready()

        # 4. 验证码检测
        self._check_captcha()

        # 5. 等待弹幕出现
        self._wait_danmaku()

        # 6. 开始轮询
        logger.info("✅ 开始采集弹幕（DOM 轮询模式）")
        self._poll_loop()

    def stop(self) -> None:
        """停止采集（保留浏览器窗口）"""
        self._stop = True
        if self._cdp_ws:
            try:
                self._cdp_ws.close()
            except Exception:
                pass
        logger.info("采集已停止")

    def _launch_edge(self) -> None:
        """启动 Edge 浏览器"""
        url = f"https://live.douyin.com/{self.room_num}"
        cmd = [
            EDGE_PATH,
            f"--remote-debugging-port={self.port}",
            f"--user-data-dir={self.profile_dir}",
            "--remote-allow-origins=*",
            "--disable-blink-features=AutomationControlled",
            "--no-first-run",
            "--no-default-browser-check",
            "--disable-extensions",
            "--window-size=1280,800",
            "--window-position=100,100",
            url,
        ]
        logger.info("启动 Edge 浏览器（窗口正常显示）...")
        logger.info("  房间号: %s", self.room_num)
        logger.info("  Profile: %s", self.profile_dir)
        self._proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    def _connect_cdp(self) -> None:
        """连接到 Edge 的 CDP 调试端口"""
        logger.info("等待浏览器启动 ...")
        for i in range(30):
            try:
                resp = requests.get(f"http://127.0.0.1:{self.port}/json", timeout=2)
                pages = resp.json()
                for page in pages:
                    if "douyin" in page.get("url", "") or page.get("type") == "page":
                        self._ws_url = page["webSocketDebuggerUrl"]
                        break
                if self._ws_url:
                    break
            except Exception:
                pass
            time.sleep(0.5)

        if not self._ws_url:
            raise RuntimeError("无法连接到 Edge CDP 调试端口")

        self._cdp_ws = websocket.create_connection(
            self._ws_url, timeout=15, origin="http://127.0.0.1"
        )
        logger.info("CDP 连接成功")

    def _wait_page_ready(self, max_wait: int = 30) -> None:
        """等待页面基本加载完成"""
        logger.info("等待页面加载 ...")
        start = time.time()
        while time.time() - start < max_wait and not self._stop:
            try:
                state_json = self._cdp_eval(PAGE_STATE_JS)
                state = json.loads(state_json)
                if state.get("hasVideo") or state.get("hasChatroom"):
                    logger.info("页面已加载: %s", state.get("title", ""))
                    return
            except Exception:
                pass
            time.sleep(1)
        logger.warning("页面加载等待超时，继续尝试采集")

    def _check_captcha(self) -> None:
        """检测验证码，若存在提示用户手动处理"""
        try:
            has_captcha = self._cdp_eval(CAPTCHA_CHECK_JS) == "true"
        except Exception:
            has_captcha = False

        if has_captcha:
            logger.warning("=" * 56)
            logger.warning("⚠️  检测到验证码！请在浏览器窗口中手动完成验证")
            logger.warning("   完成后采集将自动继续")
            logger.warning("=" * 56)
            # 等待用户处理验证码（最多等 120 秒）
            for i in range(120):
                time.sleep(1)
                try:
                    has_captcha = self._cdp_eval(CAPTCHA_CHECK_JS) == "true"
                    if not has_captcha:
                        logger.info("✅ 验证码已通过")
                        return
                except Exception:
                    pass
            logger.error("验证码等待超时（120秒），请重新运行")
            raise RuntimeError("验证码未通过")

    def _wait_danmaku(self, max_wait: int = 30) -> None:
        """等待弹幕容器出现并有内容"""
        logger.info("等待弹幕出现 ...")
        start = time.time()
        while time.time() - start < max_wait and not self._stop:
            try:
                state_json = self._cdp_eval(PAGE_STATE_JS)
                state = json.loads(state_json)
                count = state.get("itemCount", 0)
                if count > 0:
                    logger.info("弹幕已出现，当前 %d 条", count)
                    # 初始化已见集合（标记当前所有弹幕为已见，只采集新弹幕）
                    self._init_seen()
                    return
            except Exception:
                pass
            time.sleep(1)
        logger.warning("未检测到弹幕（可能主播未开播或弹幕较少），仍继续采集")

    def _init_seen(self) -> None:
        """初始化已见弹幕集合（启动时不采集历史弹幕，只采集新增）"""
        try:
            items_json = self._cdp_eval(EXTRACT_JS)
            items = json.loads(items_json)
            for item in items:
                key = f"{item.get('dataIndex','')}_{item.get('content','')}"
                self._seen_keys.add(key)
            logger.info("已标记 %d 条历史弹幕为已见", len(self._seen_keys))
        except Exception:
            pass

    # ---------- 弹幕轮询 ----------

    def _poll_loop(self) -> None:
        """轮询 DOM 提取新弹幕"""
        while not self._stop:
            try:
                items_json = self._cdp_eval(EXTRACT_JS)
                items = json.loads(items_json)

                for item in items:
                    key = f"{item.get('dataIndex','')}_{item.get('content','')}"
                    if key in self._seen_keys:
                        continue
                    self._seen_keys.add(key)

                    # 构造弹幕消息
                    msg = {
                        "id": item.get("dataIndex", ""),
                        "time": time.strftime("%Y-%m-%d %H:%M:%S"),
                        "type": "WebcastChatMessage",
                        "type_name": "聊天",
                        "room_id": self.room_num,
                        "nickname": item.get("nickname", ""),
                        "user_id": "",
                        "content": item.get("content", ""),
                    }

                    if self.on_message:
                        try:
                            self.on_message(msg)
                        except Exception as e:
                            logger.error("弹幕回调异常: %s", e)

                # 清理过大的已见集合（保留最近 500 条）
                if len(self._seen_keys) > 1000:
                    self._seen_keys = set(list(self._seen_keys)[-500:])

            except Exception as e:
                logger.debug("轮询异常: %s", e)

            time.sleep(POLL_INTERVAL)

    # ---------- 清理 ----------

    def __del__(self):
        """析构时关闭浏览器"""
        if self._proc:
            try:
                self._proc.terminate()
                self._proc.wait(timeout=5)
            except Exception:
                pass
