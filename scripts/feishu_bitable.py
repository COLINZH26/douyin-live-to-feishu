"""
飞书多维表格写入器 (feishu_bitable.py)

功能：
    - 获取飞书 tenant_access_token
    - 自动检查/创建多维表格中的数据表及字段
    - 批量写入弹幕记录

飞书多维表格 API 文档：
    https://open.feishu.cn/document/server-docs/docs/bitable-v1/overview

使用前提：
    1. 在飞书开放平台 (https://open.feishu.cn) 创建一个「自建应用」
    2. 开通权限：bitable:app（多维表格读写）
    3. 将应用添加为目标多维表格所在文档的协作者（需编辑权限）
    4. 获取 app_id、app_secret、多维表格 app_token、table_id
"""

import json
import logging
import threading
import time
from typing import Any

import requests

logger = logging.getLogger("feishu")

# 飞书开放平台 API 基地址
FEISHU_BASE = "https://open.feishu.cn/open-apis"

# 飞书多维表格字段类型常量
FIELD_TYPE_TEXT = 1       # 多行文本
FIELD_TYPE_NUMBER = 2     # 数字
FIELD_TYPE_SINGLE_SELECT = 3  # 单选
FIELD_TYPE_DATETIME = 5   # 日期时间（毫秒时间戳）


# ============ 弹幕表的字段定义 ============
# 每项: (字段名, 类型, 是否必填)
DANMAKU_FIELDS: list[tuple[str, int, bool]] = [
    ("弹幕ID", FIELD_TYPE_TEXT, True),
    ("时间", FIELD_TYPE_TEXT, True),
    ("类型", FIELD_TYPE_SINGLE_SELECT, True),
    ("用户昵称", FIELD_TYPE_TEXT, False),
    ("用户ID", FIELD_TYPE_TEXT, False),
    ("内容", FIELD_TYPE_TEXT, True),
    ("礼物名称", FIELD_TYPE_TEXT, False),
    ("礼物数量", FIELD_TYPE_NUMBER, False),
    ("礼物价值", FIELD_TYPE_NUMBER, False),
    ("房间号", FIELD_TYPE_TEXT, False),
]

# 弹幕类型的单选项（用于「类型」字段）
DANMAKU_TYPE_OPTIONS = [
    {"name": "聊天"},
    {"name": "礼物"},
    {"name": "点赞"},
    {"name": "进入"},
    {"name": "关注"},
    {"name": "统计"},
    {"name": "表情"},
    {"name": "控制"},
]


class FeishuBitableError(Exception):
    """飞书多维表格操作异常"""


class FeishuBitable:
    """飞书多维表格客户端，支持自动建表/建字段与批量写入"""

    def __init__(
        self,
        app_id: str,
        app_secret: str,
        app_token: str,
        table_id: str = "",
        table_name: str = "抖音弹幕记录",
        auto_create: bool = True,
    ):
        """
        :param app_id:      飞书应用 App ID
        :param app_secret:  飞书应用 App Secret
        :param app_token:   多维表格 App Token（URL 中 /base/ 后的部分）
        :param table_id:    数据表 ID；为空时自动创建或按名称查找
        :param table_name:  数据表名称（自动创建时使用）
        :param auto_create: 当表/字段不存在时是否自动创建
        """
        self.app_id = app_id
        self.app_secret = app_secret
        self.app_token = app_token
        self.table_id = table_id
        self.table_name = table_name
        self.auto_create = auto_create

        self._token: str = ""
        self._token_expire: float = 0.0
        self._lock = threading.Lock()
        self._initialized = False

    # ---------- Token 管理 ----------

    def _get_token(self) -> str:
        """获取并缓存 tenant_access_token"""
        with self._lock:
            now = time.time()
            # 提前 5 分钟刷新
            if self._token and now < self._token_expire - 300:
                return self._token
            url = f"{FEISHU_BASE}/auth/v3/tenant_access_token/internal"
            resp = requests.post(
                url,
                json={"app_id": self.app_id, "app_secret": self.app_secret},
                timeout=10,
            )
            data = resp.json()
            if data.get("code") != 0:
                raise FeishuBitableError(
                    f"获取 tenant_access_token 失败: {data.get('msg', data)}"
                )
            self._token = data["tenant_access_token"]
            self._token_expire = now + data.get("expire", 7200)
            logger.info("飞书 tenant_access_token 已刷新，有效期 %s 秒", data.get("expire"))
            return self._token

    def _headers(self) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {self._get_token()}",
            "Content-Type": "application/json; charset=utf-8",
        }

    # ---------- 表与字段管理 ----------

    def _request(self, method: str, path: str, **kwargs) -> dict[str, Any]:
        """统一请求封装，自动重试一次 token 过期"""
        url = f"{FEISHU_BASE}{path}"
        kwargs.setdefault("timeout", 15)
        kwargs["headers"] = self._headers()
        resp = requests.request(method, url, **kwargs)
        data = resp.json()
        # token 过期时刷新重试一次
        if data.get("code") in (99991663, 99991661, 99991664):
            logger.warning("token 过期，刷新后重试")
            with self._lock:
                self._token = ""
            kwargs["headers"] = self._headers()
            resp = requests.request(method, url, **kwargs)
            data = resp.json()
        return data

    def _ensure_table(self) -> str:
        """确保数据表存在，返回 table_id"""
        if self.table_id:
            return self.table_id

        # 列出已有表，按名称查找
        data = self._request(
            "GET", f"/bitable/v1/apps/{self.app_token}/tables", params={"page_size": 100}
        )
        if data.get("code") != 0:
            raise FeishuBitableError(f"列出数据表失败: {data.get('msg', data)}")
        for item in data.get("data", {}).get("items", []):
            if item.get("name") == self.table_name:
                self.table_id = item["table_id"]
                logger.info("找到已有数据表「%s」: %s", self.table_name, self.table_id)
                return self.table_id

        if not self.auto_create:
            raise FeishuBitableError(
                f"未找到数据表「{self.table_name}」，且 auto_create=False"
            )

        # 自动建表
        logger.info("自动创建数据表「%s」", self.table_name)
        fields_payload = [
            {"field_name": name, "type": ftype}
            for name, ftype, _ in DANMAKU_FIELDS
        ]
        # 第一列需要是主键文本列，飞书要求至少有一列
        data = self._request(
            "POST",
            f"/bitable/v1/apps/{self.app_token}/tables",
            json={"table": {"name": self.table_name, "fields": fields_payload}},
        )
        if data.get("code") != 0:
            raise FeishuBitableError(f"创建数据表失败: {data.get('msg', data)}")
        self.table_id = data["data"]["table_id"]
        logger.info("数据表创建成功: %s", self.table_id)
        # 为单选字段补充选项
        self._ensure_field_options()
        return self.table_id

    def _ensure_field_options(self) -> None:
        """为「类型」单选字段补充选项"""
        if not self.table_id:
            return
        try:
            data = self._request(
                "GET",
                f"/bitable/v1/apps/{self.app_token}/tables/{self.table_id}/fields",
                params={"page_size": 100},
            )
            if data.get("code") != 0:
                return
            field_id = ""
            for item in data.get("data", {}).get("items", []):
                if item.get("field_name") == "类型":
                    field_id = item.get("field_id")
                    break
            if not field_id:
                return
            self._request(
                "PUT",
                f"/bitable/v1/apps/{self.app_token}/tables/{self.table_id}/fields/{field_id}",
                json={
                    "field_name": "类型",
                    "type": FIELD_TYPE_SINGLE_SELECT,
                    "property": {"options": DANMAKU_TYPE_OPTIONS},
                },
            )
        except Exception as e:
            logger.warning("补充单选选项失败（不影响写入）: %s", e)

    def init(self) -> None:
        """初始化：确保表和字段就绪"""
        if self._initialized:
            return
        self._ensure_table()
        self._initialized = True
        logger.info("飞书多维表格初始化完成，table_id=%s", self.table_id)

    # ---------- 批量写入 ----------

    def batch_create_records(self, records: list[dict[str, Any]]) -> dict[str, Any]:
        """
        批量写入记录

        :param records: 记录列表，每条是 {"fields": {字段名: 值, ...}}
        :return: 飞书 API 返回的原始数据
        """
        if not records:
            return {"code": 0, "data": {"records": []}}
        self.init()
        path = (
            f"/bitable/v1/apps/{self.app_token}/tables/{self.table_id}/records/batch_create"
        )
        data = self._request("POST", path, json={"records": records})
        if data.get("code") != 0:
            raise FeishuBitableError(f"批量写入失败: {data.get('msg', data)}")
        return data

    # ---------- 弹幕写入辅助 ----------

    @staticmethod
    def danmaku_to_record(msg: dict[str, Any]) -> dict[str, Any]:
        """将弹幕消息 dict 转换为飞书记录格式"""
        fields: dict[str, Any] = {
            "弹幕ID": str(msg.get("id", "")),
            "时间": msg.get("time", ""),
            "类型": msg.get("type_name", ""),
            "用户昵称": msg.get("nickname", ""),
            "用户ID": msg.get("user_id", ""),
            "内容": msg.get("content", ""),
            "房间号": str(msg.get("room_id", "")),
        }
        gift = msg.get("gift")
        if gift:
            fields["礼物名称"] = gift.get("name", "")
            fields["礼物数量"] = gift.get("count", 0)
            fields["礼物价值"] = gift.get("price", 0)
        else:
            fields["礼物名称"] = ""
        return {"fields": fields}


class AsyncBatchWriter:
    """
    异步批量写入器：攒够 batch_size 条或超过 batch_interval 秒后写入飞书。
    线程安全，可在采集线程中调用 add()，由内部守护线程负责落盘。
    """

    def __init__(
        self,
        bitable: FeishuBitable,
        batch_size: int = 100,
        batch_interval: float = 5.0,
        max_retries: int = 3,
    ):
        self.bitable = bitable
        self.batch_size = batch_size
        self.batch_interval = batch_interval
        self.max_retries = max_retries

        self._buffer: list[dict[str, Any]] = []
        self._lock = threading.Lock()
        self._timer: threading.Timer | None = None
        self._stopped = False
        self._total_written = 0

    def start(self) -> None:
        """启动定时刷新"""
        self.bitable.init()
        self._schedule_flush()

    def add(self, record: dict[str, Any]) -> None:
        """添加一条记录到缓冲区"""
        with self._lock:
            self._buffer.append(record)
            should_flush = len(self._buffer) >= self.batch_size
        if should_flush:
            self.flush()

    def flush(self) -> None:
        """立即将缓冲区中的记录写入飞书"""
        with self._lock:
            if not self._buffer:
                return
            batch = self._buffer[:]
            self._buffer.clear()
        self._write_with_retry(batch)

    def _write_with_retry(self, batch: list[dict[str, Any]]) -> None:
        for attempt in range(1, self.max_retries + 1):
            try:
                self.bitable.batch_create_records(batch)
                self._total_written += len(batch)
                logger.info("已写入 %d 条记录（累计 %d）", len(batch), self._total_written)
                return
            except Exception as e:
                logger.warning("第 %d 次写入失败: %s", attempt, e)
                if attempt >= self.max_retries:
                    logger.error("写入彻底失败，丢弃 %d 条记录: %s", len(batch), e)
                    return
                time.sleep(1 * attempt)

    def _schedule_flush(self) -> None:
        if self._stopped:
            return
        self._timer = threading.Timer(self.batch_interval, self._timed_flush)
        self._timer.daemon = True
        self._timer.start()

    def _timed_flush(self) -> None:
        if self._stopped:
            return
        try:
            self.flush()
        except Exception as e:
            logger.error("定时刷新异常: %s", e)
        finally:
            self._schedule_flush()

    def stop(self) -> None:
        """停止并刷新剩余记录"""
        self._stopped = True
        if self._timer:
            self._timer.cancel()
        self.flush()
        logger.info("批量写入器已停止，累计写入 %d 条", self._total_written)

    @property
    def total_written(self) -> int:
        return self._total_written
