# 技术实现说明

本文档详细说明抖音直播弹幕采集到飞书多维表格的技术实现方案。

## 整体架构

```
用户输入房间号
      │
      ▼
┌─────────────────┐     HTTP GET      ┌──────────────────┐
│ douyin_fetcher  │ ──────────────────▶│ live.douyin.com  │
│  .fetch_live_   │◀──── HTML + JSON ─│  /{room_id}      │
│  info()         │                   └──────────────────┘
└────────┬────────┘
         │ roomId, uniqueId
         ▼
┌─────────────────┐    subprocess      ┌──────────────────┐
│ compute_        │ ──────────────────▶│  Node.js         │
│ signature()     │◀─── X-Bogus ──────│  sign_runner.js  │
└────────┬────────┘                   │  + sign.js       │
         │                            └──────────────────┘
         ▼
┌─────────────────┐    WebSocket       ┌──────────────────┐
│ WebSocketApp    │ ◀═══二进制帧══════▶│ webcast100-ws    │
│ (websocket-     │   PushFrame/ACK    │ .douyin.com      │
│  client)        │                    └──────────────────┘
└────────┬────────┘
         │ bytes
         ▼
┌─────────────────┐   protobuf 解析    ┌──────────────────┐
│ _handle_frame() │ ──────────────────▶│ douyin_pb2       │
│ gzip 解压        │◀── Message 对象 ──│ (自动编译)        │
└────────┬────────┘                   └──────────────────┘
         │ DyMessage dict
         ▼
┌─────────────────┐   回调 on_message   ┌──────────────────┐
│ decode_message()│ ──────────────────▶│ main.py          │
└─────────────────┘                    │  → AsyncBatch    │
                                       │    Writer        │
                                       └────────┬─────────┘
                                                │ 批量
                                                ▼
                                       ┌──────────────────┐
                                       │ 飞书多维表格 API  │
                                       │ batch_create     │
                                       └──────────────────┘
```

## 核心技术点

### 1. 获取直播间真实信息

用户输入的房间号（如 `123456789`）是直播间展示 ID，实际 WebSocket 连接需要：
- `room_id`：直播间的真实数字 ID
- `user_unique_id`：用户唯一标识（用于鉴权）

获取方式：请求 `https://live.douyin.com/{room_id}`，解析返回 HTML 中的
`<script id="RENDER_DATA">` 标签（URL 编码的 JSON），提取这两个字段。

注意：首次请求会返回 `__ac_nonce` 等 Cookie，第二次带 Cookie 请求才能拿到
完整数据（`_parse_live_html` 中实现了两次请求的逻辑）。

### 2. WebSocket 签名 (X-Bogus)

抖音的 wss 连接需要 `signature` 参数（即 X-Bogus），这是逆向工程的核心。

签名流程（参考 dycast/src/core/signature.js）：
1. 构造签名字符串：
   ```
   live_id=1,aid=6383,version_code=180800,webcast_sdk_version=1.0.15,
   room_id={roomId},sub_room_id=,sub_channel_id=,did_rule=3,
   user_unique_id={uniqueId},device_platform=web,device_type=,ac=,identity=audience
   ```
2. 对该字符串计算 MD5 得到 `X-MS-STUB`
3. 通过位运算混淆生成 `X-Bogus`（dycast 中使用 `window.byted_acrawler.frontierSign`）

本项目用纯 JS 实现了 MD5 和 X-Bogus 混淆算法（`scripts/sign.js`），
通过 `subprocess` 调用 Node.js 执行，避免依赖浏览器环境。

**重要**：签名算法可能随抖音更新失效。失效时参考 sign.js 头部注释更新。

### 3. WebSocket 连接与数据流

连接地址：
```
wss://webcast100-ws-web-lq.douyin.com/webcast/im/push/v2/?app_name=douyin_web&...&signature={X-Bogus}
```

数据流（每条 ws 消息）：
```
bytes (二进制)
  → PushFrame (protobuf)        最外层帧
    → payload (gzip 压缩)
      → gzip.decompress()
        → Response (protobuf)
          → messagesList[] (Message 数组)
            → Message.payload (bytes, 具体消息体)
              → ChatMessage / GiftMessage / LikeMessage / ...
```

### 4. 心跳与 ACK 机制

- **心跳**：每 10 秒发送一个 `PushFrame(payloadType='hb')` 维持连接
- **ACK**：收到 `Response.needAck=True` 时，回送
  `PushFrame(payloadType='ack', logId=帧logId, payload=internalExt)`
  告知服务端已收到，否则服务端会重发

### 5. Protobuf 协议定义

完整的 proto 定义在 `proto/douyin.proto`，包含：
- 传输层：`PushFrame`、`Response`、`Message`
- 通用结构：`User`、`Image`、`GiftStruct`、`Text`
- 业务消息：`ChatMessage`、`GiftMessage`、`LikeMessage`、`MemberMessage`、
  `SocialMessage`、`RoomUserSeqMessage`、`ControlMessage`、`RoomStatsMessage`、
  `RoomRankMessage`、`EmojiChatMessage`

首次运行时通过 `grpc_tools.protoc` 自动编译为 `douyin_pb2.py`。

### 6. 飞书多维表格写入

使用飞书开放平台 REST API：
- 获取 `tenant_access_token`：`POST /auth/v3/tenant_access_token/internal`
- 自动建表：`POST /bitable/v1/apps/{app_token}/tables`
- 批量写入：`POST /bitable/v1/apps/{app_token}/tables/{table_id}/records/batch_create`

`AsyncBatchWriter` 实现了异步批量写入：
- 采集线程调用 `add()` 将记录放入缓冲区
- 攒够 `batch_size` 条或超时 `batch_interval` 秒后自动刷新
- 内置重试机制（3 次）
- 支持线程安全的并发添加

## 数据结构

每条弹幕解析后的统一格式（DyMessage）：

```python
{
    "id": "消息ID",
    "time": "2026-06-18 15:30:00",
    "type": "WebcastChatMessage",      # method 名
    "type_name": "聊天",                # 中文类型
    "room_id": "123456789",
    "nickname": "用户昵称",
    "user_id": "sec_uid",
    "content": "弹幕内容",
    "gift": {                           # 仅礼物弹幕
        "name": "礼物名",
        "count": 1,
        "price": 1
    }
}
```

## 已知限制

1. **签名失效**：X-Bogus 算法可能随抖音更新失效，需更新 sign.js
2. **礼物弹幕需登录**：未登录 Cookie 可能无法获取礼物消息
3. **风控**：高频连接/断开可能触发风控
4. **仅限直播中**：主播未开播时无法采集

## 参考项目

- [dycast](https://github.com/skmcj/dycast) - 抖音弹幕姬（TypeScript 前端实现）
- [DouyinLiveWebFetcher](https://gitcode.com/gh_mirrors/do/DouyinLiveWebFetcher) - Python 实现参考

## 飞书 API 参考

- [多维表格概述](https://open.feishu.cn/document/server-docs/docs/bitable-v1/overview)
- [新增记录](https://open.feishu.cn/document/server-docs/docs/bitable-v1/app-table-record/create)
- [批量新增记录](https://open.feishu.cn/document/server-docs/docs/bitable-v1/app-table-record/batch-create)
