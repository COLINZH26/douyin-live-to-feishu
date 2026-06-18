---
name: douyin-live-to-feishu
description: >-
  抖音直播间弹幕实时采集并保存到飞书多维表格的工具。用户输入抖音直播间房间号，
  工具会自动连接直播间 WebSocket、解析 protobuf 弹幕数据（聊天/礼物/点赞/进入/关注等），
  并将弹幕批量写入指定的飞书多维表格。适用于直播弹幕归档、直播互动数据分析、
  直播带货话术复盘等场景。当用户提到"采集抖音弹幕"、"抖音直播弹幕保存到飞书"、
  "douyin danmaku to feishu"、"直播弹幕抓取"等需求时使用此技能。
  技术参考: https://github.com/skmcj/dycast
agent_created: true
---

# 抖音直播弹幕采集 → 飞书多维表格

## 功能概述

输入抖音直播间房间号，实时采集直播间弹幕（聊天、礼物、点赞、进入、关注等），
并自动批量写入飞书多维表格。采集过程在后台运行，弹幕实时落盘到飞书。

## 触发条件

用户提及以下意图时触发：
- "采集/抓取/获取抖音直播间弹幕"
- "抖音弹幕保存到飞书"
- "douyin danmaku / live chat to feishu"
- "直播弹幕归档/记录/分析"

## 前置准备

运行前必须确认用户已具备以下信息（缺一不可）：

1. **抖音直播间房间号**
   - 从直播间分享链接获取，如 `https://live.douyin.com/123456789` 中的 `123456789`

2. **飞书应用凭证**（在飞书开放平台 https://open.feishu.cn 创建自建应用）：
   - App ID (`cli_xxx`)
   - App Secret
   - 应用需开通权限：`bitable:app`（多维表格读写）

3. **飞书多维表格信息**：
   - App Token（多维表格 URL 中 `/base/` 后的部分，如 `BASExxx`）
   - Table ID（可留空，工具会自动创建名为"抖音弹幕记录"的数据表）
   - **重要**：需将飞书应用添加为该多维表格文档的协作者并授予编辑权限

## 工作流程

### 1. 确认配置

向用户收集房间号和飞书凭证。若用户已有配置文件 `config.yaml`，直接使用。
否则通过命令行参数传入。提示用户在飞书开放平台完成应用授权。

### 2. 安装依赖

首次运行需安装 Python 依赖。在项目目录下执行：

```bash
cd <项目根目录>
pip install -r requirements.txt
```

依赖：requests、websocket-client、protobuf、grpcio-tools、PyYAML。
还需 Node.js（用于执行签名脚本 scripts/sign.js）。

### 3. 运行采集

```bash
python scripts/main.py \
    --room-id <房间号> \
    --feishu-app-id <App ID> \
    --feishu-app-secret <App Secret> \
    --feishu-app-token <多维表格 App Token> \
    --feishu-table-id <数据表 ID，可省略自动创建> \
    --duration 300 \
    --msg-types chat,gift,like,member,social
```

或使用配置文件：

```bash
cp config.example.yaml config.yaml
# 编辑 config.yaml 填入凭证
python scripts/main.py --config config.yaml
```

### 4. 监控与反馈

采集启动后，控制台会实时打印收到的弹幕。WorkBuddy 应：
- 将采集任务放到后台运行（`run_in_background`）
- 定期向用户汇报已采集的弹幕数量和类型分布
- 采集结束或用户要求停止时，报告飞书表格中的总记录数
- 给出飞书多维表格的访问链接（`https://feishu.cn/base/<app_token>`）

## 参数说明

| 参数 | 必填 | 说明 |
|------|------|------|
| `--room-id` | 是 | 抖音直播间房间号 |
| `--feishu-app-id` | 是 | 飞书应用 App ID |
| `--feishu-app-secret` | 是 | 飞书应用 App Secret |
| `--feishu-app-token` | 是 | 多维表格 App Token |
| `--feishu-table-id` | 否 | 数据表 ID，留空自动创建 |
| `--feishu-table-name` | 否 | 数据表名称，默认"抖音弹幕记录" |
| `--duration` | 否 | 采集时长(秒)，0=持续到直播结束 |
| `--msg-types` | 否 | 弹幕类型过滤，逗号分隔 |
| `--batch-size` | 否 | 飞书每批写入条数，默认 100 |
| `--batch-interval` | 否 | 飞书写入间隔(秒)，默认 5 |

弹幕类型可选值：`chat`(聊天) `gift`(礼物) `like`(点赞) `member`(进入) `social`(关注) `room_user_seq`(观众统计) `room_stats`(房间统计) `control`(控制) `emoji_chat`(表情)

## 飞书表格字段说明

工具自动创建的数据表包含以下字段：

| 字段名 | 类型 | 说明 |
|--------|------|------|
| 弹幕ID | 多行文本 | 消息唯一标识 |
| 时间 | 多行文本 | 采集时间 |
| 类型 | 单选 | 聊天/礼物/点赞/进入/关注/统计/表情/控制 |
| 用户昵称 | 多行文本 | 发送者昵称 |
| 用户ID | 多行文本 | 发送者 sec_uid |
| 内容 | 多行文本 | 弹幕文本内容 |
| 礼物名称 | 多行文本 | 礼物弹幕时有值 |
| 礼物数量 | 数字 | 礼物弹幕时有值 |
| 礼物价值 | 数字 | 抖音币价值 |
| 房间号 | 多行文本 | 直播间房间号 |

## 注意事项与限制

1. **签名算法时效性**：抖音的 WebSocket 签名算法 (X-Bogus) 可能随版本更新失效。
   失效表现：连接秒断、收不到弹幕。此时需更新 `scripts/sign.js`。
   更新方法见该文件头部注释。

2. **直播间状态**：仅当主播正在直播时才能接收到弹幕。
   主播未开播时连接会立即关闭。

3. **登录 Cookie**：礼物弹幕可能需要登录 Cookie 才能获取（未登录可获取聊天、点赞等）。
   如需采集礼物弹幕，可能需要在请求中加入登录后的 Cookie。

4. **风控风险**：频繁连接/断开可能触发抖音风控。建议单次采集时长不要太短。

5. **免责声明**：本工具仅供学习交流使用，请遵守抖音相关用户协议，
   不得用于任何违法违规用途。

## 技术实现要点

- **弹幕采集**：WebSocket + protobuf 协议，参考 dycast 项目
  - 请求 `live.douyin.com/{room_id}` 解析真实 roomId 和 user_unique_id
  - 通过 Node.js 执行 `sign.js` 计算 X-Bogus 签名
  - 建立 wss 连接，接收二进制 PushFrame → gzip 解压 → Response → Messages
- **protobuf 解析**：proto 定义在 `proto/douyin.proto`，首次运行自动编译
- **飞书写入**：REST API 批量创建记录，支持自动建表建字段，异步批量写入
- 完整技术文档见 `references/tech_notes.md`
