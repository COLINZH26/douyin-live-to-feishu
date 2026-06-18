# 抖音直播弹幕采集 → 飞书多维表格

> 输入抖音直播间房间号，实时采集直播弹幕（聊天/礼物/点赞/进入/关注等），自动批量保存到飞书多维表格。
> 基于 WebSocket + Protobuf 协议，技术方案参考 [dycast](https://github.com/skmcj/dycast)。

## ✨ 功能特性

- 🎯 **只需房间号**：输入抖音直播间房间号即可开始采集，无需登录
- 📡 **全类型弹幕**：支持聊天、礼物、点赞、进入、关注、观众统计等多种消息
- 📊 **自动建表**：自动在飞书多维表格中创建数据表和字段，开箱即用
- ⚡ **批量异步写入**：攒批 + 定时刷新，高吞吐低延迟写入飞书
- 🔌 **类型过滤**：可按需只采集特定类型的弹幕
- ⏱️ **限时/持续采集**：支持指定时长或持续采集直到直播结束

## 🏗️ 技术架构

```
抖音直播间 (WebSocket + Protobuf)
        │
        ▼
  ┌───────────┐    Node.js     ┌──────────┐
  │  采集器   │ ──sign.js───▶  │ 签名计算 │
  │ (Python)  │ ◀──────────    └──────────┘
  └─────┬─────┘
        │ 弹幕数据 (dict)
        ▼
  ┌───────────┐   REST API    ┌──────────────┐
  │ 批量写入器 │ ────────────▶ │ 飞书多维表格  │
  └───────────┘                └──────────────┘
```

**核心技术栈：**
- **弹幕采集**：`websocket-client` + `protobuf`（WebSocket 长连接 + Protobuf 二进制解析）
- **签名计算**：Node.js 执行纯 JS 实现的 X-Bogus 算法
- **飞书写入**：`requests` 调用飞书开放平台 REST API
- **自动建表**：支持自动创建数据表和字段，无需手动建表

## 📦 安装

### 环境要求

- Python 3.9+
- Node.js 18+（用于签名计算）

### 安装依赖

```bash
git clone https://github.com/<your-username>/douyin-live-to-feishu.git
cd douyin-live-to-feishu
pip install -r requirements.txt
```

## 🔧 飞书配置

### 1. 创建飞书应用

1. 访问 [飞书开放平台](https://open.feishu.cn)，创建「自建应用」
2. 获取 **App ID** 和 **App Secret**
3. 在「权限管理」中开通：`bitable:app`（多维表格读写权限）
4. 发布应用版本并等待审核通过

### 2. 准备多维表格

1. 在飞书中新建一个多维表格
2. 从表格 URL 获取 **App Token**：`https://xxx.feishu.cn/base/BASExxx` → `BASExxx`
3. 将第 1 步创建的应用添加为该多维表格的协作者（需编辑权限）
4. **Table ID 可留空**，程序会自动创建数据表

## 🚀 使用方法

### 命令行参数

```bash
python scripts/main.py \
    --room-id 123456789 \
    --feishu-app-id cli_xxxxxxxxxxxx \
    --feishu-app-secret xxxxxxxxxxxxxxxx \
    --feishu-app-token BASExxxxxxxxxxxx \
    --feishu-table-id tblxxxxxxxx \
    --duration 300 \
    --msg-types chat,gift,like,member,social
```

### 配置文件

```bash
cp config.example.yaml config.yaml
# 编辑 config.yaml 填入你的配置
python scripts/main.py --config config.yaml
```

配置文件示例：

```yaml
room_id: "123456789"
duration: 0
msg_types:
  - chat
  - gift
  - like
feishu_app_id: "cli_xxxxxxxxxxxx"
feishu_app_secret: "xxxxxxxxxxxxxxxxxxxxxxxx"
feishu_app_token: "BASExxxxxxxxxxxx"
feishu_table_id: "tblxxxxxxxx"
batch_interval: 5
batch_size: 100
```

### 参数说明

| 参数 | 必填 | 默认值 | 说明 |
|------|:----:|--------|------|
| `--room-id` | ✅ | - | 抖音直播间房间号 |
| `--feishu-app-id` | ✅ | - | 飞书应用 App ID |
| `--feishu-app-secret` | ✅ | - | 飞书应用 App Secret |
| `--feishu-app-token` | ✅ | - | 多维表格 App Token |
| `--feishu-table-id` | ❌ | 自动创建 | 数据表 ID |
| `--feishu-table-name` | ❌ | 抖音弹幕记录 | 数据表名称 |
| `--duration` | ❌ | 0 | 采集时长(秒)，0=持续 |
| `--msg-types` | ❌ | 全部 | 弹幕类型过滤 |
| `--batch-size` | ❌ | 100 | 每批写入飞书条数 |
| `--batch-interval` | ❌ | 5 | 写入间隔(秒) |

**弹幕类型**：`chat`(聊天) `gift`(礼物) `like`(点赞) `member`(进入) `social`(关注) `room_user_seq`(观众统计) `room_stats`(房间统计) `control`(控制) `emoji_chat`(表情)

## 📊 数据表字段

自动创建的数据表包含以下字段：

| 字段名 | 类型 | 说明 |
|--------|------|------|
| 弹幕ID | 多行文本 | 消息唯一标识 |
| 时间 | 多行文本 | 采集时间 |
| 类型 | 单选 | 聊天/礼物/点赞/进入/关注/统计/表情/控制 |
| 用户昵称 | 多行文本 | 发送者昵称 |
| 用户ID | 多行文本 | 发送者 sec_uid |
| 内容 | 多行文本 | 弹幕文本 |
| 礼物名称 | 多行文本 | 礼物弹幕时有值 |
| 礼物数量 | 数字 | 礼物弹幕时有值 |
| 礼物价值 | 数字 | 抖音币价值 |
| 房间号 | 多行文本 | 直播间房间号 |

## 📁 项目结构

```
douyin-live-to-feishu/
├── SKILL.md                    # WorkBuddy SKILL 技能文档
├── README.md                   # 项目说明
├── requirements.txt            # Python 依赖
├── config.example.yaml         # 配置文件示例
├── .gitignore
├── scripts/
│   ├── main.py                 # 主入口：串联采集与写入
│   ├── douyin_fetcher.py       # 抖音弹幕采集器（WebSocket + Protobuf）
│   ├── feishu_bitable.py       # 飞书多维表格写入器（REST API）
│   ├── sign.js                 # X-Bogus 签名算法（纯 JS 实现）
│   └── sign_runner.js          # Node.js 签名执行器（Python 调用入口）
├── proto/
│   └── douyin.proto            # 抖音弹幕 Protobuf 协议定义
└── references/
    └── tech_notes.md           # 技术实现详细说明
```

## 🔬 技术原理

### 数据流

```
WebSocket 二进制帧
  → PushFrame (protobuf)           最外层帧
    → payload (gzip 压缩)
      → gzip.decompress()
        → Response (protobuf)
          → messagesList[]          消息列表
            → Message.payload       具体消息体二进制
              → ChatMessage / GiftMessage / ...
```

### 关键步骤

1. **获取直播间信息**：请求 `live.douyin.com/{room_id}`，解析 HTML 中的 `RENDER_DATA` 获取真实 `roomId` 和 `user_unique_id`
2. **计算签名**：构造签名字符串 → MD5 → 位运算混淆 → X-Bogus
3. **建立 WebSocket**：连接 `webcast100-ws-web-lq.douyin.com`，定时发送心跳帧
4. **解析弹幕**：protobuf 解码 + gzip 解压 + 按消息类型分发
5. **写入飞书**：异步批量调用 `batch_create` API

详细技术说明见 [references/tech_notes.md](references/tech_notes.md)。

## ⚠️ 注意事项

1. **签名算法时效性**：X-Bogus 算法可能随抖音更新失效。失效表现：连接秒断、收不到弹幕。需更新 `scripts/sign.js`（更新方法见文件头部注释）。

2. **直播间状态**：仅当主播正在直播时才能接收到弹幕。

3. **登录 Cookie**：礼物弹幕可能需要登录 Cookie 才能获取。

4. **风控风险**：频繁连接/断开可能触发抖音风控，建议单次采集时长不要太短。

## 📝 免责声明

本项目仅供学习交流使用，请遵守抖音相关用户协议，不得用于任何违法违规用途。使用者自行承担一切风险和责任。

## 🙏 致谢

- [dycast](https://github.com/skmcj/dycast) - 抖音弹幕姬，本项目的技术方案参考来源
- [DouyinLiveWebFetcher](https://gitcode.com/gh_mirrors/do/DouyinLiveWebFetcher) - Python 实现参考

## 📄 License

MIT License
