# 抖音直播弹幕采集 → 飞书多维表格

> 输入抖音直播间房间号，通过 Edge 浏览器实时采集直播弹幕，自动批量保存到飞书多维表格。
> 采用 CDP 真实浏览器方案，稳定可靠，不受抖音协议变更影响。

## ✨ 功能特性

- 🎯 **只需房间号**：输入抖音直播间房间号即可开始采集
- 🌐 **真实浏览器采集**：通过 Edge CDP 读取页面 DOM 弹幕，不碰协议逆向
- 📊 **自动建表**：自动在飞书多维表格中创建数据表和字段，开箱即用
- ⚡ **批量异步写入**：攒批 + 定时刷新，高吞吐低延迟写入飞书
- ⏱️ **限时/持续采集**：支持指定时长或持续采集直到直播结束
- 🔄 **持久化登录**：首次登录后复用 cookie，后续无需重复操作

## 🏗️ 技术架构

```
抖音直播间 (live.douyin.com)
        │
        ▼
  ┌───────────────┐  CDP 远程调试   ┌──────────┐
  │  Edge 浏览器   │ ◀─────────────  │  采集器  │
  │ (真实窗口)     │  DOM 轮询       │ (Python) │
  └───────────────┘                 └────┬─────┘
                                         │ 弹幕数据 (dict)
                                         ▼
                                   ┌───────────────┐   REST API   ┌──────────────┐
                                   │  批量写入器    │ ───────────▶ │ 飞书多维表格  │
                                   └───────────────┘              └──────────────┘
```

## 📋 前置准备

### 1. 安装 Edge 浏览器
Windows 系统通常已自带 Microsoft Edge。确认路径：
```
C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe
```

### 2. 安装 Python 依赖
```bash
pip install -r requirements.txt
```

### 3. 飞书应用配置
1. 在[飞书开放平台](https://open.feishu.cn)创建自建应用
2. 开通权限：`bitable:app`（多维表格读写）
3. 创建一个多维表格，将应用添加为协作者（编辑权限）
4. 获取 App ID、App Secret、多维表格 App Token

## 🚀 使用方法

### 一键启动（推荐）
```bash
python scripts/main.py \
    --room-id 146348717135 \
    --feishu-app-id cli_xxx \
    --feishu-app-secret xxx \
    --feishu-app-token BASExxx \
    --duration 300
```

### 使用配置文件
```bash
cp config.example.yaml config.yaml
# 编辑 config.yaml 填入凭证
python scripts/main.py --config config.yaml
```

### 仅测试采集（不写飞书）
```bash
python scripts/test_cdp.py --room-id 146348717135 --duration 60
```

## 📖 运行流程

1. **启动浏览器**：自动打开 Edge 并导航到直播间
2. **首次验证**：若弹出验证码，请在浏览器中手动完成（后续复用 cookie）
3. **采集弹幕**：控制台实时打印弹幕，同步异步写入飞书
4. **停止统计**：到达时长或 Ctrl+C 后报告采集数量

## 📊 飞书表格字段

| 字段名 | 类型 | 说明 |
|--------|------|------|
| 弹幕ID | 多行文本 | DOM data-index |
| 时间 | 多行文本 | 采集时间 |
| 类型 | 单选 | 聊天 |
| 用户昵称 | 多行文本 | 发送者昵称 |
| 用户ID | 多行文本 | - |
| 内容 | 多行文本 | 弹幕内容 |
| 礼物名称 | 多行文本 | - |
| 礼物数量 | 数字 | - |
| 礼物价值 | 数字 | - |
| 房间号 | 多行文本 | 直播间房间号 |

## ⚠️ 注意事项

- **浏览器窗口需可见**：不能 headless 运行，会被抖音检测
- **首次需手动过验证码**：后续复用 `.edge_profile/` 中的 cookie
- **DOM 选择器可能随抖音改版失效**：修改 `scripts/cdp_collector.py` 中的 `EXTRACT_JS`
- **仅采集聊天弹幕**：DOM 方案目前只抓聊天文本，礼物/点赞等结构化数据需要额外适配
- **仅供学习交流**：请遵守抖音用户协议，不得用于违法违规用途

## 📁 项目结构

```
douyin-live-to-feishu/
├── scripts/
│   ├── main.py            # 主入口（采集 + 飞书写入）
│   ├── cdp_collector.py   # CDP 浏览器采集器（核心）
│   ├── test_cdp.py        # 采集测试脚本
│   ├── feishu_bitable.py  # 飞书多维表格写入器
│   ├── douyin_fetcher.py  # 旧 WebSocket 方案（已废弃，保留备用）
│   ├── sign.js            # 旧签名算法（已废弃）
│   └── sign_runner.js     # 旧签名执行桥（已废弃）
├── proto/douyin.proto     # 旧 protobuf 定义（备用）
├── config.example.yaml    # 配置示例
├── requirements.txt
└── SKILL.md               # WorkBuddy Skill 定义
```

## 📝 技术演进

| 版本 | 方案 | 状态 |
|------|------|------|
| v1 | WebSocket + Protobuf + Node.js 签名 | ❌ 已失效（抖音协议变更） |
| v2 | Edge CDP + 真实签名 | ❌ WS 连接被拒 |
| **v3** | **CDP + DOM 监听（当前）** | **✅ 可用** |

## 📄 License

MIT
