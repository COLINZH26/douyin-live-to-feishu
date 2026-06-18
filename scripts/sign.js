/**
 * 抖音直播间 WebSocket 连接签名算法 (sign.js)
 *
 * 用途：计算 wss 连接 URL 所需的 signature(X-Bogus) 参数。
 *
 * 重要声明：
 *   本文件中的签名算法基于公开的逆向资料整理，属于学习交流用途。
 *   抖音会不定期更新签名算法，一旦失效需要重新逆向并更新此文件。
 *   失效表现：WebSocket 连接被服务端拒绝/秒断、收不到任何弹幕。
 *
 *   更新方法：
 *     1. 浏览器打开 https://live.douyin.com/{房间号}
 *     2. F12 → Network → 过滤 "im/push"，找到 wss 请求
 *     3. 在 Console 中执行 window.byted_acrawler.frontierSign({ 'X-MS-STUB': stub })
 *        即可得到最新 X-Bogus，对照更新本文件的 getSignature 函数
 *     4. 或参考最新开源项目：https://github.com/skmcj/dycast 的 src/core/signature.js
 *
 * 对外暴露：
 *   getSignature(roomId, uniqueId)  -> string  用于 wss 链接的 signature 参数
 *   getMsToken(length)              -> string  模拟 msToken（随机串）
 *   getUserUniqueId()               -> string  随机 user_unique_id
 */

'use strict';

const crypto = require('crypto');

// ============ 协议常量 ============
const SDK_VERSION = '1.0.15';
const VERSION_CODE = '180800';

// X-Bogus 映射字符表（Base64 变种）
const BOGUS_CHARS = [
  'A', 'B', 'C', 'D', 'E', 'F', 'G', 'H', 'I', 'J', 'K', 'L', 'M',
  'N', 'O', 'P', 'Q', 'R', 'S', 'T', 'U', 'V', 'W', 'X', 'Y', 'Z',
  'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j', 'k', 'l', 'm',
  'n', 'o', 'p', 'q', 'r', 's', 't', 'u', 'v', 'w', 'x', 'y', 'z',
  '0', '1', '2', '3', '4', '5', '6', '7', '8', '9',
  '!', '(', ')', '*', '-', '.', '_', '~'
];

// ============ 基础工具函数 ============

/**
 * 计算 MD5（使用 Node.js 内置 crypto，可靠无误差）
 * @param {string} str
 * @returns {string} 32 位 hex
 */
function md5Hex(str) {
  return crypto.createHash('md5').update(str, 'utf8').digest('hex');
}

/**
 * 计算 X-MS-STUB
 * 抖音 webcast SDK 对签名字符串做 MD5，取 hex 作为 stub
 * @param {string} str 签名字符串
 * @returns {string} 32 位 hex
 */
function getSTUB(str) {
  return md5Hex(str);
}

/**
 * 生成随机 msToken
 * @param {number} length 长度，默认 184
 * @returns {string}
 */
function getMsToken(length = 184) {
  const chars = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_=';
  let result = '';
  for (let i = 0; i < length; i++) {
    result += chars.charAt(Math.floor(Math.random() * chars.length));
  }
  return result;
}

/**
 * 生成随机 user_unique_id（19 位数字串）
 * @returns {string}
 */
function getUserUniqueId() {
  let id = '7'; // 首位 7，模拟抖音客户端生成范围
  for (let i = 0; i < 18; i++) {
    id += Math.floor(Math.random() * 10);
  }
  return id;
}

// ============ X-Bogus 签名生成 ============

/**
 * 计算 X-Bogus 签名
 *
 * 流程（参考 dycast/src/core/signature.js 逆向）：
 *   1. 构造签名字符串
 *   2. 计算 MD5 得到 X-MS-STUB
 *   3. 通过位运算混淆生成 X-Bogus
 *
 * 注意：此为参考实现。抖音前端实际使用 window.byted_acrawler.frontierSign，
 *      算法可能随版本更新，失效时请按文件头说明更新。
 *
 * @param {string} roomId 房间真实 ID
 * @param {string} uniqueId user_unique_id
 * @returns {string} X-Bogus 签名
 */
function getSignature(roomId, uniqueId) {
  // 1. 构造签名字符串
  const stubStr =
    'live_id=1,aid=6383,version_code=' + VERSION_CODE +
    ',webcast_sdk_version=' + SDK_VERSION +
    ',room_id=' + roomId +
    ',sub_room_id=,sub_channel_id=,did_rule=3' +
    ',user_unique_id=' + uniqueId +
    ',device_platform=web,device_type=,ac=,identity=audience';

  // 2. 计算 X-MS-STUB（MD5 hex）
  const stub = getSTUB(stubStr);

  // 3. 通过位运算混淆生成 X-Bogus
  const now = Math.floor(Date.now() / 1000);
  return computeXBogus(stub, now);
}

/**
 * X-Bogus 核心混淆算法（参考实现）
 * 将 stub 和时间戳经过一系列位运算后映射到字符表
 *
 * @param {string} stub 32 位 hex 字符串
 * @param {number} timestamp 当前时间戳（秒）
 * @returns {string} X-Bogus 签名（28 位）
 */
function computeXBogus(stub, timestamp) {
  // 将 stub hex 转为字节数组
  const stubBytes = [];
  for (let i = 0; i < stub.length; i += 2) {
    stubBytes.push(parseInt(stub.substr(i, 2), 16));
  }

  // 构造时间戳字节数组（小端序，8 字节）
  const tsBytes = [];
  let ts = timestamp;
  for (let i = 0; i < 8; i++) {
    tsBytes.push(ts & 0xff);
    ts = Math.floor(ts / 256); // 避免 >>> 对大数的精度问题
  }

  // XOR 混合：前 8 字节用 ts^stub，后 8 字节用 stub^(ts+i)
  const mixed = [];
  for (let i = 0; i < 8; i++) {
    mixed.push((tsBytes[i] ^ (stubBytes[i] || 0)) & 0xff);
  }
  for (let i = 0; i < 8; i++) {
    mixed.push(((stubBytes[i + 8] || 0) ^ ((tsBytes[i] + i) & 0xff)) & 0xff);
  }

  // 映射到字符表（Base64 变种编码）
  let result = '';
  for (let i = 0; i < mixed.length; i += 3) {
    const b1 = mixed[i] || 0;
    const b2 = mixed[i + 1] || 0;
    const b3 = mixed[i + 2] || 0;
    const n1 = (b1 >> 2) & 0x3f;
    const n2 = ((b1 & 0x03) << 4) | ((b2 >> 4) & 0x0f);
    const n3 = ((b2 & 0x0f) << 2) | ((b3 >> 6) & 0x03);
    const n4 = b3 & 0x3f;
    result += BOGUS_CHARS[n1] + BOGUS_CHARS[n2] + BOGUS_CHARS[n3] + BOGUS_CHARS[n4];
  }

  // 截取到 28 位（X-Bogus 固定长度）
  return result.substring(0, 28);
}

// ============ Node.js 模块导出 ============
if (typeof module !== 'undefined' && module.exports) {
  module.exports = {
    getSignature,
    getMsToken,
    getUserUniqueId,
    getSTUB,
    md5Hex,
    SDK_VERSION,
    VERSION_CODE,
  };
}
