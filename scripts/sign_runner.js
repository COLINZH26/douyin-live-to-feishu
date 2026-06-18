/**
 * Node.js 签名执行器 (sign_runner.js)
 *
 * 用途：作为 Python 与 sign.js 之间的桥梁。
 *      Python 通过 subprocess 调用 Node 执行此文件，传入参数，拿到签名结果。
 *
 * 用法：
 *   node sign_runner.js signature <roomId> <uniqueId>
 *     => 输出 X-Bogus 签名字符串
 *   node sign_runner.js mstoken <length>
 *     => 输出随机 msToken
 *   node sign_runner.js uniqueid
 *     => 输出随机 user_unique_id
 *
 * 输出约定：成功时第一行输出 JSON 结果；失败时输出 "ERROR: <message>" 并以非 0 退出。
 */

'use strict';

const sign = require('./sign');

function main() {
  const args = process.argv.slice(2);
  const action = args[0];

  try {
    if (action === 'signature') {
      const roomId = args[1];
      const uniqueId = args[2];
      if (!roomId || !uniqueId) {
        throw new Error('缺少参数：signature 需要 <roomId> <uniqueId>');
      }
      const sig = sign.getSignature(roomId, uniqueId);
      console.log(JSON.stringify({ signature: sig }));
    } else if (action === 'mstoken') {
      const length = parseInt(args[1], 10) || 184;
      const token = sign.getMsToken(length);
      console.log(JSON.stringify({ msToken: token }));
    } else if (action === 'uniqueid') {
      const uid = sign.getUserUniqueId();
      console.log(JSON.stringify({ userUniqueId: uid }));
    } else {
      throw new Error('未知操作：' + action + '，支持 signature / mstoken / uniqueid');
    }
  } catch (err) {
    console.error('ERROR: ' + err.message);
    process.exit(1);
  }
}

main();
