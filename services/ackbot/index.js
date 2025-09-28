// services/ackbot/index.js
const Pino = require('pino');
const log = Pino({ name: 'ackbot' });

const { connectMqtt } = require('../common/mqtt');
const cfg = require('../common/config');

// 统一把 Buffer/ArrayBuffer/Uint8Array 转成 utf8 字符串
function toStr(b) {
  try {
    if (typeof b === 'string') return b;
    if (Buffer.isBuffer(b)) return b.toString('utf8');
    if (b instanceof ArrayBuffer) return Buffer.from(new Uint8Array(b)).toString('utf8');
    if (b && typeof b === 'object' && typeof b.byteLength === 'number') return Buffer.from(b).toString('utf8');
    return String(b);
  } catch (_) {
    return String(b);
  }
}

(async () => {
  const mqtt = await connectMqtt();

  // 轻量去重：避免重复 ACK（指数退避重发时可能收到相同 cmdId）
  const seen = new Set();
  const MAX_SEEN = 2000;

  mqtt.subscribe('ac_control/+', 1, async (topic, payload) => {
    try {
      const cmd = JSON.parse(toStr(payload));
      const { cmdId, roomId } = cmd || {};
      if (!cmdId || !roomId) {
        log.warn({ topic, cmd }, 'bad cmd missing id/room');
        return;
      }

      if (seen.has(cmdId)) {
        log.info({ topic, cmdId, roomId }, 'dup cmd ignored');
        return;
      }
      seen.add(cmdId);
      if (seen.size > MAX_SEEN) {
        // 简单清空（演示场景即可；生产可用 TTL/队列）
        seen.clear();
      }

      const ackTopic = `ac_ack/${roomId}`; // ★ 不带前导斜杠
      const ack = JSON.stringify({ cmdId, roomId, status: 'ACK' });

      await mqtt.publish(ackTopic, ack, 1);
      log.info({ roomId, cmdId, ackTopic }, 'ack sent');
    } catch (e) {
      log.warn({ err: e.message }, 'bad cmd payload');
    }
  });

  log.info('ackbot up');
})();




