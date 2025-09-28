// services/simulator/index.js
const Pino = require('pino');
const log = Pino({ name: 'simulator' });

const { randomUUID } = require('crypto');
const { connectMqtt } = require('../common/mqtt');
const cfg = require('../common/config');

// 安全把 payload 转成字符串
function toStr(b) {
  try {
    if (typeof b === 'string') return b;
    if (Buffer.isBuffer(b)) return b.toString('utf8');
    if (b instanceof ArrayBuffer) return Buffer.from(new Uint8Array(b)).toString('utf8');
    if (b && typeof b === 'object' && typeof b.byteLength === 'number') {
      return Buffer.from(b).toString('utf8');
    }
    return String(b);
  } catch { return String(b); }
}

// 生成 500 个房间：B1..B5 × R001..R100
function genRooms() {
  const rooms = [];
  for (let b = 1; b <= 5; b++) {
    for (let r = 1; r <= 100; r++) {
      rooms.push(`B${b}-R${String(r).padStart(3, '0')}`);
    }
  }
  return rooms;
}

// 简单环境模型
function genMetrics(roomId, base = 24) {
  // 不同房间有细微偏移
  const seed = roomId.split('').reduce((a, c) => a + c.charCodeAt(0), 0) % 10;
  const occ = Math.random() < 0.5 ? 0 : 1;
  const temp = base + (occ ? 0.8 : -0.4) + (Math.random() - 0.5) * 0.6 + seed * 0.02;
  const hum = 45 + (Math.random() - 0.5) * 6;
  return { temp: +temp.toFixed(2), hum: +hum.toFixed(2), occupancy: occ };
}

(async () => {
  // 连接 IoT Core
  const mqtt = await connectMqtt();
  log.info('simulator up');

  // ========== 自动 ACK：订阅控制指令，回 ac_ack/<roomId> ==========
  mqtt.subscribe('ac_control/+', 1, async (topic, payload) => {
    try {
      const msg = JSON.parse(toStr(payload));
      // 主题 ac_control/<roomId>
      const parts = topic.split('/');
      const roomId = parts[1];
      const ack = { cmdId: msg.cmdId, status: 'ACK' };
      await mqtt.publish(`ac_ack/${roomId}`, JSON.stringify(ack), 1);
      // 如需“已执行完成”语义，可以再补一条 DONE（可选）
      // await mqtt.publish(`ac_ack/${roomId}`, JSON.stringify({ cmdId: msg.cmdId, status: 'DONE' }), 1);
    } catch (e) {
      log.warn({ err: e.message }, 'bad control msg');
    }
  });

  // ========== 上行模拟：三段式负载（稳态→高峰→低峰，循环） ==========
  const ROOMS = genRooms();
  let i = 0;

  const RPS_STEADY = Number(process.env.TARGET_RPS || 100);
  const RPS_PEAK   = Number(process.env.PEAK_RPS   || process.env.MAX_RPS || 220);
  const RPS_LOW    = Number(process.env.LOW_RPS    || 40);
  const JITTER_MS  = Number(process.env.JITTER_MS  || 200);

  // 每段持续秒数（可按需求调整）
  const PHASES = [
    { sec: 120, rps: RPS_STEADY }, // 2 分钟稳态
    { sec: 180, rps: RPS_PEAK   }, // 3 分钟高峰
    { sec: 360, rps: RPS_LOW    }, // 6 分钟低峰
  ];

  let phaseIdx = 0;
  let phaseEnd = Date.now() + PHASES[0].sec * 1000;

  // 打点统计
  let sent = 0;
  setInterval(() => {
    log.info({ phase: phaseIdx, rps: PHASES[phaseIdx].rps, sentLast5s: sent });
    sent = 0;
  }, 5000);

  async function sendOne() {
    const roomId = ROOMS[i % ROOMS.length];
    i++;
    const metrics = genMetrics(roomId);
    const now = Date.now();
    const ts = new Date(now - Math.floor(Math.random() * JITTER_MS)).toISOString();

    const evt = {
      roomId,
      ts,
      metrics,
      traceId: 'sim-' + randomUUID()
    };

    await mqtt.publish(`building/${roomId.split('-')[0]}/room/${roomId.split('-')[1]}/sensor/env`, JSON.stringify(evt), 1);
    sent++;
  }

  async function loop() {
    const now = Date.now();
    if (now > phaseEnd) {
      phaseIdx = (phaseIdx + 1) % PHASES.length;
      phaseEnd = now + PHASES[phaseIdx].sec * 1000;
      log.info({ phase: phaseIdx, rps: PHASES[phaseIdx].rps }, 'phase switched');
    }

    const rps = PHASES[phaseIdx].rps;
    const intervalMs = Math.max(1, Math.floor(1000 / Math.max(1, rps)));

    // 以“每 tick 发 1 条”的方式逼近目标 RPS
    await sendOne();
    setTimeout(loop, intervalMs);
  }

  loop();
})();



