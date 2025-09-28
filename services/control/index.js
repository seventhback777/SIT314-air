const Pino = require('pino'); const log = Pino({ name: 'control' });
const express = require('express'); const app = express(); app.get('/health', (_,res)=>res.send('ok'));
const { randomUUID } = require('crypto');

const { connect } = require('../common/mongo');
const { connectMqtt } = require('../common/mqtt');
const cfg = require('../common/config');

function clamp(x,a,b){ return Math.max(a, Math.min(b, x)); }

// 将 Buffer / ArrayBuffer 等安全转成字符串
function toStr(b) {
  try {
    if (typeof b === 'string') return b;
    if (Buffer.isBuffer(b)) return b.toString('utf8');
    if (b instanceof ArrayBuffer) return Buffer.from(new Uint8Array(b)).toString('utf8');
    if (b && typeof b === 'object' && typeof b.byteLength === 'number') {
      return Buffer.from(b).toString('utf8');
    }
    return String(b);
  } catch (_) {
    return String(b);
  }
}

(async ()=>{
  const db = await connect();
  const events = db.collection(cfg.mongo.events);
  const commands = db.collection(cfg.mongo.commands);

  const mqtt = await connectMqtt();

  // -------- 共享订阅组名（可通过 .env 覆盖） --------
  const SENSOR_GROUP = process.env.SENSOR_SUB_GROUP || 'ctrlgrp';
  const ACK_GROUP    = process.env.ACK_SUB_GROUP    || 'ctrlack';
  const SENSOR_TOPIC = `$share/${SENSOR_GROUP}/building/+/room/+/sensor/env`;
  const ACK_TOPIC    = `$share/${ACK_GROUP}/ac_ack/+`;

  const pending = new Map(); // cmdId -> resolve()

  // ACK 订阅（共享订阅，避免多实例重复处理）
  mqtt.subscribe(ACK_TOPIC, 1, async (_topic, payload) => {
    try{
      const ack = JSON.parse(toStr(payload));
      await commands.updateOne(
        { cmdId: ack.cmdId },
        { $set: { status: ack.status || 'ACK', error: ack.error || null, deviceTs: ack.deviceTs ? new Date(ack.deviceTs) : new Date() } },
        { upsert: false }
      );
      const done = pending.get(ack.cmdId);
      if (done){ done(true); pending.delete(ack.cmdId); }
      log.info({ cmdId: ack.cmdId }, 'ack handled');
    }catch(e){
      log.warn({ err:e.message }, 'bad ack');
    }
  });

  // 传感订阅（共享订阅，天然负载均衡）
  mqtt.subscribe(SENSOR_TOPIC, 1, async (topic, payload)=>{
    try{
      const evt = JSON.parse(toStr(payload));
      log.info({ topic, evt }, 'event in');

      const now = new Date(evt.ts);
      const since = new Date(now.getTime() - 5*60*1000);
      const cursor = events.find({ roomId: evt.roomId, ts: { $gte: since, $lte: now } })
                           .project({ 'metrics.temp':1 }).sort({ ts: -1 }).limit(100);
      const arr = await cursor.toArray();
      const avg5 = arr.length ? arr.map(x => x.metrics.temp).reduce((a,b)=>a+b,0)/arr.length
                              : evt.metrics.temp;

      // 简单控制律
      const raw = cfg.control.k1*( (evt.metrics?.temp ?? avg5) - cfg.control.targetTemp )
                + cfg.control.k2*(evt.metrics?.occupancy || 0);
      let power = clamp(raw, cfg.control.pmin, cfg.control.pmax);
      if (Math.abs(power) < cfg.control.hyst) power = 0;

      const cmdId = 'cmd-' + randomUUID();
      const cmd = {
        cmdId, roomId: evt.roomId, traceId: evt.traceId, ts: new Date(),
        fromEventTs: new Date(evt.ts), algo: 'rule-v1', targetPower: +power.toFixed(3),
        status: 'PENDING', error: null
      };
      await commands.insertOne(cmd);

      // 下发控制（不带/带前导斜杠都发一次，避免主题前缀差异）
      const payloadStr = JSON.stringify(cmd);
      await mqtt.publish(`/ac_control/${evt.roomId}`, payloadStr, 1);
      await mqtt.publish(`ac_control/${evt.roomId}`,  payloadStr, 1);

      // 等 ACK（指数退避）
      let ok = false; let to = cfg.control.ackTimeoutMs;
      for (let i=0;i<cfg.control.ackMaxRetry;i++){
        ok = await new Promise(res=>{
          const timer = setTimeout(()=>res(false), to);
          pending.set(cmdId, (v)=>{ clearTimeout(timer); res(v); });
        });
        if (ok) break;
        await mqtt.publish(`/ac_control/${evt.roomId}`, payloadStr, 1);
        await mqtt.publish(`ac_control/${evt.roomId}`,  payloadStr, 1);
        to *= 2;
      }
      if (!ok) {
        await commands.updateOne({ cmdId }, { $set: { status: 'TIMEOUT', error: 'no-ack' } });
        log.warn({ cmdId }, 'ack timeout');
      }
    }catch(e){
      log.warn({ err:e.message }, 'bad evt');
    }
  });

  app.listen(3002, ()=>log.info({ SENSOR_TOPIC, ACK_TOPIC }, 'control up'));
})();






