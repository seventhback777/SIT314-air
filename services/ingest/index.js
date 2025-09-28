const Pino = require('pino'); const log = Pino({ name: 'ingest' });
const express = require('express'); const app = express(); app.get('/health', (_,res)=>res.send('ok'));
const { SQSClient, SendMessageCommand } = require('@aws-sdk/client-sqs');
const { connectMqtt } = require('../common/mqtt');
const cfg = require('../common/config');

(async ()=>{
  const mqtt = await connectMqtt();

  // 关键：SQS 指向 Localstack（或你配置的自定义端点）
  const sqs = new SQSClient({
    region: cfg.region,
    endpoint: cfg.sqsEndpoint || process.env.SQS_ENDPOINT // eg: http://localstack:4566
  });

  let sent = 0;
  mqtt.subscribe('building/+/room/+/sensor/env', 1, async (_topic, payload)=>{
    try{
      const evt = JSON.parse(typeof payload === 'string' ? payload : Buffer.from(payload).toString('utf8'));
      if (!evt.roomId || !evt.ts || !evt.metrics || !evt.traceId) return;

      await sqs.send(new SendMessageCommand({
        QueueUrl: cfg.sqsUrl, // eg: http://localstack:4566/000000000000/iot-ac-queue
        MessageBody: JSON.stringify(evt),
        MessageAttributes: {
          traceId: { DataType: 'String', StringValue: evt.traceId },
          roomId:  { DataType: 'String', StringValue: evt.roomId }
        }
      }));
      sent++;
      if (sent % 100 === 0) log.info({ sent }, 'ingest -> SQS sent');
    }catch(e){
      log.warn({ err:e?.message }, 'drop bad msg');
    }
  });

  app.listen(3000, ()=>log.info('ingest up'));
})();




