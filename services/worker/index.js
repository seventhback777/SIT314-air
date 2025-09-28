// services/worker/index.js
const Pino = require('pino');
const log = Pino({ name: 'worker' });
const express = require('express');
const app = express();
app.get('/health', (_, res) => res.send('ok'));

const {
  SQSClient,
  ReceiveMessageCommand,
  DeleteMessageCommand
} = require('@aws-sdk/client-sqs');

const { connect } = require('../common/mongo');
const cfg = require('../common/config');

// 区分多实例的标识（日志里能看出来谁消费了哪条）
const WORKER_ID = process.env.WORKER_ID
  || process.env.HOSTNAME
  || `w-${Math.random().toString(16).slice(2, 8)}`;

// 允许**不改 config.js**，直接从环境变量读取 SQS 配置
const SQS_ENDPOINT = process.env.SQS_ENDPOINT || cfg.sqsEndpoint || null;
const QUEUE_URL    = process.env.SQS_QUEUE_URL || cfg.sqsUrl;

function dayUTC(d){ return new Date(Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate())); }

(async () => {
  // --- SQS Client ---
  const sqsConfig = {
    region: cfg.region || process.env.AWS_REGION || process.env.AWS_DEFAULT_REGION || 'us-east-1',
    ...(SQS_ENDPOINT ? { endpoint: SQS_ENDPOINT } : {})
  };
  const sqs = new SQSClient(sqsConfig);

  // --- Mongo ---
  const db = await connect();
  const events = db.collection(cfg.mongo.events);

  log.info({ WORKER_ID, queueUrl: QUEUE_URL, endpoint: sqsConfig.endpoint || 'sdk-default' }, 'worker up');

  async function handleOne(m) {
    const traceId = (m.MessageAttributes?.traceId?.StringValue) || 'na';
    const body = JSON.parse(m.Body);               // SQS 消息体
    const ts = new Date(body.ts);
    const doc = { ...body, ts, day: dayUTC(ts) };

    // 幂等：以 traceId 唯一
    await events.updateOne(
      { traceId: doc.traceId },
      { $setOnInsert: doc },
      { upsert: true }
    );

    log.info(
      { WORKER_ID, traceId, roomId: doc.roomId, ts: doc.ts.toISOString(), msgId: m.MessageId },
      'consumed'
    );
  }

  async function poll() {
    try {
      const resp = await sqs.send(new ReceiveMessageCommand({
        QueueUrl: QUEUE_URL,
        MaxNumberOfMessages: 10,
        WaitTimeSeconds: 20,        // 长轮询
        VisibilityTimeout: 30,      // 处理窗口
        MessageAttributeNames: ['All']
      }));

      const msgs = resp.Messages || [];
      if (msgs.length === 0) {
        // 可改为 log.debug 以减少噪声
      } else {
        for (const m of msgs) {
          try { await handleOne(m); }
          catch (e) { log.error({ WORKER_ID, err: e.message }, 'handle error'); }
          finally {
            try {
              await sqs.send(new DeleteMessageCommand({
                QueueUrl: QUEUE_URL,
                ReceiptHandle: m.ReceiptHandle
              }));
            } catch (e) {
              log.error({ WORKER_ID, err: e.message }, 'delete failed');
            }
          }
        }
      }
    } catch (e) {
      log.error({ WORKER_ID, err: e.message }, 'poll error');
    } finally {
      setImmediate(poll);
    }
  }

  poll();
  app.listen(3001, () => log.info({ WORKER_ID }, 'http up'));
})();



