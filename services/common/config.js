require('dotenv').config();
const isAWS = (process.env.MODE || 'aws').toLowerCase() === 'aws';

module.exports = {
  isAWS,
  region: process.env.AWS_REGION || 'ap-southeast-2',
  iotEndpoint: process.env.IOT_ENDPOINT,
  mqttUrl: process.env.MQTT_URL,
  mqttQos: +(process.env.MQTT_QOS || 1),
  sqsUrl: process.env.SQS_QUEUE_URL,
  mongo: {
    uri: process.env.MONGODB_URI,
    db: process.env.DB_NAME || 'IOT-PROJECT',
    events: process.env.COLL_EVENTS || 'events',
    commands: process.env.COLL_COMMANDS || 'commands'
  },
  control: {
    targetTemp: +(process.env.TARGET_TEMP || 24),
    k1: +(process.env.K1 || 0.08),
    k2: +(process.env.K2 || 0.10),
    pmin: +(process.env.POWER_MIN || 0),
    pmax: +(process.env.POWER_MAX || 1),
    hyst: +(process.env.HYSTERESIS || 0.03),
    maxSlew: +(process.env.MAX_SLEW || 0.05),
    ackTimeoutMs: +(process.env.ACK_TIMEOUT_MS || 8000),
    ackMaxRetry: +(process.env.ACK_MAX_RETRY || 3)
  },
  sim: {
    rps: +(process.env.TARGET_RPS || 100),
    jitter: +(process.env.JITTER_MS || 0)
  }
};
