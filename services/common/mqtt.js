const Pino = require('pino');
const log = Pino({ name: 'mqtt' });

function bufToString(b) {
  if (typeof b === 'string') return b;
  if (Buffer.isBuffer(b)) return b.toString('utf8');
  if (b instanceof Uint8Array) return Buffer.from(b).toString('utf8');
  if (b instanceof ArrayBuffer) return Buffer.from(new Uint8Array(b)).toString('utf8');
  try { return String(b); } catch { return '' + b; }
}

async function sleep(ms) { return new Promise(r => setTimeout(r, ms)); }

module.exports.connectMqtt = async function () {
  const mode = (process.env.MODE || 'aws').toLowerCase();
  const useLocal = mode === 'local';

  // ===== 本地 MQTT（备用） =====
  if (useLocal) {
    const mqttjs = require('mqtt');
    const url = process.env.MQTT_URL || 'mqtt://localhost:1883';
    const qos = Number(process.env.MQTT_QOS || 1);
    const c = mqttjs.connect(url);
    await new Promise((res, rej) => { c.once('connect', res); c.once('error', rej); });
    log.info({ url }, 'Connected Local MQTT');
    return {
      publish: (t, p, q = qos) => c.publish(t, p, { qos: q }),
      subscribe: (t, q = qos, h) => { c.subscribe(t, { qos: q }); c.on('message', (tt, b) => h(tt, bufToString(b))); },
      close: () => c.end()
    };
  }

  // ===== AWS IoT Core（证书 mTLS，默认 8883）=====
  const { mqtt, iot, io } = require('aws-iot-device-sdk-v2');
  const boot = new io.ClientBootstrap();
  const clientId = (process.env.CLIENT_ID_PREFIX || 'cli') + '-' + Date.now();
  const endpoint = process.env.IOT_ENDPOINT;
  const auth = (process.env.AUTH || 'cert').toLowerCase();
  const port = Number(process.env.IOT_PORT || (auth === 'cert' ? 8883 : 443));

  let builder;
  if (auth === 'cert') {
    builder = iot.AwsIotMqttConnectionConfigBuilder.new_mtls_builder_from_path(
      process.env.CERT_PATH,
      process.env.KEY_PATH
    );
    if (process.env.ROOT_CA_PATH) {
      builder.with_certificate_authority_from_path(undefined, process.env.ROOT_CA_PATH);
    }
    // 你的 SDK 版本没有 with_alpn_list，所以统一走 8883；若要 443，后续再升级 SDK
    builder.with_client_id(clientId);
    builder.with_endpoint(endpoint);
    builder.with_port(port);
  } else {
    // 仅在以后需要 SigV4 WebSocket+AK/SK 时使用
    builder = iot.AwsIotMqttConnectionConfigBuilder.new_with_websockets({
      region: process.env.AWS_REGION || 'us-east-1'
    });
    builder.with_clean_session(true).with_client_id(clientId).with_endpoint(endpoint);
  }

  const cfg = builder.build();
  const client = new mqtt.MqttClient(boot);
  const conn = client.new_connection(cfg);

  let attempt = 0;
  while (true) {
    try {
      attempt++;
      log.info({ attempt, endpoint, clientId, port, auth }, 'IoT connect...');
      await conn.connect();
      log.info('Connected to AWS IoT Core');
      return {
        publish: (t, p, q = 1) => conn.publish(t, p, q),
        subscribe: (t, q = 1, h) => conn.subscribe(t, q, (tt, b) => h(tt, bufToString(b))),
        close: () => conn.disconnect()
      };
    } catch (e) {
      log.error({ attempt, err: e.message || String(e) }, 'IoT connect failed');
      if (attempt >= 5) throw e;
      await sleep(Math.min(30000, 1000 * Math.pow(2, attempt - 1)));
    }
  }
};





