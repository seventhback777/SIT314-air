const { MongoClient } = require('mongodb');
const cfg = require('./config');
let _client, _db;

async function connect() {
  if (_db) return _db;
  _client = new MongoClient(cfg.mongo.uri);
  await _client.connect();
  _db = _client.db(cfg.mongo.db);
  // 索引（可重复执行）
  const events = _db.collection(cfg.mongo.events);
  const commands = _db.collection(cfg.mongo.commands);
  await events.createIndex({ roomId: 1, ts: -1 });
  await events.createIndex({ traceId: 1 }, { unique: true });
  await events.createIndex({ day: 1, roomId: 1, ts: -1 });
  await commands.createIndex({ cmdId: 1 }, { unique: true });
  await commands.createIndex({ roomId: 1, ts: -1 });
  return _db;
}

module.exports = { connect };
