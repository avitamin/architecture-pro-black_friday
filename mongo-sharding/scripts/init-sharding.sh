#!/usr/bin/env bash
set -eEuo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
trap 'echo "Ошибка инициализации на строке $LINENO. Проверьте docker compose logs." >&2' ERR

docker compose up -d --wait --wait-timeout 120 configSrv-1 shard1-1 shard2-1
init_rs() {
  local service="$1" port="$2" name="$3" config="$4"
  docker compose exec -T "$service" mongosh --port "$port" --quiet --file /dev/stdin <<JS
function worked(result) { if (result.ok !== 1) throw new Error(JSON.stringify(result)); }
function equal(a, b, message = "Unexpected configuration") { if (JSON.stringify(a) !== JSON.stringify(b)) throw new Error(message); }
function soon(check, message, timeout, interval) { const end = Date.now() + timeout; while (!check()) { if (Date.now() >= end) throw new Error(message); sleep(interval); } }
const expected = {_id: "$name", members: [{_id: 0, host: "$service:$port"}]};
if ($config) expected.configsvr = true;
let status;
try { status = db.adminCommand({replSetGetStatus: 1}); }
catch (error) { if (error.code !== 94) throw error; status = {code: 94}; }
if (status.code === 94) {
  worked(rs.initiate(expected));
} else {
  worked(status);
  const actual = rs.conf();
  equal(actual._id, expected._id, "Unexpected replica set");
  equal(actual.members.length, 1, "Unexpected members");
  equal(actual.members[0].host, expected.members[0].host);
}
soon(() => db.hello().isWritablePrimary, "Primary not ready", 120000, 1000);
JS
}
init_rs configSrv-1 27019 configRS true
init_rs shard1-1 27018 shard1RS false
init_rs shard2-1 27018 shard2RS false

docker compose up -d --wait --wait-timeout 120 mongos
docker compose exec -T mongos mongosh --quiet --file /dev/stdin <<'JS'
function worked(result) { if (result.ok !== 1) throw new Error(JSON.stringify(result)); }
function equal(a, b, message = "Unexpected configuration") { if (JSON.stringify(a) !== JSON.stringify(b)) throw new Error(message); }
function soon(check, message, timeout, interval) { const end = Date.now() + timeout; while (!check()) { if (Date.now() >= end) throw new Error(message); sleep(interval); } }
for (const host of ["shard1RS/shard1-1:27018", "shard2RS/shard2-1:27018"]) {
  worked(db.adminCommand({addShard: host}));
}
const metadata = db.getSiblingDB("config").collections.findOne({_id: "somedb.helloDoc"});
if (metadata) {
  equal(metadata.key, {_id: "hashed"}, "Unexpected shard key");
} else {
  equal(db.getSiblingDB("somedb").helloDoc.countDocuments({}), 0, "Collection must be empty before sharding");
  worked(db.adminCommand({shardCollection: "somedb.helloDoc", key: {_id: "hashed"}, numInitialChunks: 2}));
}
const collection = db.getSiblingDB("somedb").helloDoc;
const operations = Array.from({length: 1000}, (_, i) => ({updateOne: {
  filter: {_id: ObjectId(i.toString(16).padStart(24, "0"))},
  update: {$setOnInsert: {name: "ly" + i, age: i}}, upsert: true
}}));
collection.bulkWrite(operations);
printjson({total: collection.countDocuments({}), shards: collection.aggregate([{$collStats: {count: {}}}]).toArray()});
JS
docker compose up -d --build --wait --wait-timeout 120 pymongo_api
printf 'API: http://localhost:%s\n' "${API_PORT:-8080}"
