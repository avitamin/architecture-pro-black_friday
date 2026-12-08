# MongoDB: шардирование и репликация

Стенд задания 3: три группы по три узла с данными, mongos, исходный API `kazhem/pymongo_api:1.0.0` и шлюз. Всего 12 сервисов. Только шлюз опубликован на хосте; авторизация MongoDB не настроена, стенд учебный.

## Запуск

Нужны Docker Engine, Compose v2 с поддержкой `up --wait`, Bash и свободный порт. Из корня репозитория:

```bash
export API_PORT=18081
./mongo-sharding-repl/scripts/init-sharding.sh
```

Без API_PORT используется 8080. Скрипт работает из любой директории. Для последующих команд перейдите в `mongo-sharding-repl`, сохранив экспортированный API_PORT.

Скрипт запускает девять mongod, выполняет rs.initiate для configRS (с configsvr: true), shard1RS и shard2RS. В members каждой группы входят узлы с суффиксами -1, -2, -3. После появления PRIMARY и двух SECONDARY запускается mongos с адресами всех config-серверов. Через addShard регистрируются обе группы с полными списками адресов. Пустая somedb.helloDoc шардируется по {_id: "hashed"} с двумя начальными диапазонами. Upsert добавляет 1000 документов с постоянными идентификаторами. Затем запускаются API и шлюз.

Порядок соответствует [развёртыванию шардированного кластера MongoDB 7.0](https://www.mongodb.com/docs/v7.0/tutorial/deploy-shard-cluster/).

Повторный запуск сохраняет данные и не дублирует наполнение. Несовместимая конфигурация вызывает ошибку без очистки или автоматического reconfig. Primary может быть любым участником.

## Проверка

```bash
BASE_URL="http://localhost:${API_PORT:-8080}"
curl --fail "$BASE_URL/"
curl --fail "$BASE_URL/helloDoc/count"
curl --fail "$BASE_URL/helloDoc/users"
curl --fail "$BASE_URL/helloDoc/users/ly0"
curl --fail "$BASE_URL/docs"
curl --fail -H 'Content-Type: application/json' -d '{"name":"verification-user","age":30}' "$BASE_URL/helloDoc/users"
docker compose ps
```

Корневой JSON: mongo_topology_type = Sharded; collections.helloDoc.documents_count >= 1000; shards_count содержит положительные счётчики shard1RS и shard2RS; replicas_count содержит 3 для каждой группы. В стабильном стенде сумма счётчиков шардов равна общему числу документов. Повторный POST создаёт нового пользователя.

Пример обязательных полей после первого запуска (остальные поля исходного API также сохраняются):

```json
{
  "collections": {
    "helloDoc": {
      "documents_count": 1000,
      "shards_count": {"shard1RS": 496, "shard2RS": 504}
    }
  },
  "replicas_count": {"shard1RS": 3, "shard2RS": 3},
  "cache_enabled": false
}
```

Распределение показано как пример, а не заданные в коде значения.

replicas_count включает primary, но не configRS: это число настроенных участников, а не число доступных узлов. Роли и здоровье проверяются отдельно:

```bash
for group in configSrv shard1 shard2; do
  port=27018
  if [ "$group" = configSrv ]; then port=27019; fi
  docker compose exec -T "$group-1" mongosh --port "$port" --quiet --eval 'printjson(rs.status().members.map(m => ({name:m.name, state:m.stateStr, health:m.health})))'
done
```

Ожидается один PRIMARY и два SECONDARY с health: 1 в каждой группе. Для подсчёта непосредственно на любом участнике шарда:

```bash
docker compose exec -T shard1-2 mongosh 'mongodb://localhost:27018/?directConnection=true&readPreference=secondaryPreferred' --quiet --eval 'db.getSiblingDB("somedb").helloDoc.countDocuments({})'
```

Повторите для всех шести участников: после синхронизации счётчики внутри каждого шарда совпадают. Не суммируйте копии одного шарда. Статистика $collStats может быть неточной после аварии и при миграциях; общий и распределённые счётчики не являются атомарным снимком.

Шлюз дополняет только GET /, другие запросы передаются исходному API. Ошибки сбора статистики возвращаются как ошибки, а не нулевые показатели. Кеширования в шлюзе нет.

## Остановка и диагностика

```bash
docker compose logs
docker compose stop
```

Для возобновления повторно запустите init-sharding.sh. Тома сохраняются. Для MongoDB задан `stop_grace_period: 60s`, чтобы штатная остановка успела завершить запись; не сокращайте этот интервал при обычном перезапуске. При проверке отказа остановите только текущий primary одной группы, дождитесь нового primary и восстановления HTTP, затем запустите остановленный сервис и дождитесь двух SECONDARY. Не останавливайте большинство группы одновременно. Пауза во время выборов допустима; один хост, шлюз, API и mongos остаются точками отказа.

## Проверка отказа primary

Выполняйте из `mongo-sharding-repl`, с тем же экспортированным `API_PORT`. Для каждой группы повторите сценарий отдельно; сначала `GROUP=configSrv PORT=27019`, затем `GROUP=shard1 PORT=27018`, затем `GROUP=shard2 PORT=27018`.

```bash
GROUP=shard1
PORT=27018
PRIMARY=$(docker compose exec -T "$GROUP-1" mongosh --port "$PORT" --quiet --eval 'print(db.hello().primary.split(":")[0])')
OBSERVER="$GROUP-1"
if [ "$PRIMARY" = "$OBSERVER" ]; then OBSERVER="$GROUP-2"; fi
docker compose stop "$PRIMARY"
docker compose exec -T "$OBSERVER" mongosh --port "$PORT" --quiet --eval 'printjson(rs.status().members.map(m => ({name:m.name,state:m.stateStr,health:m.health})))'
```

Повторяйте последнюю команду до появления нового PRIMARY. Во время выборов ошибки HTTP допустимы. После выборов проверьте запись и последующее чтение:

```bash
BASE_URL="http://localhost:${API_PORT:-8080}"
CHECK_NAME="failover-${GROUP}-$(date +%s)"
curl --fail -H 'Content-Type: application/json' -d "{\"name\":\"$CHECK_NAME\",\"age\":30}" "$BASE_URL/helloDoc/users"
curl --fail "$BASE_URL/helloDoc/users/$CHECK_NAME"
curl --fail "$BASE_URL/"
docker compose start "$PRIMARY"
docker compose exec -T "$OBSERVER" mongosh --port "$PORT" --quiet --eval 'printjson(rs.status().members.map(m => ({name:m.name,state:m.stateStr,health:m.health})))'
```

Даже если проверка HTTP завершилась ошибкой, верните остановленный сервис командой `docker compose start "$PRIMARY"`. Дождитесь одного PRIMARY и двух SECONDARY с health: 1 перед следующей группой. Повторите `./scripts/init-sharding.sh`: он должен пройти и при primary на узле, отличном от `-1`. Для полного перезапуска используйте `docker compose stop`, затем этот же скрипт; пользовательские записи сохраняются.

## Контрактные тесты шлюза

```bash
docker compose exec -T gateway python -m unittest discover -s tests -v
```

Тесты проверяют HTTP-пересылку, редиректы, HEAD, сжатие, коды ошибок, отсутствие повторов POST и кеширования, ограничение времени статистики. Они не подменяют проверки настоящей MongoDB. Ожидание обогащения JSON ограничено 10 секундами, как и сокетные операции MongoDB; при превышении возвращается 503. HTTP-ожидание исходного API ограничено отдельно.
