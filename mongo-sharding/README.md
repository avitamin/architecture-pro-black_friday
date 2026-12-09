# MongoDB: два шарда

Учебный стенд задания 2: API → mongos → shard1RS и shard2RS; метаданные хранит configRS. В каждой группе один узел, резервирования нет. MongoDB доступна только внутри сети Compose. Авторизация не настроена: стенд предназначен для учебной среды.

## Запуск

Нужны Docker Engine, Docker Compose v2 с поддержкой `up --wait`, Bash и свободный порт API.

Из корня репозитория:

```bash
./mongo-sharding/scripts/init-sharding.sh
```

По умолчанию API доступен на http://localhost:8080, Swagger — http://localhost:8080/docs. При занятом порте:

```bash
export API_PORT=18080
./mongo-sharding/scripts/init-sharding.sh
```

Тогда используйте http://localhost:18080. Скрипт также можно вызвать по абсолютному пути из любой директории. Для дальнейших Compose-команд перейдите в `mongo-sharding` и используйте то же значение `API_PORT`.

## Что выполняет скрипт

1. Запускает `configSrv-1:27019`, `shard1-1:27018`, `shard2-1:27018` и ожидает успешного ping.
2. Через `rs.initiate()` создаёт группы `configRS`, `shard1RS`, `shard2RS`; для конфигурационной группы задаёт `configsvr: true`. Ожидает primary каждой группы до 120 секунд.
3. Запускает `mongos:27017`, подключённый к `configRS/configSrv-1:27019`, и регистрирует оба шарда командой `addShard`.
4. Шардирует пустую `somedb.helloDoc` по `{_id: "hashed"}` с `numInitialChunks: 2`. Начальные диапазоны распределяются до записи данных.
5. Добавляет 1000 документов с постоянными ObjectId, `name: ly0…ly999`, `age: 0…999`. Upsert с `$setOnInsert` сохраняет существующие документы.
6. Собирает и запускает API, проверяя ответ корневого эндпоинта.

Повторный запуск сохраняет тома, пользовательские записи и не дублирует тестовые данные. Несовместимая существующая конфигурация вызывает ошибку; скрипт не очищает базу. При ошибке смотрите `docker compose ps` и `docker compose logs`. Для штатной остановки используйте `docker compose stop`, затем повторно запустите скрипт.

## Проверка

В ответе `GET /` ожидаются `mongo_topology_type: Sharded`, два элемента `shards`, `collections.helloDoc.documents_count >= 1000` и положительные значения `collections.helloDoc.shards_count` для обеих групп. Равенство 500/500 не требуется.

```bash
BASE_URL="http://localhost:${API_PORT:-8080}"
curl --fail "${BASE_URL}/"
curl --fail "${BASE_URL}/helloDoc/count"
curl --fail "${BASE_URL}/helloDoc/users"
curl --fail "${BASE_URL}/helloDoc/users/ly0"
curl --fail -H 'Content-Type: application/json' -d '{"name":"verification-user","age":30}' "${BASE_URL}/helloDoc/users"
```

После POST общий счётчик увеличивается на один. Повторный POST создаёт ещё одного пользователя; это не часть идемпотентного наполнения.

Из директории `mongo-sharding` точные счётчики можно получить так:

```bash
docker compose exec -T mongos mongosh --port 27017 --quiet --eval 'db.getSiblingDB("somedb").helloDoc.countDocuments({})'
docker compose exec -T shard1-1 mongosh --port 27018 --quiet --eval 'db.getSiblingDB("somedb").helloDoc.countDocuments({})'
docker compose exec -T shard2-1 mongosh --port 27018 --quiet --eval 'db.getSiblingDB("somedb").helloDoc.countDocuments({})'
```

Сверяйте сумму двух шардов с общим счётчиком и ответом API без параллельных записей и миграций. API получает общий счётчик через `count_documents`, а распределение — через `$collStats` на mongos. Последнее использует метаданные и может быть неточным после аварии или во время миграции; это не атомарный снимок всех счётчиков. Ошибки статистики не заменяются нулями.

Ключ `_id` по хешу распределяет вставки независимо от повторяющихся имён. Поиск по имени опрашивает оба шарда.

Источники: [инициализация кластера](https://www.mongodb.com/docs/v7.0/tutorial/deploy-shard-cluster/), [начальные диапазоны](https://www.mongodb.com/docs/v7.0/reference/command/shardcollection/), [статистика](https://www.mongodb.com/docs/v7.0/reference/operator/aggregation/collstats/).
