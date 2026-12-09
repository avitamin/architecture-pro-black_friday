# MongoDB: шардирование, репликация и кеширование

Стенд задания 4: три группы по три узла с данными, mongos, исходный API `kazhem/pymongo_api:1.0.0` и шлюз, Redis для списка пользователей. Всего 13 сервисов. Только шлюз опубликован на хосте; авторизация MongoDB не настроена, стенд учебный.

## Запуск

Нужны Docker Engine, Compose v2 с поддержкой `up --wait`, Bash, curl, awk и свободный порт. Из корня репозитория:

```bash
export API_PORT=18082
./sharding-repl-cache/scripts/init-sharding.sh
```

Без API_PORT используется 8080. Скрипт работает из любой директории. Для последующих команд перейдите в `sharding-repl-cache`, сохранив экспортированный API_PORT.

Скрипт запускает девять mongod, выполняет rs.initiate для configRS (с configsvr: true), shard1RS и shard2RS. В members каждой группы входят узлы с суффиксами -1, -2, -3. После появления PRIMARY и двух SECONDARY запускается mongos с адресами всех config-серверов. Через addShard регистрируются обе группы с полными списками адресов. Пустая somedb.helloDoc шардируется по {_id: "hashed"} с двумя начальными диапазонами. Upsert добавляет 1000 документов с постоянными идентификаторами. Затем запускается Redis, ожидается его готовность и запускаются API и шлюз.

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
  "cache_enabled": true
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

Шлюз дополняет GET / статистикой MongoDB. Остальные запросы передаются исходному API; для списка пользователей шлюз также обеспечивает обход неисправного кеша и инвалидацию после записи. Ошибки сбора статистики возвращаются как ошибки, а не нулевые показатели. Собственного кеша ответов в шлюзе нет.

`cache_enabled: true` означает, что кеширование настроено в API, а не что Redis сейчас доступен. MongoDB и Redis доступны только внутри сети этого Compose-проекта. На схемах имя `pymongo-api` соответствует Compose-сервису `pymongo_api`.

## Кеш и измерение скорости

API подключён к `redis` через `REDIS_URL`. В URL заданы `socket_connect_timeout=0.2` и `socket_timeout=0.2`: ожидание подключения и отдельной сокетной операции ограничено 200 мс. Кеш хранится только в памяти: RDB/AOF выключены. После перезапуска Redis первый запрос заполняет кеш заново.

Из директории `sharding-repl-cache`, с тем же экспортированным `API_PORT`:

```bash
./scripts/check-cache.sh
```

Скрипт удаляет только ключ списка `helloDoc`, затем делает первый запрос и 10 повторов через публичный адрес шлюза с помощью curl. Проверяются HTTP 200 и время каждого повтора строго менее 100 мс; нарушение завершает скрипт ненулевым кодом. Вывод содержит все 11 времён. Первый запрос содержит встроенную в API задержку в одну секунду. Список ограничен 1000 пользователями; общее количество проверяйте через `/helloDoc/count` и `/`.

Порог относится к последовательным запросам при прогретом кеше и исправном Redis. Первый запрос, истечение TTL, сброс после POST, конкурирующие запросы и отказ Redis проверяются отдельно. curl не хранит HTTP-кеш; после истечения TTL 60 секунд первый запрос снова обращается к MongoDB.

### Обход и сброс

При HTTP 500 на GET `/{collection_name}/users` шлюз один раз повторяет GET с `Cache-Control: no-store`. В исходном API этот заголовок обходит чтение и заполнение Redis. Если первый запрос уже содержит точное значение `no-store` или `no-cache`, повтор не выполняется. POST, другие маршруты, ответы 4xx и транспортные ошибки не повторяются. Ошибка самой MongoDB также может вызвать 500; обход кеша не гарантирует её устранения.

После успешного POST шлюз удаляет только ключ списка затронутой коллекции. Ошибка удаления фиксируется в журнале, но успешная запись остаётся успешной для клиента. Формат ключа привязан к `kazhem/pymongo_api:1.0.0` и `fastapi-cache2==0.2.0` и проверяется контрактным тестом по исходному приложению внутри образа.

Простой сброс не обеспечивает строгую согласованность: параллельный GET может заполнить кеш старым списком после POST; при отказе Redis сброс может быть пропущен. Старый ответ сохраняется до удаления или истечения TTL, который отсчитывается от заполнения, включая позднее заполнение. Защита от этих гонок и повторная доставка инвалидации не реализованы по [ADR-0004](../docs/architecture/decisions/0004-task-04-cache.md).

### Проверка изменения данных и отказа Redis

Для проверки инвалидации используйте небольшую отдельную коллекцию: новый документ после тысячного не обязан попасть в ограниченный список `helloDoc`.

```bash
BASE_URL="http://localhost:${API_PORT:-8080}"
CHECK_COLLECTION="cacheCheck$(date +%s)"
curl --fail -H 'Content-Type: application/json' -d '{"name":"first","age":1}' "$BASE_URL/$CHECK_COLLECTION/users"
curl --fail "$BASE_URL/$CHECK_COLLECTION/users"
curl --fail "$BASE_URL/$CHECK_COLLECTION/users"
curl --fail -H 'Content-Type: application/json' -d '{"name":"second","age":2}' "$BASE_URL/$CHECK_COLLECTION/users"
curl --fail "$BASE_URL/$CHECK_COLLECTION/users"
```

Последний список содержит обоих пользователей. Проверочные документы остаются в MongoDB. Для отказа Redis:

```bash
docker compose stop redis
curl --fail "$BASE_URL/$CHECK_COLLECTION/users"
curl --fail -H 'Content-Type: application/json' -d '{"name":"while-redis-down","age":3}' "$BASE_URL/$CHECK_COLLECTION/users"
docker compose up -d --wait --wait-timeout 120 redis
./scripts/check-cache.sh
```

Во время отказа чтение возвращает данные из MongoDB через исходный API, запись сохраняется. Время чтения возрастает; `cache_enabled` остаётся true. Даже при ошибке проверки верните Redis командой `docker compose up -d --wait --wait-timeout 120 redis`.

Сокетный тайм-аут можно проверить через `docker compose pause redis`, затем GET и POST, после чего обязательно выполнить `docker compose unpause redis`. Это приостанавливает обработку запросов Redis с сохранением памяти. Журнал шлюза показывает обход кеша и ошибки инвалидации. После возвращения Redis не гарантируется немедленная свежесть старого кеша при пропущенном сбросе — действует описанное ограничение TTL.

## Остановка и диагностика

```bash
docker compose logs
docker compose stop
```

Для возобновления повторно запустите init-sharding.sh. Тома сохраняются. Для MongoDB задан `stop_grace_period: 60s`, чтобы штатная остановка успела завершить запись; не сокращайте этот интервал при обычном перезапуске. При проверке отказа остановите только текущий primary одной группы, дождитесь нового primary и восстановления HTTP, затем запустите остановленный сервис и дождитесь двух SECONDARY. Не останавливайте большинство группы одновременно. Пауза во время выборов допустима; один хост, шлюз, API и mongos остаются точками отказа.

## Проверка отказа primary

Выполняйте из `sharding-repl-cache`, с тем же экспортированным `API_PORT`. Для каждой группы повторите сценарий отдельно; сначала `GROUP=configSrv PORT=27019`, затем `GROUP=shard1 PORT=27018`, затем `GROUP=shard2 PORT=27018`.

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

## Контрактные тесты шлюза и кеша

```bash
docker compose exec -T gateway python -m unittest discover -s tests -v
```

Тесты проверяют HTTP-пересылку, редиректы, HEAD, сжатие, коды ошибок, отсутствие повторов POST и собственного кеша шлюза, ограничение времени статистики, обход кеша, точечную инвалидацию и ошибки Redis. Отдельный процесс загружает исходное приложение из образа и проверяет ключи и обход декоратора на заглушках. Управляемые часы воспроизводят гонку заполнения и пропущенный сброс; это проверки принятого ограничения, а не доказательство строгой согласованности. Они не подменяют проверки настоящей MongoDB. Ожидание обогащения JSON ограничено 10 секундами, как и сокетные операции MongoDB; при превышении возвращается 503. HTTP-ожидание исходного API ограничено отдельно.
