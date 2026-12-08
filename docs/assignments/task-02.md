# Задание 2. Шардирование

Исходный текст получен от пользователя 2026-12-08.

1. Скопируйте исходную директорию с приложением и `compose.yaml` под новым именем `mongo-sharding`.
2. В файле `compose.yaml` измените имя проекта на `name: mongo-sharding`.
3. Модифицируйте `compose.yaml` таким образом, чтобы реализовать первый вариант схемы. За основу можете взять пример из урока про шардирование.
4. В директории с проектом создайте файл `README.md`. Опишите там шаги для инициализации шардирования в MongoDB.

С помощью этого shell-скрипта можно автоматизировать выполнение команд на инстансах MongoDB:

```
docker compose exec -T <service-name> mongosh --port <mongo port> --quiet <<EOF
<mongosh commands here>
EOF
```

Например, так выглядят команды для отображения количества документов в БД `somedb` инстанса `shard1`:

```
docker compose exec -T shadr1 mongosh --port 27018 --quiet <<EOF
use somedb
db.helloDoc.countDocuments()
EOF
```

Номера портов по умолчанию для различных типов инстансов MongoDB можно узнать [в документации](https://www.mongodb.com/docs/manual/reference/default-mongodb-port/).

5. Назовите БД `somedb`, а коллекцию — `helloDoc`.

### На что будет смотреть ревьюер:

- Проект запускается.
- Настройка по инструкции в `README.md` выполняется без ошибок.
- Приложение работает и показывает общее количество документов в базе (`≥ 1000`), а также количество документов в каждом из шардов.

## Решение

[README стенда](../../mongo-sharding/README.md) · [ADR-0002](../architecture/decisions/0002-task-02-shard-key.md).
