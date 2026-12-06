# Практическая работа 5. CDC из PostgreSQL в Kafka

Debezium читает изменения таблиц `public.users` и `public.orders` из журнала PostgreSQL (WAL) и публикует события в Kafka. Java-консьюмер читает оба топика и выводит записи в терминал. Prometheus собирает метрики Kafka Connect, а Grafana отображает состояние задач и передачу данных.

## Компоненты

| Компонент | Назначение | Адрес с хоста |
| --- | --- | --- |
| PostgreSQL | База `appdb`, таблицы `users` и `orders`, WAL с `wal_level=logical` | Доступ через `docker compose exec postgres` |
| Apache Kafka | Один брокер в режиме KRaft. Хранит CDC-события и служебные данные Kafka Connect | `localhost:9092` |
| Kafka Connect и Debezium | Connect запускает задачу Debezium. Она читает WAL через `pgoutput` и передаёт события брокеру по адресу `kafka:29092` | `http://localhost:8083` |
| JMX Exporter | Java-агент внутри Kafka Connect. Публикует метрики Connect в формате Prometheus | `http://localhost:9404/metrics` |
| Prometheus | Опрашивает `http://connect:9404/metrics` каждые 15 секунд и хранит временные ряды | `http://localhost:9090` |
| Grafana | Запрашивает временные ряды у `http://prometheus:9090` и отображает дашборд | `http://localhost:3000` |
| Java-консьюмер | Подписывается на оба CDC-топика и выводит топик, партицию, оффсет, ключ и значение записи | Запускается на хосте |

## Запуск

Нужны Docker с Compose, `curl` и `jq`. Для запуска консьюмера также нужны JDK 17 или новее и Maven. При использовании Podman замени `docker compose` на `podman compose` во всех командах.

### 1. Поднять сервисы

Из корня репозитория выполни:

```bash
cd lab-5
docker compose up -d --build
docker compose ps
```

При сборке образа Kafka Connect загружается JMX Exporter 1.7.0 из официального релиза и проверяется его SHA-256.

На новом томе PostgreSQL применяет [схему](db/01-schema.sql) и [тестовые данные](db/02-seed.sql). На чистом стенде в базе появятся четыре пользователя и пять заказов. Для уже созданного тома PostgreSQL пропускает сценарии инициализации. Если в существующем томе таблиц ещё нет, примени схему вручную. Загрузку примеров выполняй один раз, если нужны тестовые данные.

```bash
docker compose exec -T postgres psql -U postgres -d appdb -v ON_ERROR_STOP=1 < db/01-schema.sql
docker compose exec -T postgres psql -U postgres -d appdb -v ON_ERROR_STOP=1 < db/02-seed.sql
```

### 2. Зарегистрировать коннектор

Сначала убедись, что PostgreSQL принимает подключения и REST API Kafka Connect отвечает.

```bash
docker compose exec -T postgres pg_isready -h 127.0.0.1 -U postgres -d appdb
curl -fsS http://localhost:8083/connectors
```

Затем передай настройки из [debezium-connect.json](debezium-connect.json). Этот `PUT` создаёт коннектор или обновляет его настройки под тем же именем.

После обновления старого стенда зарегистрируй коннектор заново. Kafka Connect использует новые служебные топики с префиксом `practice5-connect-`. Если в них ещё нет сохранённых оффсетов, Debezium снова сделает начальный снимок, и в CDC-топиках могут появиться повторные события.

```bash
jq '.config' debezium-connect.json |
  curl -fsS -X PUT http://localhost:8083/connectors/postgres-cdc/config \
    -H 'Content-Type: application/json' --data-binary @-
```

## Настройки Debezium

| Параметр | Значение и назначение |
| --- | --- |
| `name`, `connector.class` | `postgres-cdc`, класс `io.debezium.connector.postgresql.PostgresConnector` |
| `database.hostname`, `database.port`, `database.dbname` | `postgres`, `5432`, `appdb` внутри сети Compose |
| `database.user`, `database.password` | Учётная запись локального стенда совпадает с заданной для PostgreSQL в Compose |
| `tasks.max` | `1`, одна задача читает изменения PostgreSQL |
| `plugin.name`, `slot.name` | `pgoutput` и слот логической репликации `practice5_cdc` |
| `publication.name`, `publication.autocreate.mode` | `practice5_publication` и `filtered`. Debezium создаёт публикацию для выбранных таблиц |
| `table.include.list` | `public\.users,public\.orders`. Точка экранирована в регулярных выражениях, чтобы выбрать ровно эти таблицы |
| `topic.prefix` | `appdb_cdc`. Топики называются `appdb_cdc.public.users` и `appdb_cdc.public.orders` |
| `snapshot.mode` | `initial`. При первом запуске без оффсета коннектор выгружает существующие строки, затем читает новые изменения из WAL |

## Проверка

### 1. Статус и список отслеживаемых таблиц

```bash
curl -fsS http://localhost:8083/connectors/postgres-cdc/status |
  jq '{connector: .connector.state, tasks: [.tasks[] | {id, state}]}'

docker compose exec -T postgres psql -U postgres -d appdb -c \
  "SELECT schemaname, tablename FROM pg_publication_tables
   WHERE pubname = 'practice5_publication' ORDER BY tablename;"
```

Коннектор и задача `0` должны быть в состоянии `RUNNING`. В публикации должны быть две строки: `public.orders` и `public.users`.

### 2. Чтение снимка и новых событий

Выполни команды в двух терминалах из `lab-5`. В первом запусти Java-консьюмер:

```bash
mvn compile exec:java -Dexec.mainClass=lab5.cdc.CdcConsumer
```

На чистом стенде в выводе будут события начального снимка с `payload.op = "r"` для обоих топиков. Консьюмер ждёт назначения партиций до 60 секунд и завершает работу с ошибкой, если Kafka их не назначила. После назначения он штатно завершает чтение через 10 секунд без новых записей. Он не коммитит оффсеты, поэтому при повторном запуске без сохранённого оффсета группы снова прочитает доступную историю с начала.

Во втором терминале создай пользователя и связанный заказ. Консьюмер покажет новые записи с `payload.op = "c"`. Если он уже завершился, запусти его ещё раз.

```bash
docker compose exec -T postgres psql -U postgres -d appdb -v ON_ERROR_STOP=1 <<'SQL'
WITH test_user AS (
    INSERT INTO public.users (name, email)
    VALUES ('CDC Demo', 'cdc-demo@example.com')
    RETURNING id
)
INSERT INTO public.orders (user_id, product_name, quantity)
SELECT id, 'CDC Demo Product', 1 FROM test_user;
SQL
```

Консьюмер запускается с `KAFKA_BOOTSTRAP_SERVERS=localhost:9092` и `KAFKA_GROUP_ID=practice5-cdc-reader` по умолчанию. Оба значения можно переопределить переменными окружения.

### 3. Сбор метрик и дашборд

1. Открой [Prometheus → Targets](http://localhost:9090/targets). У цели `kafka-connect` должен быть статус `UP`. То же можно проверить запросом `up{job="kafka-connect"}`, который вернёт `1`.
2. Открой [дашборд Kafka Connect — Debezium](http://localhost:3000/d/lab5-kafka-connect/kafka-connect-debezium). Для первого входа на чистом томе используй `admin` / `admin` и задай пароль, если Grafana предложит его сменить. Источник данных и дашборд загружаются автоматически.
3. Проверь четыре панели. Доступность экспортера должна быть `1`, работающих задач — `1`, упавших и приостановленных — `0`. После тестовой вставки из предыдущего шага и очередного опроса Prometheus график «Записано в Kafka, всего» должен вырасти. «Скорость записи в Kafka» показывает число записей в секунду и в простое близка к нулю.

Настройки сбора находятся в [prometheus.yml](prometheus.yml), описание графиков — в [JSON дашборда](grafana/dashboards/kafka-connect.json).

## Остановка

```bash
docker compose down
```

Именованные тома PostgreSQL, Kafka и Grafana сохраняются для следующих запусков.
