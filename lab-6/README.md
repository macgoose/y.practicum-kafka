# Практическая работа 6. TLS и ACL в Apache Kafka

Кластер состоит из ZooKeeper и трёх брокеров Kafka. Брокеры и Java-клиенты подключаются через `SASL_SSL`. TLS шифрует трафик и проверяет имя брокера, SASL/PLAIN аутентифицирует пользователя, а Kafka ACL определяют доступ к топикам.

## Запуск на другом компьютере

Для запуска нужны Bash, OpenSSL, JDK 17 или новее с `keytool`, Maven и Docker Compose либо Podman Compose. Все команды выполняются из каталога `lab-6`. При использовании Podman команды начинаются с `podman compose`.

```bash
bash prepare-certs.sh
docker compose config >/dev/null
docker compose up -d
docker compose exec -T kafka1 bash /opt/lab6/init-topics.sh
```

`prepare-certs.sh` вызывает `generate-certs.sh`, создаёт шесть хранилищ PKCS#12 и генерирует локальные пароли. Повторный запуск использует существующие хранилища и учётные записи. `init-topics.sh` ждёт доступности трёх брокеров, создаёт два топика с одной партицией и тремя репликами, добавляет ACL и выводит результат. Его можно запускать повторно.

| Файл или каталог | Что содержит |
|---|---|
| `docker-compose.yml` | ZooKeeper, три брокера, локальные порты и именованные тома |
| `config/broker.env` | Общие настройки TLS, SASL и `AclAuthorizer` с запретом по умолчанию |
| `config/kafka1.env`, `config/kafka2.env`, `config/kafka3.env` | ID, адреса listener и имена хранилищ каждого брокера |
| `certs/` | `ca.crt`, локальный ключ CA и три пары сертификат и ключ брокера |
| `certs/stores/` | Keystore и truststore каждого брокера, пароль хранилищ и JAAS-файл с учётными записями |

`certs/` создаётся локально и исключён из Git. На другом компьютере можно сгенерировать свой комплект командой `bash prepare-certs.sh`. Для запуска с тем же CA достаточно перенести `certs/ca.crt` и весь `certs/stores/`. Приватные ключи брокеров уже находятся внутри keystore, а `ca.key` нужен только для выпуска сертификатов. При переносе каталог `certs/` должен иметь права доступа `0700`.

## Проверка Java-клиентами

| Учётная запись | `topic-1` | `topic-2` | Группа `lab6-consumers` |
|---|---|---|---|
| `producer` | Запись | Запись | — |
| `consumer` | Чтение | Доступ запрещён | Чтение |

```bash
mvn package
```

Продюсер входит как `producer` и ждёт подтверждения записи от Kafka. При запуске в терминале Java запрашивает пароль без отображения. Используется значение `user_producer` из локального `certs/stores/kafka-server.jaas.conf`.

```bash
java -cp target/lab6-kafka-clients.jar lab6.kafka.MessageProducer topic-1 'Сообщение для консьюмера'
java -cp target/lab6-kafka-clients.jar lab6.kafka.MessageProducer topic-2 'Сообщение только для записи'
```

Консьюмер входит как `consumer` с паролем `user_consumer` из того же JAAS-файла. За один запуск консьюмер читает одно сообщение, сохраняет его offset для группы `lab6-consumers` и завершает работу. На `topic-2` ожидается `TopicAuthorizationException`.

```bash
java -cp target/lab6-kafka-clients.jar lab6.kafka.MessageConsumer topic-1
java -cp target/lab6-kafka-clients.jar lab6.kafka.MessageConsumer topic-2
```

Оба клиента подключаются через `SASL_SSL` к `localhost:9092`, `localhost:9093` и `localhost:9094` и используют `certs/ca.crt` как доверенный CA. При запуске без интерактивного терминала пароль нужной роли задаётся переменной `KAFKA_SASL_PASSWORD`. Адреса брокеров можно переопределить через `KAFKA_BOOTSTRAP_SERVERS`, а путь к сертификату CA через `KAFKA_CA_CERT`.
