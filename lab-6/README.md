# Практическая работа 6. TLS и ACL в Apache Kafka

Кластер состоит из ZooKeeper и трёх брокеров Kafka. Брокеры и Java-клиенты подключаются через `SASL_SSL`. TLS шифрует трафик и проверяет имя брокера, SASL/PLAIN аутентифицирует пользователя, а Kafka ACL определяют доступ к топикам.

## Запуск на другом компьютере

Для запуска нужны Bash, OpenSSL, JDK 17 или новее с `keytool`, Maven и Docker Compose либо Podman Compose. Все команды выполняются из каталога `lab-6`. При использовании Podman команды начинаются с `podman compose`.

```bash
bash prepare-certs.sh
docker compose config >/dev/null
docker compose up -d
docker compose exec -T --user appuser kafka1 bash /opt/lab6/init-topics.sh
```

`prepare-certs.sh` вызывает `generate-certs.sh`, создаёт шесть хранилищ PKCS#12 и генерирует локальные пароли. Повторный запуск использует существующие хранилища и учётные записи. `init-topics.sh` проверяет успешный ответ каждого из трёх брокеров по его внутреннему адресу SASL_SSL, затем создаёт два топика с одной партицией и тремя репликами и добавляет ACL. Его можно запускать повторно.

| Файл или каталог | Что содержит |
|---|---|
| `docker-compose.yml` | ZooKeeper, три брокера, локальные порты и именованные тома |
| `config/broker.env` | Общие настройки TLS, SASL и `AclAuthorizer` с запретом по умолчанию |
| `config/kafka1.env`, `config/kafka2.env`, `config/kafka3.env` | ID, адреса listener и имена хранилищ каждого брокера |
| `certs/` | `ca.crt`, локальный ключ CA и три пары сертификат и ключ брокера |
| `certs/stores/` | Keystore и truststore каждого брокера, пароль хранилищ и JAAS-файл с учётными записями |

`certs/` создаётся локально и исключён из Git. На другом компьютере можно сгенерировать свой комплект командой `bash prepare-certs.sh`. Для запуска с тем же CA достаточно перенести `certs/ca.crt` и весь `certs/stores/`. Приватные ключи брокеров уже находятся внутри keystore, а `ca.key` нужен только для выпуска сертификатов.

`prepare-certs.sh` устанавливает права `0700` для `certs/` и `certs/stores/`, а для приватных ключей и файлов в `certs/stores/` — `0600`. Повторный запуск применяет эти права к существующему комплекту. При запуске контейнер переносит примонтированные файлы в `tmpfs` с правами `0600` для `appuser` и запускает брокер от этого пользователя.

## Интеграционная проверка ACL

Для запуска из `lab-6` нужны свободные порты `9092`–`9094`. Сценарий собирает клиенты, запускает отдельный Compose-проект с пустыми томами, создаёт топики и ACL, выполняет проверку и удаляет контейнеры и тома этого проекта.

```bash
bash scripts/check-acls.sh
```

Для Podman запусти `COMPOSE_ENGINE=podman bash scripts/check-acls.sh`.

Проверка подтверждает запись в оба топика и чтение из `topic-1` в группе `lab6-consumers`. Затем она проверяет `TopicAuthorizationException` при чтении `topic-2` в разрешённой группе и `GroupAuthorizationException` при чтении `topic-1` в группе `lab6-acl-check-denied`. При таймауте, ошибке TLS или SASL, недоступном брокере или неожиданном результате сценарий завершается с ненулевым кодом. [Операции ACL в Kafka 3.9](https://kafka.apache.org/39/security/authorization-and-acls/#authorization-primitives)

На уже настроенном стенде саму проверку можно запустить командой `java -cp target/lab6-kafka-clients.jar lab6.kafka.AclCheck` после `mvn package`. Она берёт пароли из локального JAAS-файла и не сохраняет offsets. На время проверки останови другие консьюмеры в группе `lab6-consumers`, чтобы проверке досталась партиция с тестовым сообщением.

## Проверка Java-клиентами

| Учётная запись | `topic-1` | `topic-2` | Группа `lab6-consumers` |
|---|---|---|---|
| `producer` | Запись | Запись | — |
| `consumer` | Чтение | Доступ запрещён | Чтение |

```bash
mvn package
```

Продюсер входит как `producer`. С `acks=all` лидер ждёт подтверждения от всех реплик в ISR, а `enable.idempotence=true` защищает от дублирования записи при повторных отправках клиента. При запуске в терминале Java запрашивает пароль без отображения. Используется значение `user_producer` из локального `certs/stores/kafka-server.jaas.conf`. [Настройки продюсера Kafka 3.9](https://kafka.apache.org/39/configuration/producer-configs/)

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
