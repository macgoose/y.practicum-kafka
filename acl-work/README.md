# Практикум Kafka ACL

Стенд запускает отдельные KRaft-контроллер и брокер. На обоих включён `StandardAuthorizer`. Служебные и клиентские подключения используют `SASL_SSL` с механизмом `PLAIN`. Учётные данные сервера заданы в `kafka_server_jaas.conf`.

## Запуск

Выполни из каталога `acl-work`:

```bash
sh generate-tls.sh
podman-compose up -d
```

Скрипту нужны OpenSSL и `keytool` из JDK. Он создаёт локальный CA и хранилища сертификатов в `.tls/`. Сертификат брокера подходит для имён `kafka` внутри Compose и `localhost` с хоста. Порт брокера на хосте — `19092`, [Kafbat UI](http://localhost:18080) доступен на порту `18080`.

Пароли в файлах предназначены для локального стенда. У `admin` есть права суперпользователя. У `user` есть только права, выданные через ACL.

## Создание топика и выдача прав

Выполни в Bash. Функции ниже используют клиентские конфиги, смонтированные в контейнер Kafka.

```bash
kafka_cli() {
  local tool=$1
  shift
  podman exec -i acl-work_kafka_1 "/opt/kafka/bin/$tool.sh" \
    --bootstrap-server kafka:29092 "$@"
}

admin=/etc/kafka/acl-work/adminclient-configs.conf
user=/etc/kafka/acl-work/userclient-configs.conf

acl() {
  kafka_cli kafka-acls --command-config "$admin" "$@"
}

kafka_cli kafka-metadata-quorum --command-config "$admin" describe --status

kafka_cli kafka-topics --command-config "$admin" --create --if-not-exists \
  --topic test --partitions 1 --replication-factor 1

acl --add --allow-principal User:user --operation Read --operation Write --topic test
acl --add --allow-principal User:user --operation Read --group lesson-reader
acl --list --topic test
```

В списке ACL топика появятся `Read` и `Write` для `User:user`. Право `Read` на группу `lesson-reader` позволяет консьюмеру вступить в эту группу.

```bash
produce() {
  printf '%s\n' "$1" | kafka_cli kafka-console-producer --producer.config "$user" \
    --topic test --sync --producer-property enable.idempotence=false \
    --producer-property max.block.ms=5000
}

read_one() {
  kafka_cli kafka-console-consumer --consumer.config "$user" \
    --topic test --group lesson-reader --from-beginning --max-messages 1 \
    --consumer-property enable.auto.commit=false --timeout-ms 15000
}

produce 'before revoke'
read_one
```

Продюсер должен завершить отправку без ошибки. В упражнении идемпотентность отключена, чтобы после отзыва `Write` ошибка относилась к топику. Консьюмер выведет первое сообщение в топике. Автосохранение offsets отключено для этой команды, поэтому её можно повторять для проверки чтения.

## Отзыв и возврат права записи

```bash
acl --remove --force --allow-principal User:user --operation Write --topic test
acl --list --topic test

produce 'blocked during revoke'
read_one

acl --add --allow-principal User:user --operation Write --topic test
produce 'after restore'
acl --list --topic test
```

После отзыва `Write` продюсер получит `TopicAuthorizationException`, а консьюмер прочитает сообщение. После возврата `Write` сообщение `after restore` появится в топике. Его можно увидеть во вкладке сообщений топика `test` в UI.
