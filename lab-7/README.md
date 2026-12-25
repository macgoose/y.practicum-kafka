# Практическая работа 7. Kafka в Yandex Cloud

- [Необходимое для запуска](#необходимое-для-запуска)
- [Краткое описание выполненных шагов](#краткое-описание-выполненных-шагов)
- [Задача 1. Развёртывание и настройка Kafka-кластера](#задача-1-развёртывание-и-настройка-kafka-кластера)
- [Задача 2. Интеграция Kafka и Apache NiFi](#задача-2-интеграция-kafka-и-apache-nifi)
- [Как расширить кластер до трёх брокеров](#как-расширить-кластер-до-трёх-брокеров)

## Необходимое для запуска

- Доступ к кластеру `kafka901` в Yandex Cloud и пароль пользователя Kafka `lab-7-user`.
- JDK 17 или новее и Maven для сборки Java-клиентов.
- Podman с поддержкой Compose для запуска NiFi.

Команды выполняются из каталога `lab-7`. Дистрибутив Kafka CLI 4.2.2 распаковывается локально в `kafka_2.13-4.2.2`. Этот каталог указан в `.gitignore`.

```bash
curl -fsSL https://archive.apache.org/dist/kafka/4.2.2/kafka_2.13-4.2.2.tgz | tar -xz

curl -fsSL https://storage.yandexcloud.net/cloud-certs/RootCA.pem \
  -o /tmp/yandex-cloud-root-ca.pem
export KAFKA_CA_CERT=/tmp/yandex-cloud-root-ca.pem
```

Kafka CLI и Java-консьюмер задачи 2 используют [client.properties](client.properties). При запуске на другом компьютере укажите в нём путь и тип локального хранилища доверенных сертификатов. Java-клиенты задачи 1 используют сертификат из `KAFKA_CA_CERT` и запрашивают пароль в терминале. Для запуска без терминала используйте переменную `KAFKA_SASL_PASSWORD`.

## Краткое описание выполненных шагов

1. Развёрнут кластер Kafka в Yandex Cloud. Настроены пользователь Kafka, топик `topic-1` и хранение сообщений.
2. В Schema Registry зарегистрирована Avro-схема. Отправка и чтение записей проверены Java-клиентами.
3. NiFi запущен в Podman и подключён к Kafka. Передача записей в `topic-nifi` подтверждена журналом NiFi и консольным консьюмером.

## Задача 1. Развёртывание и настройка Kafka-кластера

### Аппаратные ресурсы

Учебный стенд использует один брокер в рамках доступного гранта.

| Параметр | Значение |
|---|---|
| Брокеры | 1 брокер в зоне `ru-central1-d` |
| Класс хоста | `s4a-c2-m8` (`standard`, AMD Zen 4) |
| CPU и память на брокер | 2 vCPU (100%) и 8 ГБ RAM |
| Хранилище на брокер | 1 сетевой SSD (`network-ssd`) на 100 ГБ |
| Показатели диска в консоли | Чтение и запись — по 4000 IOPS и 60 МБ/с |
| Автоматическое увеличение хранилища | Выключено |

### Скрипт конфигурации

[configure-cluster.sh](configure-cluster.sh) проверяет настройки существующего кластера и топика. Для конфигурации с тремя брокерами скрипт задаёт `topic-1` фактор репликации `3` и сохраняет три партиции. Команды запуска приведены в разделе [Как расширить кластер до трёх брокеров](#как-расширить-кластер-до-трёх-брокеров).

### Параметры кластера

| Параметр | Значение |
|---|---|
| Сервис | Yandex Managed Service for Apache Kafka® |
| Имя кластера | `kafka901` |
| Идентификатор кластера | `c9q98multm4emk1sndsb` |
| FQDN кластера | `c-c9q98multm4emk1sndsb.mdb.yandexcloud.net` |
| Окружение | `PRESTABLE` |
| Версия Kafka, выбранная при создании | `4.2` |
| Сеть и подсеть | `default`, `default-ru-central1-d` |
| Группа безопасности | Группа сети по умолчанию |
| Публичный доступ | Включён |
| Schema Registry | Включён |
| Kafka REST API | Включён |
| Kafka UI | Выключен |
| Техническое обслуживание | В любое время (UTC) |
| Шифрование дисков и защита от удаления | Выключены |

Для пользователя `lab-7-user` задан шаблон доступа `*` для всех топиков.

### Schema Registry

Для значения `topic-1` зарегистрирована [Avro-схема](schema/topic-1-value.avsc). Запись `lab7.kafka.LabMessage` содержит строковые поля `id` и `message`. Schema Registry вернул идентификатор схемы `1`.

Запросы проверки выполнены к облачному Schema Registry кластера `kafka901`. Используются те же пути `/subjects`, что и в примерах с `localhost:8081` из задания.

```bash
SCHEMA_REGISTRY_URL=https://c-c9q98multm4emk1sndsb.mdb.yandexcloud.net

curl -fsS --cacert "$KAFKA_CA_CERT" --user lab-7-user \
  "$SCHEMA_REGISTRY_URL/subjects"

curl -fsS --cacert "$KAFKA_CA_CERT" --user lab-7-user -X GET \
  "$SCHEMA_REGISTRY_URL/subjects/topic-1-value/versions"
```

- `GET /subjects` вернул `topic-1-value`. [Скриншот ответа](evidence/Скриншот%20ответа%20вызова%20GET%20subjects.png)
- `GET /subjects/topic-1-value/versions` вернул `[1]`. [Скриншот ответа](evidence/Скриншот%20ответа%20вызова%20GET%20subjects%20version.png.png)

### Топик `topic-1` и вывод `kafka-topics.sh --describe`

| Параметр | Значение |
|---|---|
| Число партиций | 3 |
| Коэффициент репликации | 1 |
| Политика очистки (`cleanup.policy`) | `delete` |
| Срок хранения (`retention.ms`) | `86400000` мс (24 часа) |
| Размер сегмента (`segment.bytes`) | `134217728` байт (128 МиБ) |

```bash
./kafka_2.13-4.2.2/bin/kafka-topics.sh \
  --bootstrap-server c-c9q98multm4emk1sndsb.mdb.yandexcloud.net:9091 \
  --command-config client.properties \
  --describe --topic topic-1
```

```text
Topic: topic-1	TopicId: 6MurMnZSRf-Bm8Ppcyk6SQ	PartitionCount: 3	ReplicationFactor: 1	Configs: min.insync.replicas=1,cleanup.policy=delete,follower.replication.throttled.replicas=*,segment.bytes=134217728,retention.ms=86400000
	Topic: topic-1	Partition: 0	Leader: 1	Replicas: 1	Isr: 1	Elr: 	LastKnownElr:
	Topic: topic-1	Partition: 1	Leader: 1	Replicas: 1	Isr: 1	Elr: 	LastKnownElr:
	Topic: topic-1	Partition: 2	Leader: 1	Replicas: 1	Isr: 1	Elr: 	LastKnownElr:
```

### Код продюсера и консьюмера

- [MessageProducer.java](exchager-task-1/src/main/java/lab7/kafka/MessageProducer.java)
- [MessageConsumer.java](exchager-task-1/src/main/java/lab7/kafka/MessageConsumer.java)

### Подтверждение отправки и чтения

На одном снимке видны лог успешной отправки продюсером и лог чтения той же записи консьюмером. [Скриншот логов](evidence/Логи%20продюсера%20и%20консьюмера.png)

## Задача 2. Интеграция Kafka и Apache NiFi

NiFi 1.21.0 читает [входной JSONL-файл](nifi_data/messages.jsonl). Процессор `PublishKafka_2_6` отправляет каждую строку отдельным сообщением в `topic-nifi`. Успешные отправки фиксирует `LogAttribute`. При ошибке `PutFile` сохраняет содержимое файла в `nifi_data/failed/<uuid>/`. Если запись на диск завершается ошибкой, FlowFile остаётся в очереди на повторную попытку.

### Запущенные сервисы

- [Скриншот `podman ps`](evidence/podman-ps.png) с запущенным контейнером NiFi.
- [Скриншот потока NiFi](evidence/nifi-flow.png) после успешной передачи файла.

### Конфигурационные файлы и запуск

- [docker-compose.yaml](docker-compose.yaml) запускает NiFi и подключает каталог `nifi_data`.
- [nifi-flow.json](nifi-flow.json) содержит поток `GetFile → PublishKafka_2_6`, ветки `success` и `failure`, а также SSL-сервис.
- [Truststore PKCS12](nifi_data/yandex-kafka-truststore.p12) содержит публичный CA Yandex.

```bash
mkdir -p nifi_data/inbox
podman compose up -d
```

В [интерфейсе NiFi](http://localhost:8080/nifi/) импортируйте поток. Задайте пароль пользователя Kafka в `PublishKafka_2_6` и пароль `changeit` для truststore в `StandardSSLContextService`. Включите SSL-сервис, запустите поток и положите копию входного файла в `inbox`. После чтения `GetFile` удаляет эту копию.

```bash
cp nifi_data/messages.jsonl nifi_data/inbox/
```

### Топик `topic-nifi`

| Параметр | Значение |
|---|---|
| Число партиций | 3 |
| Коэффициент репликации | 1 |
| Политика очистки (`cleanup.policy`) | `delete` |
| Срок хранения (`retention.ms`) | `86400000` мс (24 часа) |
| Размер сегмента (`segment.bytes`) | `134217728` байт (128 МиБ) |

```bash
./kafka_2.13-4.2.2/bin/kafka-topics.sh \
  --bootstrap-server c-c9q98multm4emk1sndsb.mdb.yandexcloud.net:9091 \
  --command-config client.properties \
  --describe --topic topic-nifi
```

```text
Topic: topic-nifi	TopicId: Ziih0l4zRAmMEKlZTd_vBQ	PartitionCount: 3	ReplicationFactor: 1	Configs: min.insync.replicas=1,cleanup.policy=delete,follower.replication.throttled.replicas=*,segment.bytes=134217728,retention.ms=86400000
	Topic: topic-nifi	Partition: 0	Leader: 1	Replicas: 1	Isr: 1	Elr: 	LastKnownElr:
	Topic: topic-nifi	Partition: 1	Leader: 1	Replicas: 1	Isr: 1	Elr: 	LastKnownElr:
	Topic: topic-nifi	Partition: 2	Leader: 1	Replicas: 1	Isr: 1	Elr: 	LastKnownElr:
```

### Код консьюмера

[NifiConsumer.java](consumer-task-2/src/main/java/lab7/kafka/NifiConsumer.java)

### Логи успешной передачи

- [Вывод `kafka-console-consumer.sh`](evidence/kafka-console-consumer-success.txt) показывает две прочитанные записи из партиции `0` со смещениями `3` и `4`.
- [Журнал NiFi](evidence/nifi-app-success.txt) фиксирует успешную отправку двух записей за тот же прогон. `LogAttribute` записал имя файла `messages-evidence-02f1a0e8.jsonl` и атрибут `msg.count=2`.

Проверка с недоступным брокером подтвердила, что `PutFile` сохраняет исходный JSONL. Сохранённые 127 байт совпали с входным файлом.

```bash
./kafka_2.13-4.2.2/bin/kafka-console-consumer.sh \
  --bootstrap-server c-c9q98multm4emk1sndsb.mdb.yandexcloud.net:9091 \
  --command-config client.properties \
  --topic topic-nifi \
  --partition 0 \
  --offset 3 \
  --max-messages 2 \
  --timeout-ms 15000 \
  --isolation-level read_committed \
  --formatter-property print.partition=true \
  --formatter-property print.offset=true
```

## Как расширить кластер до трёх брокеров

Для расширения нужны настроенный Yandex Cloud CLI (`yc`) и доступная квота. Кластер `kafka901` использует одну зону доступности `ru-central1-d`, поэтому `--brokers-count 3` даёт три брокера в кластере.

```bash
./configure-cluster.sh --check
./configure-cluster.sh --apply
```

Режим `--check` выводит список хостов и настройки `topic-1`. Режим `--apply` увеличивает число брокеров до трёх. Когда все три брокера доступны, скрипт выставляет фактор репликации `3` для `topic-1` при текущем количестве партиций `3`. [Настройка кластера](https://yandex.cloud/ru/docs/managed-kafka/operations/cluster-update) · [Настройка топиков](https://yandex.cloud/ru/docs/managed-kafka/operations/cluster-topics)

Для проверки повторите `kafka-topics.sh --describe --topic topic-1` с параметрами подключения из задачи 1. После назначения и синхронизации реплик в выводе ожидаются `PartitionCount: 3`, `ReplicationFactor: 3` и три ID брокеров в `Replicas` и `Isr` каждой партиции.
