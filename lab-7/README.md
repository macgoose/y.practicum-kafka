# Практическая работа 7. Kafka в Yandex Cloud

## Задание 1. Развёртывание Kafka-кластера

Кластер `kafka901` создан через консоль Yandex Cloud в сервисе Managed Service for Apache Kafka® с помощью расширенной настройки. Для учебного стенда выбран один брокер, т.к для 3 требуется расширение гранта.

| Параметр | Значение |
|---|---|
| Имя кластера | `kafka901` |
| Идентификатор кластера | `c9q98multm4emk1sndsb` |
| FQDN кластера | `c-c9q98multm4emk1sndsb.mdb.yandexcloud.net` |
| Окружение | `PRESTABLE` |
| Версия Kafka, выбранная при создании | `4.2` |
| Брокеры | 1 брокер в зоне `ru-central1-d` |
| Класс хоста | `s4a-c2-m8` (`standard`, AMD Zen 4) |
| CPU и память на брокер | 2 vCPU (100%) и 8 ГБ RAM |
| Хранилище на брокер | 1 сетевой SSD (`network-ssd`) на 100 ГБ |
| Показатели диска в консоли | Чтение и запись — по 4000 IOPS и 60 МБ/с |
| Автоматическое увеличение хранилища | Выключено |
| Сеть и подсеть | `default`, `default-ru-central1-d` |
| Группа безопасности | Группа сети по умолчанию |
| Публичный доступ | Включён |
| Schema Registry | Включён |
| Kafka REST API | Включён |
| Kafka UI | Выключен |
| Техническое обслуживание | В любое время (UTC) |
| Шифрование дисков и защита от удаления | Выключены |

### Топик `topic-1`

| Параметр | Значение |
|---|---|
| Число партиций | 1 |
| Коэффициент репликации | 1 |
| Политика очистки (`cleanup.policy`) | `delete` |
| Срок хранения (`retention.ms`) | `86400000` мс (24 часа) |
| Размер сегмента (`segment.bytes`) | `134217728` байт (128 МиБ) |

### Пользователь Kafka

В форме создания пользователя `lab-7-user` выбран шаблон `*` для всех топиков (сознательно).

### Schema Registry

1. Создана [Avro-схема](schema/topic-1-value.avsc) для значения сообщения в `topic-1`. Запись `lab7.kafka.LabMessage` содержит два строковых поля, `id` и `message`.
2. После выдачи прав пользователю `lab-7-user` зарегистрировали схему запросом `POST /subjects/topic-1-value/versions`. Реестр вернул ID `1`.
3. Проверили регистрацию GET-запросом. Реестр вернул субъект `topic-1-value` [Результат](Скриншот%20ответа%20вызова%20GET%20subjects.png)

### Вывод команды kafka-topics.sh --describe.

Был выполнен с использованием скачанного https://archive.apache.org/dist/kafka/4.3.1/kafka_2.13-4.3.1.tgz
и [client.properties](client.properties)

Пароли и логин намеренно оставлены открытыми (не критично)

```bash
Topic: topic-1  TopicId: 6MurMnZSRf-Bm8Ppcyk6SQ PartitionCount: 1       ReplicationFactor: 1    Configs: min.insync.replicas=1,cleanup.policy=delete,flush.ms=86400000,follower.replication.throttled.replicas=*,segment.bytes=134217728
Topic: topic-1  Partition: 0    Leader: 1       Replicas: 1     Isr: 1  Elr:    LastKnownElr:
```

### Проверка отправки и чтения сообщений

[Java-продюсер](src/main/java/lab7/kafka/MessageProducer.java) кодирует сообщение по зарегистрированной Avro-схеме и печатает партицию и offset после подтверждения брокера. [Java-консьюмер](src/main/java/lab7/kafka/MessageConsumer.java) читает запись по этим координатам и декодирует её через Schema Registry. Оба клиента используют `SASL_SSL` с `SCRAM-SHA-512` и проверяют сертификат брокера.

Перед отправкой, необходимо установить сертификат CA Yandex:

```bash
curl -fsS https://storage.yandexcloud.net/cloud-certs/RootCA.pem -o /tmp/yandex-cloud-root-ca.pem
```

Для сборки нужны JDK 17 или новее и Maven. Из каталога `lab-7` собери JAR и укажите путь к сертификату, скачанному на предыдущем шаге:

```bash
mvn package
export KAFKA_CA_CERT=/tmp/yandex-cloud-root-ca.pem
java -cp target/lab7-kafka-clients.jar lab7.kafka.MessageProducer 'Проверка передачи через Kafka'
```

Передайте консьюмеру `partition` и `offset` из вывода продюсера. Например, для партиции `0` и offset `2`:

```bash
java -cp target/lab7-kafka-clients.jar lab7.kafka.MessageConsumer 0 2
```

Каждый клиент запрашивает пароль пользователя `lab-7-user` без отображения ввода. При запуске без терминала передайте пароль через `KAFKA_SASL_PASSWORD`.

Скриншот логов продюсера и консьюмера, показывающие успешную работу с облачным кластером -  [Результат](Логи%20продюсера%20и%20консьюмера.png)
