package lab7.kafka;

import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

import java.io.InputStream;
import java.util.Objects;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

public final class MessageProducer {
    public static void main(String[] args) throws Exception {
        if (args.length != 1) {
            throw new IllegalArgumentException("Передай текст сообщения одним аргументом.");
        }

        GenericRecord value;
        try (
            InputStream schemaFile = Objects.requireNonNull(
                MessageProducer.class.getResourceAsStream("/schema/topic-1-value.avsc"),
                "В JAR отсутствует схема topic-1-value.avsc"
            )
        ) {
            value = new GenericData.Record(new Schema.Parser().parse(schemaFile));
        }

        value.put("id", UUID.randomUUID().toString());
        value.put("message", args[0]);

        Properties config = KafkaClientConfig.load();
        config.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        config.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class.getName());
        config.setProperty(ProducerConfig.ACKS_CONFIG, "all");
        config.setProperty(ProducerConfig.MAX_BLOCK_MS_CONFIG, "15000");
        config.setProperty(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "10000");
        config.setProperty(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "15000");
        config.setProperty("auto.register.schemas", "false");

        try (KafkaProducer<String, GenericRecord> producer = new KafkaProducer<>(config)) {
            RecordMetadata sent = producer
                .send(new ProducerRecord<>(KafkaClientConfig.TOPIC, value))
                .get(20, TimeUnit.SECONDS);

            KafkaClientConfig.printRecord("produced", sent.partition(), sent.offset(), value);
        }
    }
}
