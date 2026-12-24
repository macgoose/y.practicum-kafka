package lab7.kafka;

import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.List;
import java.util.Properties;

public final class MessageConsumer {
    public static void main(String[] args) {
        if (args.length != 2) {
            throw new IllegalArgumentException("Передай partition и offset из вывода продюсера.");
        }
        int partition = Integer.parseInt(args[0]);
        long offset = Long.parseLong(args[1]);
        if (partition < 0 || offset < 0) {
            throw new IllegalArgumentException("Partition и offset должны быть неотрицательными.");
        }

        Properties config = KafkaClientConfig.load();
        config.setProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        config.setProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class.getName());
        config.setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        config.setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
        config.setProperty(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "1");

        TopicPartition source = new TopicPartition(KafkaClientConfig.TOPIC, partition);
        try (KafkaConsumer<String, GenericRecord> consumer = new KafkaConsumer<>(config)) {
            consumer.assign(List.of(source));
            consumer.seek(source, offset);

            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            long remaining;

            while ((remaining = deadline - System.nanoTime()) > 0) {
                for (ConsumerRecord<String, GenericRecord> record : consumer.poll(Duration.ofNanos(remaining))) {
                    if (record.offset() != offset) {
                        throw new IllegalStateException("Ожидался offset " + offset + ", получен " + record.offset());
                    }
                    KafkaClientConfig.printRecord("consumed", record.partition(), record.offset(), record.value());
                    return;
                }
            }

            throw new IllegalStateException("Kafka не вернула сообщение за 20 секунд.");
        }
    }
}
