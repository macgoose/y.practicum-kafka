package lab5.cdc;

import java.time.Duration;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

public class CdcConsumer {
    private static final Duration POLL_TIMEOUT = Duration.ofSeconds(1);
    private static final Duration ASSIGNMENT_TIMEOUT = Duration.ofSeconds(60);
    private static final Duration IDLE_TIMEOUT = Duration.ofSeconds(10);

    public static void main(String[] args) {
        System.out.println("Start consuming");
        Properties config = new Properties();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"));
        config.put(ConsumerConfig.GROUP_ID_CONFIG,
                System.getenv().getOrDefault("KAFKA_GROUP_ID", "practice5-cdc-reader"));
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false);
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(config)) {
            consumer.subscribe(List.of("appdb_cdc.public.users", "appdb_cdc.public.orders"));

            int recordCount = 0;
            boolean hasAssignment = false;
            long lastActivity = System.nanoTime();
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(POLL_TIMEOUT);
                long now = System.nanoTime();
                boolean partitionsAssigned = !consumer.assignment().isEmpty();
                if (hasAssignment != partitionsAssigned || !records.isEmpty()) {
                    lastActivity = now;
                    hasAssignment = partitionsAssigned;
                }

                long elapsed = now - lastActivity;
                if (!hasAssignment && elapsed >= ASSIGNMENT_TIMEOUT.toNanos()) {
                    throw new IllegalStateException("No CDC partitions assigned within "
                            + ASSIGNMENT_TIMEOUT.toSeconds()
                            + " seconds. Check that Kafka is reachable and the Debezium connector has created the CDC topics.");
                }
                if (hasAssignment && elapsed >= IDLE_TIMEOUT.toNanos()) {
                    break;
                }
                records.forEach(record -> System.out.printf(
                    "%s partition=%d offset=%d key=%s value=%s%n",
                    record.topic(), record.partition(), record.offset(),
                    record.key(), record.value()
                ));
                recordCount += records.count();
            }
            System.out.printf("Records %d%n", recordCount);
        }

        System.out.println("End consuming");
    }
}
