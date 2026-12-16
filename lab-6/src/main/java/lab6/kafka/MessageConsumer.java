package lab6.kafka;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.List;
import java.util.Properties;

public final class MessageConsumer {
    private MessageConsumer() {
    }

    public static void main(String[] args) {
        if (args.length != 1) {
            throw new IllegalArgumentException("Usage: MessageConsumer <topic>");
        }

        String topic = args[0];
        Properties config = KafkaClientConfig.forUser("consumer");
        config.setProperty(ConsumerConfig.GROUP_ID_CONFIG, "lab6-consumers");
        config.setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        config.setProperty(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "1");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(
                config, new StringDeserializer(), new StringDeserializer())) {
            consumer.subscribe(List.of(topic));
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (System.nanoTime() < deadline) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofSeconds(1))) {
                    System.out.printf("Received from %s, partition %d, offset %d: %s%n",
                            record.topic(), record.partition(), record.offset(), record.value());
                    consumer.commitSync(Duration.ofSeconds(5));
                    return;
                }
            }
        }
        throw new IllegalStateException("No message received from " + topic + " within 20 seconds.");
    }
}
