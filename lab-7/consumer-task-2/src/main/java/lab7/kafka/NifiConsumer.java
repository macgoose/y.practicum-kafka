package lab7.kafka;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.UUID;

public final class NifiConsumer {
    private static final String TOPIC = "topic-nifi";
    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    private NifiConsumer() {
    }

    public static void main(String[] args) throws IOException {
        if (args.length < 2 || args.length > 3) {
            throw new IllegalArgumentException("Укажите <bootstrap-server> <client.properties> [число сообщений]");
        }
        int maxMessages = args.length == 3 ? Integer.parseInt(args[2]) : 2;
        if (maxMessages < 1) {
            throw new IllegalArgumentException("Число сообщений должно быть положительным");
        }

        Properties config = new Properties();
        try (var input = Files.newInputStream(Path.of(args[1]))) {
            config.load(input);
        }
        config.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, args[0]);
        config.setProperty(ConsumerConfig.GROUP_ID_CONFIG, "lab7-nifi-" + UUID.randomUUID());
        config.setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

        try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer())) {
            consumer.subscribe(List.of(TOPIC));
            long deadline = System.nanoTime() + TIMEOUT.toNanos();
            int received = 0;
            long remaining = deadline - System.nanoTime();
            while (remaining > 0) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofNanos(remaining))) {
                    System.out.printf("topic=%s partition=%d offset=%d value=%s%n",
                            record.topic(), record.partition(), record.offset(), record.value());
                    if (++received == maxMessages) {
                        return;
                    }
                }
                remaining = deadline - System.nanoTime();
            }
            throw new IllegalStateException("Получено сообщений: " + received + " из " + maxMessages);
        }
    }
}
