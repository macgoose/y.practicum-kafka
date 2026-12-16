package lab6.kafka;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;
import java.util.concurrent.ExecutionException;

public final class MessageProducer {
    private MessageProducer() {
    }

    public static void main(String[] args) throws ExecutionException, InterruptedException {
        if (args.length != 2) {
            throw new IllegalArgumentException("Usage: MessageProducer <topic> <message>");
        }

        RecordMetadata metadata = send(KafkaClientConfig.forUser("producer"), args[0], args[1]);
        System.out.printf("Sent to %s, partition %d, offset %d%n",
                metadata.topic(), metadata.partition(), metadata.offset());
    }

    static RecordMetadata send(Properties config, String topic, String message)
            throws ExecutionException, InterruptedException {
        config.setProperty(ProducerConfig.ACKS_CONFIG, "all");
        config.setProperty(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        config.setProperty(ProducerConfig.MAX_BLOCK_MS_CONFIG, "10000");
        config.setProperty(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "5000");
        config.setProperty(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "15000");

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(
                config, new StringSerializer(), new StringSerializer())) {
            return producer.send(new ProducerRecord<>(topic, message)).get();
        }
    }
}
