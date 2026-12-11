import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;

@Slf4j
public class MessageProducer {

    public static void main(String[] args) {
        Properties properties = KafkaClientConfig.createProperties();
        properties.put(ProducerConfig.CLIENT_ID_CONFIG, "producer-1");
        properties.put(ProducerConfig.ACKS_CONFIG, "1");
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        properties.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120_000);


        try (KafkaProducer<String, String> producer = new KafkaProducer<>(properties)) {
            ProducerRecord<String, String> record = new ProducerRecord<>("messages", "msg-1");
            producer.send(record, (metadata, exception) -> {
                if (exception == null) {
                    log.info(
                        "Sent: topic={}, partition={}, offset={} value={}",
                        metadata.topic(), metadata.partition(), metadata.offset(), record.value()
                    );

                    return;
                }

                log.error("Error while sending", exception);
            });
        }
    }
}
