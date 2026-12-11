import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

@Slf4j
public class MessageConsumer {
    public static void main(String[] args) {
        Properties props = KafkaClientConfig.createProperties();
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "single-group");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "6000");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1);

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList("messages"));

            while (true) {
                ConsumerRecords<String, String> records;

                try {
                    records = consumer.poll(Duration.ofMillis(100));
                } catch (SerializationException ex) {
                    log.error("Cannot deserialize message", ex);
                    continue;
                }

                for (ConsumerRecord<String, String> record : records) {
                    log.info(
                        "Message received: key = {}, value = {}, partition = {}, offset = {}",
                        record.key(),
                        record.value() == null ? null : record.value(),
                        record.partition(),
                        record.offset()
                    );
                }
            }
        }
    }
}
