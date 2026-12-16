package lab6.kafka;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.GroupAuthorizationException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class AclCheck {
    private static final String ALLOWED_TOPIC = "topic-1";
    private static final String DENIED_TOPIC = "topic-2";
    private static final String ALLOWED_GROUP = "lab6-consumers";
    private static final String DENIED_GROUP = "lab6-acl-check-denied";
    private static final Duration CHECK_TIMEOUT = Duration.ofSeconds(20);

    private AclCheck() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 0) {
            throw new IllegalArgumentException("Usage: AclCheck");
        }

        String jaas = Files.readString(Path.of("certs/stores/kafka-server.jaas.conf"));
        String consumerPassword = password(jaas, "consumer");
        Properties producerConfig = KafkaClientConfig.forUser("producer", password(jaas, "producer"));
        String marker = "ACL check " + UUID.randomUUID();
        RecordMetadata sent = MessageProducer.send(producerConfig, ALLOWED_TOPIC, marker);
        MessageProducer.send(producerConfig, DENIED_TOPIC, marker);
        System.out.printf("PASS: producer wrote to %s and %s%n", ALLOWED_TOPIC, DENIED_TOPIC);

        checkAllowed(consumerPassword, sent, marker);
        checkTopicDenied(consumerPassword);
        checkGroupDenied(consumerPassword);
    }

    private static void checkAllowed(String password, RecordMetadata sent, String marker) {
        TopicPartition partition = new TopicPartition(sent.topic(), sent.partition());
        try (KafkaConsumer<String, String> consumer = consumer(password, ALLOWED_GROUP)) {
            consumer.subscribe(List.of(ALLOWED_TOPIC), new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                }

                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                    if (partitions.contains(partition)) {
                        consumer.seek(partition, sent.offset());
                    }
                }
            });

            long deadline = System.nanoTime() + CHECK_TIMEOUT.toNanos();
            while (System.nanoTime() < deadline) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofSeconds(1))) {
                    if (record.partition() == sent.partition() && record.offset() == sent.offset()
                            && marker.equals(record.value())) {
                        System.out.printf("PASS: %s read the probe from %s%n", ALLOWED_GROUP, ALLOWED_TOPIC);
                        return;
                    }
                }
            }
        }
        throw new IllegalStateException("Timed out reading the probe from " + ALLOWED_TOPIC
                + " with group " + ALLOWED_GROUP + ". Run the check without other consumers in that group.");
    }

    private static void checkTopicDenied(String password) {
        try {
            pollForDenial(password, DENIED_TOPIC, ALLOWED_GROUP);
        } catch (TopicAuthorizationException expected) {
            if (!expected.unauthorizedTopics().contains(DENIED_TOPIC)) {
                throw expected;
            }
            System.out.printf("PASS: %s returned for %s%n", expected.getClass().getSimpleName(), DENIED_TOPIC);
        }
    }

    private static void checkGroupDenied(String password) {
        try {
            pollForDenial(password, ALLOWED_TOPIC, DENIED_GROUP);
        } catch (GroupAuthorizationException expected) {
            if (!DENIED_GROUP.equals(expected.groupId())) {
                throw expected;
            }
            System.out.printf("PASS: %s returned for %s%n", expected.getClass().getSimpleName(), DENIED_GROUP);
        }
    }

    private static void pollForDenial(String password, String topic, String group) {
        try (KafkaConsumer<String, String> consumer = consumer(password, group)) {
            consumer.subscribe(List.of(topic));
            long deadline = System.nanoTime() + CHECK_TIMEOUT.toNanos();
            while (System.nanoTime() < deadline) {
                if (!consumer.poll(Duration.ofSeconds(1)).isEmpty()) {
                    throw new IllegalStateException("Unexpected read access to " + topic + " for group " + group);
                }
            }
        }
        throw new IllegalStateException("Timed out waiting for an ACL denial on " + topic + " for group " + group);
    }

    private static KafkaConsumer<String, String> consumer(String password, String group) {
        Properties config = KafkaClientConfig.forUser("consumer", password);
        config.setProperty(ConsumerConfig.GROUP_ID_CONFIG, group);
        config.setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        config.setProperty(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, "false");
        return new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer());
    }

    private static String password(String jaas, String user) {
        Matcher match = Pattern.compile("(?m)^\\h*user_" + user + "=\"([0-9a-f]+)\";?\\h*$").matcher(jaas);
        if (!match.find()) {
            throw new IllegalStateException("Missing credentials for " + user + " in the lab JAAS file.");
        }
        return match.group(1);
    }
}
