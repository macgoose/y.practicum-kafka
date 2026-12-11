import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.SslConfigs;

import java.util.Properties;

final class KafkaClientConfig {
    private KafkaClientConfig() {
    }

    static Properties createProperties() {
        Properties properties = new Properties();
        properties.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL");
        properties.put(
            CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG,
            System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9093")
        );

        properties.put(
            SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG,
            "/home/mcagoose/Documents/Projects/y.practicum-kafka/ca-work/kafka-1-creds/kafka-1.truststore.jks"
        );

        properties.put(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, "password");
        properties.put(SaslConfigs.SASL_MECHANISM, "PLAIN");

        String password = System.getenv().getOrDefault("KAFKA_SASL_PASSWORD", "admin-secret");
        String jaasPassword = password.replace("\\", "\\\\").replace("\"", "\\\"");

        properties.put(
            SaslConfigs.SASL_JAAS_CONFIG,
            "org.apache.kafka.common.security.plain.PlainLoginModule required " +
            "username=\"admin\" password=\"" + jaasPassword + "\";"
        );

        return properties;
    }
}
