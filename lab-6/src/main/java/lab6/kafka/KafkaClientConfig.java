package lab6.kafka;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.SslConfigs;

import java.io.Console;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Properties;

final class KafkaClientConfig {
    private KafkaClientConfig() {
    }

    static Properties forUser(String username) {
        return forUser(username, readPassword(username));
    }

    static Properties forUser(String username, String password) {
        Path caCertificate = Path.of(System.getenv().getOrDefault("KAFKA_CA_CERT", "certs/ca.crt"));
        if (!Files.isRegularFile(caCertificate) || !Files.isReadable(caCertificate)) {
            throw new IllegalStateException("Cannot read CA certificate: " + caCertificate.toAbsolutePath());
        }

        Properties config = new Properties();
        config.setProperty(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, System.getenv().getOrDefault(
                "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092,localhost:9093,localhost:9094"));
        config.setProperty(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL");
        config.setProperty(SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG, "PEM");
        config.setProperty(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, caCertificate.toString());
        config.setProperty(SslConfigs.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG, "HTTPS");
        config.setProperty(SaslConfigs.SASL_MECHANISM, "PLAIN");
        config.setProperty(SaslConfigs.SASL_JAAS_CONFIG,
                "org.apache.kafka.common.security.plain.PlainLoginModule required "
                        + "username=\"" + username + "\" password=\""
                        + password.replace("\\", "\\\\").replace("\"", "\\\"") + "\";");
        return config;
    }

    private static String readPassword(String username) {
        String password = System.getenv("KAFKA_SASL_PASSWORD");
        if (password == null) {
            Console console = System.console();
            if (console == null) {
                throw new IllegalStateException("Set KAFKA_SASL_PASSWORD when running without a terminal.");
            }
            char[] input = console.readPassword("Kafka password for %s: ", username);
            if (input != null) {
                password = new String(input);
                Arrays.fill(input, '\0');
            }
        }
        if (password == null || password.isEmpty()) {
            throw new IllegalArgumentException("Kafka password for " + username + " is required.");
        }
        return password;
    }
}
