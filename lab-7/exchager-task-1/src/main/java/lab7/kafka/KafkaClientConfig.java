package lab7.kafka;

import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.SslConfigs;

import java.io.Console;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Properties;

final class KafkaClientConfig {
    static final String TOPIC = "topic-1";
    private static final String CLUSTER_HOST = "c-c9q98multm4emk1sndsb.mdb.yandexcloud.net";

    private KafkaClientConfig() {
    }

    static Properties load() {
        Path certificate = Path.of(System.getenv().getOrDefault("KAFKA_CA_CERT", "RootCA.pem"));
        if (!Files.isRegularFile(certificate) || !Files.isReadable(certificate)) {
            throw new IllegalArgumentException("Укажи KAFKA_CA_CERT: не удалось прочитать " + certificate);
        }

        String user = System.getenv().getOrDefault("KAFKA_USER", "lab-7-user");
        String password = readPassword(user);
        Properties config = new Properties();
        config.setProperty(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, System.getenv().getOrDefault(
                "KAFKA_BOOTSTRAP_SERVERS", CLUSTER_HOST + ":9091"));
        config.setProperty(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL");
        config.setProperty(SaslConfigs.SASL_MECHANISM, "SCRAM-SHA-512");
        config.setProperty(SaslConfigs.SASL_JAAS_CONFIG,
                "org.apache.kafka.common.security.scram.ScramLoginModule required "
                        + "username=" + quoteJaas(user) + " password=" + quoteJaas(password) + ";");
        config.setProperty(SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG, "PEM");
        config.setProperty(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, certificate.toString());

        config.setProperty("schema.registry.url", System.getenv().getOrDefault(
                "SCHEMA_REGISTRY_URL", "https://" + CLUSTER_HOST));
        config.setProperty("schema.registry.ssl.truststore.type", "PEM");
        config.setProperty("schema.registry.ssl.truststore.location", certificate.toString());
        config.setProperty("basic.auth.credentials.source", "USER_INFO");
        config.setProperty("basic.auth.user.info", user + ":" + password);
        config.setProperty("http.connect.timeout.ms", "10000");
        config.setProperty("http.read.timeout.ms", "10000");
        return config;
    }

    static void printRecord(String event, int partition, long offset, GenericRecord value) {
        System.out.printf("{\"event\":\"%s\",\"topic\":\"%s\",\"partition\":%d,\"offset\":%d,\"value\":%s}%n",
                event, TOPIC, partition, offset, value);
    }

    private static String quoteJaas(String value) {
        return "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
    }

    private static String readPassword(String user) {
        String password = System.getenv("KAFKA_SASL_PASSWORD");
        if (password == null) {
            Console console = System.console();
            if (console == null) {
                throw new IllegalStateException("Без терминала задайте KAFKA_SASL_PASSWORD.");
            }
            char[] input = console.readPassword("Пароль Kafka для %s: ", user);
            if (input != null) {
                password = new String(input);
                Arrays.fill(input, '\0');
            }
        }
        if (password == null || password.isEmpty()) {
            throw new IllegalArgumentException("Укажи пароль Kafka для " + user);
        }
        return password;
    }
}
