FROM quay.io/debezium/connect:3.4

USER root
RUN mkdir -p /opt/jmx-exporter \
    && curl --fail --silent --show-error --location \
        --output /opt/jmx-exporter/jmx_prometheus_javaagent.jar \
        https://github.com/prometheus/jmx_exporter/releases/download/1.7.0/jmx_prometheus_javaagent-1.7.0.jar \
    && echo '0ad843261c567d1924a017d542e14c40f2afff523d940c25ee000742fde4b3a9  /opt/jmx-exporter/jmx_prometheus_javaagent.jar' | sha256sum --check \
    && chmod 644 /opt/jmx-exporter/jmx_prometheus_javaagent.jar
COPY monitoring/jmx-exporter.yaml /opt/jmx-exporter/jmx-exporter.yaml
USER kafka
