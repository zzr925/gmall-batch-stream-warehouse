FROM flink:1.19.1-scala_2.12-java8

ARG MAVEN_MIRROR=https://maven.aliyun.com/repository/public
ARG HADOOP_VERSION=3.3.6
ARG TZ=Asia/Shanghai

USER root
ENV TZ=${TZ}

RUN if ! command -v curl >/dev/null 2>&1; then \
      apt-get update && apt-get install -y --no-install-recommends curl ca-certificates && rm -rf /var/lib/apt/lists/*; \
    fi \
    && if ls /opt/flink/opt/flink-metrics-prometheus-*.jar >/dev/null 2>&1; then \
         cp /opt/flink/opt/flink-metrics-prometheus-*.jar /opt/flink/lib/; \
       else \
         test -n "$(ls /opt/flink/plugins/metrics-prometheus/flink-metrics-prometheus-*.jar 2>/dev/null)"; \
       fi \
    && curl -fsSL "${MAVEN_MIRROR}/org/apache/hadoop/hadoop-client-api/${HADOOP_VERSION}/hadoop-client-api-${HADOOP_VERSION}.jar" \
       -o "/opt/flink/lib/hadoop-client-api-${HADOOP_VERSION}.jar" \
    && curl -fsSL "${MAVEN_MIRROR}/org/apache/hadoop/hadoop-client-runtime/${HADOOP_VERSION}/hadoop-client-runtime-${HADOOP_VERSION}.jar" \
       -o "/opt/flink/lib/hadoop-client-runtime-${HADOOP_VERSION}.jar" \
    && mkdir -p /opt/flink/extra-lib \
    && chown -R flink:flink /opt/flink/lib /opt/flink/extra-lib

COPY entrypoint.sh /usr/local/bin/flink-warehouse-entrypoint.sh
RUN chmod +x /usr/local/bin/flink-warehouse-entrypoint.sh

USER flink
ENTRYPOINT ["/usr/local/bin/flink-warehouse-entrypoint.sh"]
