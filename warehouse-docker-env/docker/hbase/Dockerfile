FROM eclipse-temurin:8-jre

ARG HBASE_VERSION=2.4.11
ARG APACHE_ARCHIVE_MIRROR=https://archive.apache.org/dist
ARG TZ=Asia/Shanghai

ENV TZ=${TZ} \
    HBASE_HOME=/opt/hbase \
    HADOOP_CONF_DIR=/opt/hadoop/conf \
    PATH=/opt/hbase/bin:$PATH

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl ca-certificates procps netcat-openbsd tzdata \
    && rm -rf /var/lib/apt/lists/* \
    && ln -snf "/usr/share/zoneinfo/${TZ}" /etc/localtime && echo "${TZ}" > /etc/timezone \
    && downloaded=0 \
    && for mirror in \
      "https://mirrors.huaweicloud.com/apache/hbase/${HBASE_VERSION}/hbase-${HBASE_VERSION}-bin.tar.gz" \
      "https://mirrors.aliyun.com/apache/hbase/${HBASE_VERSION}/hbase-${HBASE_VERSION}-bin.tar.gz" \
      "https://mirrors.tuna.tsinghua.edu.cn/apache/hbase/${HBASE_VERSION}/hbase-${HBASE_VERSION}-bin.tar.gz" \
      "${APACHE_ARCHIVE_MIRROR}/hbase/${HBASE_VERSION}/hbase-${HBASE_VERSION}-bin.tar.gz"; do \
      echo "Trying HBase download: ${mirror}" && \
      if curl -fsSL --connect-timeout 15 --retry 2 "${mirror}" -o /tmp/hbase.tar.gz; then \
        downloaded=1; break; \
      fi; \
    done \
    && test "${downloaded}" = "1" \
    && tar -xzf /tmp/hbase.tar.gz -C /opt \
    && mv "/opt/hbase-${HBASE_VERSION}" /opt/hbase \
    && rm -f /tmp/hbase.tar.gz \
    && sed -i 's|^# export HBASE_MANAGES_ZK=true|export HBASE_MANAGES_ZK=false|' /opt/hbase/conf/hbase-env.sh \
    && grep -q 'HBASE_MANAGES_ZK=false' /opt/hbase/conf/hbase-env.sh || echo 'export HBASE_MANAGES_ZK=false' >> /opt/hbase/conf/hbase-env.sh \
    && grep -q 'HBASE_DISABLE_HADOOP_CLASSPATH_LOOKUP' /opt/hbase/conf/hbase-env.sh || echo 'export HBASE_DISABLE_HADOOP_CLASSPATH_LOOKUP=true' >> /opt/hbase/conf/hbase-env.sh

COPY entrypoint.sh /usr/local/bin/hbase-entrypoint.sh
RUN chmod +x /usr/local/bin/hbase-entrypoint.sh

EXPOSE 16000 16010 16020

ENTRYPOINT ["/usr/local/bin/hbase-entrypoint.sh"]
