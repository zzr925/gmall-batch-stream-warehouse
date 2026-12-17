FROM eclipse-temurin:8-jre

ARG SEATUNNEL_VERSION=2.3.11
ARG MAVEN_MIRROR=https://maven.aliyun.com/repository/public
ARG TZ=Asia/Shanghai

USER root
ENV TZ=${TZ} \
    SEATUNNEL_HOME=/opt/seatunnel \
    PATH=/opt/seatunnel/bin:$PATH

RUN downloaded=0 \
    && for mirror in \
      "https://mirrors.aliyun.com/apache/seatunnel/${SEATUNNEL_VERSION}/apache-seatunnel-${SEATUNNEL_VERSION}-bin.tar.gz" \
      "https://mirrors.huaweicloud.com/apache/seatunnel/${SEATUNNEL_VERSION}/apache-seatunnel-${SEATUNNEL_VERSION}-bin.tar.gz" \
      "https://mirrors.tuna.tsinghua.edu.cn/apache/seatunnel/${SEATUNNEL_VERSION}/apache-seatunnel-${SEATUNNEL_VERSION}-bin.tar.gz" \
      "https://archive.apache.org/dist/seatunnel/${SEATUNNEL_VERSION}/apache-seatunnel-${SEATUNNEL_VERSION}-bin.tar.gz"; do \
      echo "Trying SeaTunnel download: ${mirror}" && \
      if curl -fsSL --connect-timeout 15 --retry 2 "${mirror}" -o /tmp/seatunnel.tar.gz; then \
        downloaded=1; break; \
      fi; \
    done \
    && test "${downloaded}" = "1" \
    && tar -xzf /tmp/seatunnel.tar.gz -C /opt \
    && mv "/opt/apache-seatunnel-${SEATUNNEL_VERSION}" "${SEATUNNEL_HOME}" \
    && rm -f /tmp/seatunnel.tar.gz \
    && mkdir -p /root/.m2 \
    && printf '<settings><mirrors><mirror><id>aliyun</id><mirrorOf>*</mirrorOf><url>%s</url></mirror></mirrors></settings>\n' "${MAVEN_MIRROR}" > /root/.m2/settings.xml \
    && printf -- '--seatunnel-connectors--\nconnector-jdbc\nconnector-file-hadoop\nconnector-kafka\n--end--\n' > "${SEATUNNEL_HOME}/config/plugin_config" \
    && cd "${SEATUNNEL_HOME}" \
    && sh bin/install-plugin.sh "${SEATUNNEL_VERSION}" \
    && curl -fsSL "${MAVEN_MIRROR}/com/mysql/mysql-connector-j/8.0.31/mysql-connector-j-8.0.31.jar" \
       -o "${SEATUNNEL_HOME}/lib/mysql-connector-j-8.0.31.jar" \
    && chmod 644 "${SEATUNNEL_HOME}/lib/mysql-connector-j-8.0.31.jar" \
    && rm -rf /root/.m2

WORKDIR /opt/seatunnel
