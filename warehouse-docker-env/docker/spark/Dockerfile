FROM apache/hive:3.1.3 AS hive_libs

FROM apache/spark:3.5.3

ARG MAVEN_MIRROR=https://maven.aliyun.com/repository/public
ARG TZ=Asia/Shanghai

USER root
ENV TZ=${TZ}

COPY --from=hive_libs /opt/hive/lib /opt/hive-3.1.3-lib

ADD https://maven.aliyun.com/repository/public/com/mysql/mysql-connector-j/8.0.31/mysql-connector-j-8.0.31.jar /opt/spark/jars/mysql-connector-j-8.0.31.jar
RUN cp /opt/spark/jars/mysql-connector-j-8.0.31.jar /opt/hive-3.1.3-lib/ \
    && cp /opt/spark/jars/commons-collections-*.jar /opt/hive-3.1.3-lib/ \
    && chmod 644 /opt/spark/jars/mysql-connector-j-8.0.31.jar \
    && chmod -R a+rX /opt/hive-3.1.3-lib

USER spark
