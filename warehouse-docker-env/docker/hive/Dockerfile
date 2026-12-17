FROM apache/hive:3.1.3

ARG MAVEN_MIRROR=https://maven.aliyun.com/repository/public
ARG TZ=Asia/Shanghai

USER root
ENV TZ=${TZ}

ADD https://maven.aliyun.com/repository/public/com/mysql/mysql-connector-j/8.0.31/mysql-connector-j-8.0.31.jar /opt/hive/lib/mysql-connector-j-8.0.31.jar
RUN chmod 644 /opt/hive/lib/mysql-connector-j-8.0.31.jar

USER hive
