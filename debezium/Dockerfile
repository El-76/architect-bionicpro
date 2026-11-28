# The official Debezium image contains the Oracle and PostgreSQL connector plugins.
# Oracle JDBC is distributed separately because of Oracle licensing terms.
FROM curlimages/curl:8.12.1 AS oracle-driver
ARG ORACLE_JDBC_VERSION=23.26.1.0.0
RUN mkdir -p /tmp/oracle && \
    curl -fsSL "https://repo1.maven.org/maven2/com/oracle/database/jdbc/ojdbc11/${ORACLE_JDBC_VERSION}/ojdbc11-${ORACLE_JDBC_VERSION}.jar" \
      -o /tmp/oracle/ojdbc11.jar

FROM quay.io/debezium/connect:3.7.1.Final
USER root
COPY --from=oracle-driver /tmp/oracle/ojdbc11.jar /kafka/connect/debezium-connector-oracle/ojdbc11.jar
RUN chmod 0644 /kafka/connect/debezium-connector-oracle/ojdbc11.jar
USER kafka
