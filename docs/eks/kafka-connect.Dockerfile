ARG CONNECT_BASE=confluentinc/cp-kafka-connect:7.7.0
FROM ${CONNECT_BASE}
USER root
SHELL ["/bin/bash", "-o", "pipefail", "-c"]
ARG DEBEZIUM_VER=2.7.4.Final
# Obtain/approve the SHA512 out-of-band; do not use an unchecked download.
ARG DEBEZIUM_SHA512
RUN test -n "${DEBEZIUM_SHA512}" \
    && confluent-hub install --no-prompt confluentinc/kafka-connect-avro-converter:7.7.0 \
    && confluent-hub install --no-prompt confluentinc/kafka-connect-s3:10.5.25 \
    && curl -fSL --retry 3 \
       "https://repo1.maven.org/maven2/io/debezium/debezium-connector-mysql/${DEBEZIUM_VER}/debezium-connector-mysql-${DEBEZIUM_VER}-plugin.tar.gz" \
       -o /tmp/debezium-plugin.tar.gz \
    && echo "${DEBEZIUM_SHA512}  /tmp/debezium-plugin.tar.gz" | sha512sum -c - \
    && mkdir -p /usr/share/confluent-hub-components/debezium-connector-mysql \
    && tar -xzf /tmp/debezium-plugin.tar.gz \
       -C /usr/share/confluent-hub-components/debezium-connector-mysql --strip-components=1 \
    && rm /tmp/debezium-plugin.tar.gz \
    && chown -R 1000:1000 /usr/share/confluent-hub-components
USER appuser
