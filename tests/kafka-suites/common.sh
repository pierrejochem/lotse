# shellcheck shell=bash
# What the suites that run Apache Kafka's own tools and clients share. Source after cluster.sh.

# write_client_properties <file>: a Kafka client's settings for the running cluster, signed in with SCRAM-SHA-512
# over TLS against the cluster's CA.
write_client_properties() {
    cat >"$1" <<PROPS
bootstrap.servers=$LOTSE_KAFKA_BOOTSTRAP
security.protocol=SASL_SSL
ssl.truststore.type=PEM
ssl.truststore.location=$LOTSE_KAFKA_CA
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="$LOTSE_KAFKA_USER" password="$LOTSE_KAFKA_PASSWORD";
PROPS
}
