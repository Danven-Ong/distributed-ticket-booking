#!/bin/bash
set -euo pipefail
umask 077
for value in "$KAFKA_ADMIN_PASSWORD" "$KAFKA_BOOKING_PASSWORD" "$KAFKA_INVENTORY_PASSWORD" "$KAFKA_PAYMENT_PASSWORD" "$KAFKA_REPORTING_PASSWORD"; do
  [[ "$value" =~ ^[A-Za-z0-9._:-]{16,128}$ ]] || { echo 'Invalid local Kafka credential format' >&2; exit 1; }
done
cat > /tmp/broker-jaas.conf <<EOF
KafkaServer {
 org.apache.kafka.common.security.plain.PlainLoginModule required
 username="admin" password="$KAFKA_ADMIN_PASSWORD"
 user_admin="$KAFKA_ADMIN_PASSWORD"
 user_booking="$KAFKA_BOOKING_PASSWORD"
 user_inventory="$KAFKA_INVENTORY_PASSWORD"
 user_payment="$KAFKA_PAYMENT_PASSWORD"
 user_reporting="$KAFKA_REPORTING_PASSWORD";
};
EOF
cat > /tmp/admin.properties <<EOF
security.protocol=SASL_PLAINTEXT
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="admin" password="$KAFKA_ADMIN_PASSWORD";
EOF
export KAFKA_OPTS="-Djava.security.auth.login.config=/tmp/broker-jaas.conf"
exec /etc/kafka/docker/run
