#!/bin/bash
set -euo pipefail
umask 077
[[ "$KAFKA_ADMIN_PASSWORD" =~ ^[A-Za-z0-9._:-]{16,128}$ ]] || exit 1
cat > /tmp/admin.properties <<EOF
security.protocol=SASL_PLAINTEXT
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="admin" password="$KAFKA_ADMIN_PASSWORD";
EOF
args=(--bootstrap-server kafka:9092 --command-config /tmp/admin.properties)
for topic in catalog.publications.v1 inventory.catalog-results.v1 inventory.commands.v1 inventory.results.v1 payment.commands.v1 payment.results.v1 messaging.quarantine.v1; do
 /opt/kafka/bin/kafka-topics.sh "${args[@]}" --create --if-not-exists --topic "$topic" --partitions 3 --replication-factor 1 --config retention.ms=604800000
done
# Projection facts: complete state per key. Every version is retained (no compaction, no time or size expiry): relays
# can duplicate or reorder versions across instances, so consumers keep the highest and a rebuild replays everything.
# The alter also converts topics created by earlier setups, which used compaction.
for topic in booking.facts.v1 payment.facts.v1; do
 /opt/kafka/bin/kafka-topics.sh "${args[@]}" --create --if-not-exists --topic "$topic" --partitions 3 --replication-factor 1 --config cleanup.policy=delete --config retention.ms=-1 --config retention.bytes=-1
 /opt/kafka/bin/kafka-configs.sh "${args[@]}" --alter --entity-type topics --entity-name "$topic" --add-config cleanup.policy=delete,retention.ms=-1,retention.bytes=-1
done
acl() { /opt/kafka/bin/kafka-acls.sh "${args[@]}" --add "$@"; }
acl --allow-principal User:booking --operation Write --operation Describe --topic catalog.publications.v1
acl --allow-principal User:inventory --operation Read --operation Describe --topic catalog.publications.v1
acl --allow-principal User:inventory --operation Write --operation Describe --topic inventory.catalog-results.v1
acl --allow-principal User:booking --operation Read --operation Describe --topic inventory.catalog-results.v1
acl --allow-principal User:booking --operation Write --operation Describe --topic inventory.commands.v1
acl --allow-principal User:inventory --operation Read --operation Describe --topic inventory.commands.v1
acl --allow-principal User:inventory --operation Write --operation Describe --topic inventory.results.v1
acl --allow-principal User:booking --operation Read --operation Describe --topic inventory.results.v1
# Financial coordination: Booking commands, Payment results; each consumer group is owned by one principal.
acl --allow-principal User:booking --operation Write --operation Describe --topic payment.commands.v1
acl --allow-principal User:payment --operation Read --operation Describe --topic payment.commands.v1
acl --allow-principal User:payment --operation Write --operation Describe --topic payment.results.v1
acl --allow-principal User:booking --operation Read --operation Describe --topic payment.results.v1
acl --allow-principal User:booking --operation Write --operation Describe --topic booking.facts.v1
acl --allow-principal User:payment --operation Write --operation Describe --topic payment.facts.v1
# Reporting reads both fact topics in its own group and writes nothing but quarantine diagnostics.
for topic in booking.facts.v1 payment.facts.v1; do
 acl --allow-principal User:reporting --operation Read --operation Describe --topic "$topic"
done
acl --allow-principal User:reporting --operation Read --group reporting-projections-v1
acl --allow-principal User:payment --operation Read --group payment-workflows-v1
acl --allow-principal User:booking --operation Read --group booking-payments-v1
for user in booking inventory; do
 acl --allow-principal "User:$user" --operation Read --group "$user-catalog-v1"
done
for user in booking inventory payment reporting; do
 acl --allow-principal "User:$user" --operation IdempotentWrite --cluster
 acl --allow-principal "User:$user" --operation Write --operation Describe --topic messaging.quarantine.v1
done
