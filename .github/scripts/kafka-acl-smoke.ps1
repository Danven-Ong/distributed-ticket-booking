param([Parameter(Mandatory)][string]$ComposeProject)
$ErrorActionPreference='Stop'
# The probe runs inside the disposable broker. Credentials stay in its /tmp, never in command arguments/log output.
$probe=@'
set -euo pipefail
umask 077
for user in booking inventory payment; do
 case "$user" in
  booking) password="$KAFKA_BOOKING_PASSWORD"; forbidden="inventory.catalog-results.v1 payment.facts.v1"; group=payment-workflows-v1 ;;
  inventory) password="$KAFKA_INVENTORY_PASSWORD"; forbidden="catalog.publications.v1 booking.facts.v1"; group=forbidden-group ;;
  payment) password="$KAFKA_PAYMENT_PASSWORD"; forbidden="payment.commands.v1 booking.facts.v1"; group=booking-payments-v1 ;;
 esac
 cat > /tmp/acl-probe.properties <<EOF
bootstrap.servers=localhost:9092
security.protocol=SASL_PLAINTEXT
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="$user" password="$password";
request.timeout.ms=3000
delivery.timeout.ms=6000
EOF
 for topic in $forbidden; do
  set +e
  /opt/kafka/bin/kafka-producer-perf-test.sh --topic "$topic" --num-records 1 --record-size 1 --throughput -1 --producer.config /tmp/acl-probe.properties > /tmp/acl-probe.log 2>&1
  set -e
  grep -q 'TopicAuthorizationException' /tmp/acl-probe.log || { echo "Expected $topic denial for $user" >&2; exit 1; }
  # CLI tools may print authorization failure while returning zero; the explicit denial above is authoritative.
  echo "Verified $topic write denied for $user"
 done
 set +e
 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --command-config /tmp/acl-probe.properties --group "$group" --describe > /tmp/acl-group.log 2>&1
 set -e
 grep -q 'GroupAuthorizationException' /tmp/acl-group.log || { echo "Expected group denial for $user" >&2; exit 1; }
 echo "Verified group $group denied for $user"
done
# Fact topics retain every version: no compaction and no time or size expiry, including topics created by older setups.
for topic in booking.facts.v1 payment.facts.v1; do
 /opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:9092 --command-config /tmp/admin.properties --describe --entity-type topics --entity-name "$topic" > /tmp/acl-config.log
 for setting in cleanup.policy=delete retention.ms=-1 retention.bytes=-1; do
  grep -q " $setting " /tmp/acl-config.log || { echo "Expected $setting on $topic" >&2; cat /tmp/acl-config.log >&2; exit 1; }
 done
 echo "Verified $topic retains every version"
done
rm -f /tmp/acl-probe.properties /tmp/acl-probe.log /tmp/acl-group.log /tmp/acl-config.log
'@
$probe | docker compose -p $ComposeProject exec -T kafka /bin/bash
if($LASTEXITCODE -ne 0) { throw 'Kafka ACL negative check failed' }
