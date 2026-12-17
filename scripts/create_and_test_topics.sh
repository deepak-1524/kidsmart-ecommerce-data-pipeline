#!/usr/bin/env bash
set -e
B="$HOME/kafka_2.13-3.9.2/bin"; S=localhost:9092
for t in user product cart order payment review; do
  "$B/kafka-topics.sh" --bootstrap-server $S --create --if-not-exists --topic ${t}_events --partitions 3 --replication-factor 1
done
"$B/kafka-topics.sh" --bootstrap-server $S --create --if-not-exists --topic kidsmart_smoke --partitions 1 --replication-factor 1
M="smoke-$(date +%s)"
echo "$M" | "$B/kafka-console-producer.sh" --bootstrap-server $S --topic kidsmart_smoke
if "$B/kafka-console-consumer.sh" --bootstrap-server $S --topic kidsmart_smoke --from-beginning --timeout-ms 10000 2>/dev/null | grep -q "$M"
then echo "PASS: message sent and received"; else echo "FAIL: message not received"; exit 1; fi
