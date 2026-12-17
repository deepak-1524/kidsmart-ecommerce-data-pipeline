#!/usr/bin/env bash
KAFKA_HEAP_OPTS="-Xms512M -Xmx512M" exec "$HOME/kafka_2.13-3.9.2/bin/kafka-server-start.sh" "$HOME/kidsmart-kafka/server.properties"
