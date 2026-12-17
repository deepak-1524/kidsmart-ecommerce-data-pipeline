#!/usr/bin/env bash
KAFKA_HEAP_OPTS="-Xms256M -Xmx256M" exec "$HOME/kafka_2.13-3.9.2/bin/zookeeper-server-start.sh" "$HOME/kidsmart-kafka/zookeeper.properties"
