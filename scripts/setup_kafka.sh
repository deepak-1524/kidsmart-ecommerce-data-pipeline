#!/usr/bin/env bash
# Makes KidSmart copies of the config files. Your originals are not changed.
set -e
K="$HOME/kafka_2.13-3.9.2"; D="$HOME/kidsmart-kafka"
mkdir -p "$D/zookeeper" "$D/logs"
sed "s|^dataDir=.*|dataDir=$D/zookeeper|" "$K/config/zookeeper.properties" > "$D/zookeeper.properties"
sed -e "s|^log.dirs=.*|log.dirs=$D/logs|" -e '/^advertised.listeners=/d' "$K/config/server.properties" > "$D/server.properties"
printf '\nadvertised.listeners=PLAINTEXT://localhost:9092\n' >> "$D/server.properties"
echo "Config written to $D"
