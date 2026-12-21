#!/usr/bin/env bash
# Write client property files inside kafka-1 for subsequent commands
set -euo pipefail

docker exec kafka-1 bash -c 'cat > /tmp/admin.properties <<EOF
security.protocol=SASL_PLAINTEXT
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="admin" password="admin-secret";
EOF'

docker exec kafka-1 bash -c 'cat > /tmp/producer.properties <<EOF
security.protocol=SASL_PLAINTEXT
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="producer-app" password="producer-secret";
acks=all
retries=3
EOF'

docker exec kafka-1 bash -c 'cat > /tmp/analyst.properties <<EOF
security.protocol=SASL_PLAINTEXT
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="analyst" password="analyst-secret";
EOF'

echo "Client configs written to kafka-1:/tmp/*.properties"
