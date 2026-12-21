# Проект 8. Эксплуатация Kafka: 3 брокера, безопасность, инцидент

## Архитектура

```
┌──────────┐  ┌──────────┐  ┌──────────┐
│ kafka-1  │  │ kafka-2  │  │ kafka-3  │
│ broker+  │  │ broker+  │  │ broker+  │
│controller│  │controller│  │controller│
│ :9092    │  │ :9192    │  │ :9292    │
└────┬─────┘  └────┬─────┘  └────┬─────┘
     │             │             │
     └─────────────┴─────────────┘
            KRaft quorum
            SASL/PLAIN
            ACL enforced
```

- **KRaft** (combined broker+controller), 3 узла
- **replication.factor=3**, **min.insync.replicas=2**
- **unclean.leader.election.enable=false**
- **SASL/PLAIN** + ACL (`allow.everyone.if.no.acl.found=false`)
- Пользователи: `admin` (super), `producer-app` (write), `analyst` (read)

## Быстрый старт

```bash
# 1. Поднять кластер
docker compose up -d

# 2. Дождаться готовности (~40–60 сек)
docker compose ps

# 3. Скопировать client-конфиги в контейнер и выполнить setup
docker cp config/admin.properties kafka-1:/tmp/admin.properties
docker cp config/producer.properties kafka-1:/tmp/producer.properties
docker cp config/analyst.properties kafka-1:/tmp/analyst.properties

# Удобнее: смонтировать ./config и ./scripts (см. ниже) или выполнять команды вручную.

docker exec -it kafka-1 bash -c '
  export BOOTSTRAP=kafka-1:9092
  # создать admin client props внутри, если не скопировали
  cat > /tmp/admin.properties <<EOF
security.protocol=SASL_PLAINTEXT
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="admin" password="admin-secret";
EOF
'

# 4. Создать топик + ACL (из хоста через docker exec)
docker exec kafka-1 kafka-topics.sh \
  --bootstrap-server kafka-1:9092 \
  --command-config /tmp/admin.properties \
  --create --if-not-exists \
  --topic orders --partitions 3 --replication-factor 3 \
  --config min.insync.replicas=2

docker exec kafka-1 kafka-topics.sh \
  --bootstrap-server kafka-1:9092 \
  --command-config /tmp/admin.properties \
  --describe --topic orders
```

Ожидаемый `--describe` (пример):

```
Topic: orders  PartitionCount: 3  ReplicationFactor: 3
  Partition: 0  Leader: 1  Replicas: 1,2,3  Isr: 1,2,3
  Partition: 1  Leader: 2  Replicas: 1,2,3  Isr: 1,2,3
  Partition: 2  Leader: 3  Replicas: 1,2,3  Isr: 1,2,3
```

## ACL

```bash
# producer-app → WRITE, DESCRIBE
docker exec kafka-1 kafka-acls.sh --bootstrap-server kafka-1:9092 \
  --command-config /tmp/admin.properties \
  --add --allow-principal User:producer-app \
  --operation Write --operation Describe --topic orders

# analyst → READ, DESCRIBE
docker exec kafka-1 kafka-acls.sh --bootstrap-server kafka-1:9092 \
  --command-config /tmp/admin.properties \
  --add --allow-principal User:analyst \
  --operation Read --operation Describe --topic orders

docker exec kafka-1 kafka-acls.sh --bootstrap-server kafka-1:9092 \
  --command-config /tmp/admin.properties \
  --add --allow-principal User:analyst --operation Read --group '*'
```

### Проверка запрета

```bash
# analyst НЕ может писать → ошибка авторизации
docker exec -i kafka-1 bash -c '
cat > /tmp/analyst.properties <<EOF
security.protocol=SASL_PLAINTEXT
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="analyst" password="analyst-secret";
EOF
echo "should-fail" | kafka-console-producer.sh \
  --bootstrap-server kafka-1:9092 \
  --producer.config /tmp/analyst.properties \
  --topic orders
'
# Ожидаем: TopicAuthorizationException / Not authorized
```

В логах брокера будет запись об отказе в авторизации.

## Падение узла

```bash
# 1. Describe до
docker exec kafka-1 kafka-topics.sh --bootstrap-server kafka-1:9092 \
  --command-config /tmp/admin.properties --describe --topic orders

# 2. Остановить брокер
docker stop kafka-3

# 3. Describe после — ISR сократится (например Isr: 1,2)
docker exec kafka-1 kafka-topics.sh --bootstrap-server kafka-1:9092 \
  --command-config /tmp/admin.properties --describe --topic orders

# 4. Продолжить писать (min.insync.replicas=2 → при 2 живых ISR запись работает)
docker exec -i kafka-1 bash -c '
cat > /tmp/producer.properties <<EOF
security.protocol=SASL_PLAINTEXT
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="producer-app" password="producer-secret";
acks=all
EOF
echo "still-alive" | kafka-console-producer.sh \
  --bootstrap-server kafka-1:9092 \
  --producer.config /tmp/producer.properties \
  --topic orders
'

# 5. Вернуть узел
docker start kafka-3
sleep 20

# 6. ISR снова полный
docker exec kafka-1 kafka-topics.sh --bootstrap-server kafka-1:9092 \
  --command-config /tmp/admin.properties --describe --topic orders
```

## unclean.leader.election.enable = false

**Почему выключен:**  
При `true` брокер вне ISR может стать лидером → **потеря/расхождение данных** (клиенты прочитают сообщения, которых не было у большинства реплик, или «откатятся» committed offsets).

При `false` (наш выбор) лидер выбирается только из ISR. Если ISR пуст — партиция недоступна, но **данные не расходятся**. Для бизнеса это предпочтительнее silent data loss.

Задано в `docker-compose.yml`: `KAFKA_CFG_UNCLEAN_LEADER_ELECTION_ENABLE: "false"`.

## Rolling upgrade (без потери доступности)

Порядок для KRaft combined-mode (broker+controller на каждом узле):

1. **Проверить здоровье**: 0 URP, ISR полные, контроллерный quorum жив  
   (`kafka-topics.sh --describe`, `kafka-metadata-quorum.sh --describe --status`).
2. **Обновить один узел за раз**, начиная с **не-лидера** партиций, если возможно (или любого, но по одному).
3. На узле N:
   - `docker stop kafka-N`
   - обновить image / пакет
   - `docker start kafka-N`
4. **Ждать**:
   - брокер вошёл в cluster;
   - **ISR восстановился** для всех партиций (`--describe`);
   - metadata quorum показывает узел в voters / не отстаёт.
5. Только после полного восстановления ISR и отсутствия URP — переходить к следующему узлу.
6. Контроллеры: при combined mode quorum сам переживёт уход одного voter (3 voters → majority=2). Не останавливать два контроллера одновременно.
7. Финальная проверка: produce/consume, `--describe`, quorum status, URP=0.

Между шагами **обязательно** ждать ISR. Иначе можно уйти в under-min-ISR и остановить запись (`acks=all` + `min.insync.replicas=2`).

## Метрики (минимум 6)

| # | Метрика | Команда |
|---|---------|---------|
| 1 | URP (under-replicated partitions) | `kafka-topics.sh --describe` и сравнение Replicas vs Isr |
| 2 | ISR / leaders | `kafka-topics.sh --describe --topic orders` |
| 3 | Consumer lag | `kafka-consumer-groups.sh --describe --all-groups` |
| 4 | Disk / log dirs | `kafka-log-dirs.sh --describe --json` |
| 5 | Broker API / доступность | `kafka-broker-api-versions.sh --bootstrap-server ...` |
| 6 | Controller / metadata quorum | `kafka-metadata-quorum.sh --describe --status` |

Скрипт: `scripts/04_metrics.sh`.

## Инцидент

Воспроизведение under-replicated partitions: `scripts/05_incident_urp.sh`  
Разбор, гипотезы, действия: **runbook.md**.

## Файлы

| Файл | Назначение |
|------|------------|
| docker-compose.yml | 3× Kafka KRaft + SASL |
| config/*.properties | client JAAS для admin / producer / analyst |
| scripts/01_setup_topic_and_acl.sh | топик RF=3 + ACL |
| scripts/02_test_acl_denied.sh | проверка запрета записи |
| scripts/03_broker_failure.sh | падение и восстановление |
| scripts/04_metrics.sh | сбор 6+ метрик |
| scripts/05_incident_urp.sh | воспроизведение URP |
| runbook.md | инцидент: симптомы → метрики → действия |
| README.md | этот файл |

## Пользователи

| User | Password | Права |
|------|----------|-------|
| admin | admin-secret | super.user |
| producer-app | producer-secret | Write/Describe на `orders` |
| analyst | analyst-secret | Read/Describe на `orders` + Read group |
