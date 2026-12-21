# Runbook: Under-Replicated Partitions (URP)

## Симптомы

- Алерты / дашборд: `UnderReplicatedPartitions > 0`
- `kafka-topics.sh --describe` показывает `Replicas: 1,2,3` но `Isr: 1,2` (реплика выпала)
- Возможно рост produce latency при `acks=all`
- В логах брокера: `Shrinking ISR`, `Broker X disconnected`, `Failed to send to replica`

## Как воспроизвести на стенде

```bash
# baseline
docker exec kafka-1 kafka-topics.sh --bootstrap-server kafka-1:9092 \
  --command-config /tmp/admin.properties --describe --topic orders

# вызвать URP
docker stop kafka-3
sleep 8

# подтвердить
docker exec kafka-1 kafka-topics.sh --bootstrap-server kafka-1:9092 \
  --command-config /tmp/admin.properties --describe --topic orders
# Ожидаем: Isr короче, чем Replicas
```

Или: `bash scripts/05_incident_urp.sh` (из контейнера / с docker access).

## Какие метрики смотрим

| Метрика | Зачем | Команда / источник |
|---------|-------|--------------------|
| URP count | главный сигнал | `--describe` → Replicas ≠ Isr; JMX `UnderReplicatedPartitions` |
| ISR per partition | кто выпал | `kafka-topics.sh --describe --topic orders` |
| Active controller / quorum | не потерян ли control plane | `kafka-metadata-quorum.sh --describe --status` |
| Request latency (produce) | влияние на клиентов | JMX `RequestMetrics` / client metrics |
| Disk free / log size | не диск ли причина | `kafka-log-dirs.sh --describe`, `df -h` в контейнере |
| Broker uptime / network | жив ли узел | `docker ps`, `docker logs kafka-3` |

## Гипотезы (по приоритету)

1. **Брокер упал / остановлен** — `docker ps` не показывает kafka-3, в логах disconnect.
2. **Долгий GC / OOM** — брокер жив, но не успевает в ISR; логи GC, `OutOfMemory`.
3. **Сеть / packet loss** между брокерами — ISR flapping, timeouts в логах.
4. **Диск заполнен** — реплика не пишет, `No space left`, log-dirs ошибки.
5. **Перегрузка** — высокий produce rate + медленный диск → replica lag → выкидывание из ISR.

## Что делать

### Немедленно
1. Подтвердить URP: `--describe`.
2. Проверить, какие брокеры в ISR, какой отсутствует.
3. `docker ps -a` / мониторинг узла-кандидата.
4. **Не включать** `unclean.leader.election.enable` «чтобы заработало» — риск потери данных.

### Если узел мёртв / остановлен
```bash
docker start kafka-3
# ждать 15–30 с
docker exec kafka-1 kafka-topics.sh --bootstrap-server kafka-1:9092 \
  --command-config /tmp/admin.properties --describe --topic orders
# ISR должен снова стать 1,2,3
```

### Если узел жив, но вне ISR
- Смотреть `docker logs kafka-N --tail 200`
- Проверить диск: `docker exec kafka-N df -h`
- Проверить нагрузку / сеть
- При необходимости временно снизить produce load

### Если диск полный
- Чистить старые сегменты / увеличить retention осторожно
- Расширить том
- Не удалять data-dir «на глаз»

## Как убедиться, что полегчало

1. **URP = 0**: во всех партициях `Replicas == Isr`.
2. Produce с `acks=all` проходит без timeout.
3. Consumer lag не растёт аномально.
4. Metadata quorum healthy (`kafka-metadata-quorum.sh --describe --status`).
5. В логах нет повторяющихся `Shrinking ISR` / disconnect к тому же узлу.

```bash
# финальная проверка
docker exec kafka-1 kafka-topics.sh --bootstrap-server kafka-1:9092 \
  --command-config /tmp/admin.properties --describe --topic orders

docker exec kafka-1 kafka-metadata-quorum.sh --bootstrap-server kafka-1:9092 \
  --command-config /tmp/admin.properties --describe --status
```

## Постмортем (короткий чеклист)

- [ ] Причина зафиксирована (стоп, OOM, диск, сеть)
- [ ] URP длительность
- [ ] Была ли потеря доступности записи (min.insync достигнут?)
- [ ] Нужен ли alert на URP > 0 дольше N минут
- [ ] Нужен ли runbook-link в on-call wiki

## Связь с настройками стенда

- `min.insync.replicas=2` + `acks=all` → при одном умершем брокере запись **продолжается** (ISR≥2).
- При двух умерших — запись останавливается (правильно: не теряем durability).
- `unclean.leader.election.enable=false` → не жертвуем consistency ради доступности партиции.
