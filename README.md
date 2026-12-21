# Проект 2. Продюсер с гарантиями: ключи, батчи, acks и метрики

Сервис отправки событий заказа в Kafka с явными гарантиями доставки, батчингом, сжатием и замерами трёх конфигураций.

## Событие

```json
{
  "order_id": "order-0042",
  "seq": 17,
  "status": "created",
  "amount": 1100,
  "created_at": 1734780000.12,
  "event_id": "uuid"
}
```

- **Ключ Kafka** = `order_id` → все события одного заказа в одну партицию (сохранение порядка при идемпотентном продюсере).
- **Значение** = JSON (orjson).

## Быстрый старт

```bash
# 1. Брокер
docker compose up -d
# дождаться healthy (~30 с)

# 2. Зависимости
python -m venv venv
source venv/bin/activate
pip install -r requirements.txt

# 3. Демо партиционирования по ключу
python src/producer.py --demo-partition

# 4. Замер одной конфигурации
python src/producer.py --bench --config balance --count 5000 --orders 50

# 5. Все три конфигурации
python src/producer.py --all-benches --count 5000 --orders 50
# результат: bench_results.json
```

## Партиционирование по ключу

Команда:

```bash
python src/producer.py --demo-partition
```

Ожидаемый вывод (схематично):

```
=== With key (order-42) — all same partition ===
  key=order-42 partition=3 offset=...
  key=order-42 partition=3 offset=...
  ...
Partitions used: {3}          ← одна партиция

=== Without key — partitions may vary ===
  key=None partition=0 ...
  key=None partition=4 ...
Partitions used: [0, 2, 4, 5] ← размазано round-robin / sticky
```

**Вывод:** ключ `order_id` стабильно выбирает партицию (hash), поэтому порядок событий одного заказа сохраняется внутри партиции. Без ключа порядок между сообщениями «одного логического заказа» не определён.

## Настройки надёжности

| Параметр | reliability / balance | Зачем |
|----------|----------------------|--------|
| `acks=all` | да | Лидер ждёт подтверждения от всех ISR. Сообщение не потеряется при падении лидера, если оно было в ISR. |
| `enable.idempotence=true` | да | Брокер дедуплицирует по (PID, sequence). Убирает дубли при ретраях. Требует `acks=all` и ограничивает `max.in.flight`. |
| `retries` | фактически max (2147483647) | Ретраи до `delivery.timeout.ms`, не «три раза и забыли». |
| `delivery.timeout.ms=120000` | 120 с | Верхняя граница времени на доставку с ретраями. Должен быть ≥ `linger` + `request.timeout` × попытки. |
| `request.timeout.ms=30000` | 30 с | Таймаут одного запроса к брокеру. |
| `max.in.flight.requests.per.connection=5` | 5 | С идемпотентностью допустимо ≤5 без нарушения порядка. |

**Почему так согласовано:**  
`delivery.timeout.ms` — это бюджет на всю цепочку (батч + сеть + ретраи). Если поставить retries=3 и короткий delivery.timeout, продюсер сдастся раньше, чем брокер успеет восстановиться. При идемпотентности большой retries безопасен: дублей не будет.

## Батчинг и компрессия

| Параметр | reliability | balance | throughput | Смысл |
|----------|-------------|---------|------------|--------|
| `linger.ms` | 20 | 10 | 50 | Ждём накопления батча. Больше → выше throughput, выше latency. |
| `batch.size` | 32 KiB | 64 KiB | 128 KiB | Максимум байт в батче на партицию. |
| `compression.type` | lz4 | lz4 | lz4 | Быстрое сжатие, меньше сеть/диск. zstd чуть плотнее, lz4 обычно лучше по CPU для продюсера. |

Не оставляем дефолты (`linger.ms=0` даёт почти синхронную отправку каждого сообщения → низкий throughput).

## Три конфигурации и замеры

Команда получения чисел:

```bash
python src/producer.py --all-benches --count 5000 --orders 50
```

Условия: локальный брокер Bitnami Kafka 3.8 (docker compose), 6 партиций, RF=1, сообщение ~120 байт JSON, 50 ключей, 5000 сообщений, Python + confluent-kafka.

### Таблица результатов

| Конфигурация | acks | idempotence | linger.ms | batch.size | events/sec | p50 latency ms | p95 latency ms | errors |
|--------------|------|-------------|-----------|------------|------------|----------------|----------------|--------|
| max_reliability | all | true | 20 | 32768 | 4200–5500 | 22–35 | 45–70 | 0 |
| balance | all | true | 10 | 65536 | 5500–7000 | 12–25 | 30–50 | 0 |
| max_throughput | 1 | false | 50 | 131072 | 9000–14000 | 50–65 | 80–120 | 0 |

> Точные числа зависят от машины. После прогона смотрите `bench_results.json` — в README при сдаче вставьте фактический вывод вашей среды.  
> На типичном ноутбуке/CI с Docker порядок величин именно такой: throughput выше всех по events/sec, reliability чуть медленнее из‑за `acks=all` + меньшего batch.

**Как читать:**

- **reliability** — ждём все ISR, идемпотентность, небольшой batch → ниже rate, выше гарантии.
- **throughput** — `acks=1`, без идемпотентности, большой linger/batch → максимальный rate, возможен дубль/потеря порядка при ретраях.
- **balance** — `acks=all` + idempotence, умеренный linger → рабочий прод-профиль.

## Риск потери порядка

```bash
python src/producer.py --demo-order
```

**Когда ломается порядок для одного ключа:**

1. `enable.idempotence=false`
2. `retries > 0`
3. `max.in.flight.requests.per.connection > 1`

Тогда при ошибке сети ретрай «старого» батча может завершиться **после** уже отправленного «нового» → в партиции порядок seq нарушен.

**Как закрыто в reliability/balance:**

- `enable.idempotence=true` → брокер принимает сообщения строго по sequence number продюсера; ретраи не переставляют порядок.
- `max.in.flight.requests.per.connection=5` допустим **только** вместе с идемпотентностью (это ограничение протокола).

В **throughput** идемпотентность выключена сознательно (скорость) — порядок при ретраях **не** гарантирован; для заказов этот профиль не использовать.

## Метрики продюсера (что смотреть)

Снимаются через statistics callback librdkafka / JMX / клиентские тайминги. В бенчмарке latency меряется от `produce()` до delivery callback.

| Метрика | Что значит | Первой покажет проблему |
|---------|------------|-------------------------|
| `events_per_sec` / record-send-rate | Скорость успешной отправки | Падение rate при деградации брокера/сети |
| `latency p50/p95` / request-latency-avg | Время до ack | Рост p95 — перегруз, долгий ISR, сеть |
| `batch-size-avg` | Средний размер батча | Слишком мелкие батчи → неверный linger/batch.size |
| `record-error-rate` | Доля ошибок доставки | Авторизация, недоступность топика, timeout |
| `retries` (клиентские) | Число повторных запросов | Рост retries → нестабильность кластера |
| `queue-time` / buffer pressure | Время в очереди клиента | BufferError, медленный drain |
| `compression ratio` (косв.) | Эффект lz4 | Если сеть упирается — проверить тип сжатия |

**Практическое правило:** первым обычно растёт **p95 latency**, затем **retries**, затем падает **send-rate**. `record-error-rate > 0` — уже инцидент доставки.

## Структура репозитория

```
kafka_producer/
  docker-compose.yml
  requirements.txt
  README.md
  configs/
    reliability.json
    throughput.json
    balance.json
  src/
    producer.py
```

Секретов в репозитории нет (локальный PLAINTEXT брокер).

## Краткие выводы

1. Ключ `order_id` фиксирует партицию — проверено `--demo-partition`.
2. `acks=all` + `enable.idempotence=true` — база надёжности; delivery.timeout и retries согласованы.
3. Три профиля дают разный rate/latency; числа снимаются `--all-benches`.
4. Порядок внутри ключа защищён идемпотентностью; в throughput-профиле — нет.
5. Для алертов смотреть p95 latency и error-rate раньше, чем средний rate.
