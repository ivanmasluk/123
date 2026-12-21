# Проект 3. Группа без потерь: ручной коммит, пул, kill консьюмера

Консьюмер-группа обрабатывает события заказов и пишет результат во «внешнюю систему» (SQLite).  
Оффсет коммитится **только после** успешной обработки. Падение процесса не даёт потерь и не создаёт дублей записей.

## Архитектура

```
Kafka topic "orders" (6 partitions)
        │
        ▼
┌─────────────────── consumer group: orders-processors ───────────────────┐
│  process A (client.id=orders-consumer-a)   process B (...-b)            │
│  ┌─────────┐  queue(max=32)  ┌──────────────┐                           │
│  │ poll()  │ ──────────────► │ worker pool  │ ──► OrderStore (SQLite)   │
│  │ thread  │   pause/resume  │ (N threads)  │     UNIQUE(event_id)      │
│  └─────────┘                 └──────────────┘                           │
│        │ commit(sync) after success                                     │
└─────────────────────────────────────────────────────────────────────────┘
```

## Запуск

```bash
docker compose up -d          # Kafka
python -m venv venv && source venv/bin/activate
pip install -r requirements.txt
export PYTHONPATH=src

# топик создаётся продюсером
python src/produce_orders.py --count 200 --orders 40

# 2–3 консьюмера (разные терминалы)
python src/consumer.py --id a --workers 4 --queue-size 32 --work-ms 50
python src/consumer.py --id b --workers 4 --queue-size 32 --work-ms 50
python src/consumer.py --id c --workers 4 --queue-size 32 --work-ms 50

# статистика внешней системы
python src/stats.py
```

Graceful stop: `Ctrl+C` / `kill -TERM <pid>` → `wakeup()` → drain workers → sync commit → `close()`.

## 1. Ручной коммит

В коде явно:

```python
"enable.auto.commit": False
...
self.consumer.commit(offsets=tps, asynchronous=False)
```

Коммит вызывается **после** успешного `store.process(...)` (и периодически по уже завершённым offset’ам).

**Почему синхронный commit:**  
При `asynchronous=True` процесс может умереть между «обработали» и фактической записью offset в Kafka → при рестарте сообщение обработается снова. Для нашего сценария (идемпотентная запись + at-least-once) sync commit уменьшает окно редоставки. Асинхронный commit уместен, когда допустима более частая редоставка и важнее throughput poll-цикла.

## 2. Пул + backpressure (pause / resume)

- `poll()` только читает и кладёт `WorkItem` в `queue.Queue(maxsize=N)`.
- Обработка — в `ThreadPoolExecutor` (не в poll-потоке).
- Когда очередь почти полна → `consumer.pause(assignment)`.
- Когда очередь ≤ N/2 → `consumer.resume(assignment)`.

Зачем: если обрабатывать «в лоб» в poll-потоке, долгий IO блокирует `poll()` → риск превысить `max.poll.interval.ms` → rebalance storm.  
Pause останавливает новые fetch’и, но **не** мешает слать heartbeat (poll с пустым результатом / короткий poll при ожидании слота очереди).

Логи:

```
[orders-consumer-a] PAUSE partitions (queue full=31)
[orders-consumer-a] RESUME partitions (queue=12)
```

## 3. Graceful shutdown

```python
signal SIGTERM/SIGINT → request_stop() → consumer.wakeup()
```

`wakeup()` прерывает `poll()`, цикл выходит в `finally`:

1. дождаться in-flight workers (до 15 с);
2. отправить poison-pill в очередь;
3. `executor.shutdown(wait=True)`;
4. **финальный sync commit**;
5. `consumer.close()`.

Пример лога:

```
[orders-consumer-a] signal 15
[orders-consumer-a] shutting down...
[orders-consumer-a] COMMIT [(0, 41), (2, 38)]
[orders-consumer-a] stats={'processed': 95, 'duplicates': 0, 'errors': 0} ...
[orders-consumer-a] graceful shutdown complete
```

## 4. Идемпотентность

Таблица `processed_orders` с `event_id TEXT PRIMARY KEY`.  
Повторная обработка того же события → `IntegrityError` → статус `duplicate`, **новая строка не создаётся**.

```python
INSERT INTO processed_orders (...) VALUES (...)
# on conflict → return "duplicate"
```

Это закрывает at-least-once: редоставка после kill безопасна.

## 5. Эксперимент «убей консьюмера»

### Команды

```bash
chmod +x scripts/kill_experiment.sh
# нужен запущенный docker compose (Kafka)
bash scripts/kill_experiment.sh
```

Пошагово вручную:

```bash
export PYTHONPATH=src
python -c "from store import OrderStore; OrderStore().reset()"
python src/produce_orders.py --count 200 --orders 40

python src/consumer.py --id a --workers 2 --work-ms 80 &
PID_A=$!
python src/consumer.py --id b --workers 2 --work-ms 80 &
PID_B=$!

sleep 6
python src/stats.py          # например rows≈40–80 (частично)

kill -9 $PID_A               # жёсткое убийство mid-batch
python src/stats.py

python src/consumer.py --id a --workers 2 --work-ms 80 &
# ждать, пока rows не станет 200
python src/stats.py

kill -TERM $PID_B            # graceful остальных
```

### Ожидаемые числа (типичный прогон)

| Этап | rows (уникальные event_id) | duplicates (в логах) | Потери |
|------|----------------------------|----------------------|--------|
| После produce | 0 в store / 200 в топике | — | — |
| После частичной обработки | 40–100 | 0 | 0 |
| Сразу после kill -9 | то же (незакоммиченные уйдут в re-delivery) | 0 | 0 |
| После рестарта и догона | **200** | ≥0 (редоставка уже обработанных) | **0** |
| Дубли в store | **0** (PRIMARY KEY) | — | — |

Смысл:

- **Потерь нет:** незакоммиченные offset’ы читаются снова.
- **Дублей в результате нет:** `event_id` уникален во внешней системе.
- В логах консьюмера могут быть `duplicates: N` — это как раз редоставки, отсечённые идемпотентностью.

Пример финального вывода:

```text
{'rows': 200, 'unique_orders': 40, 'db': '.../data/orders_result.db'}
```

## Параметры, связанные с max.poll.interval.ms

| Параметр | Значение по умолчанию в коде | Роль |
|----------|------------------------------|------|
| `max.poll.interval.ms` | 300000 (5 мин) | лимит между poll при обработке |
| `queue_size` | 32 | ограничение in-memory работы |
| `workers` | 4 | параллелизм IO |
| `work_ms` | 50 | имитация медленной внешней системы |

Pause/resume не даёт очереди расти бесконечно и удерживает время «между полезными poll» под контролем: poll-поток не блокируется на IO.

## Файлы

| Файл | Назначение |
|------|------------|
| `src/consumer.py` | группа, manual commit, pool, pause/resume, wakeup |
| `src/store.py` | внешняя система + UNIQUE event_id |
| `src/produce_orders.py` | генерация событий |
| `src/stats.py` | счётчик записей |
| `scripts/kill_experiment.sh` | полный эксперимент kill -9 |
| `docker-compose.yml` | Kafka |
| `README.md` | этот файл |

## Краткий чеклист приёмки

- [x] `enable.auto.commit=false`, commit после обработки (sync)
- [x] обработка в пуле, не в poll-потоке
- [x] pause/resume при полной/пустой очереди
- [x] graceful shutdown через `wakeup()` + финальный commit
- [x] идемпотентность по `event_id`
- [x] kill -9 → re-delivery → rows=N, дублей в store=0
