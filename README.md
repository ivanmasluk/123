# Event Sourcing + CQRS + Outbox + Saga (минимальный рабочий пример)

## Схема потоков

```
[Клиент]
    │
    ▼
[Order Service]  ── пишет событие в events + outbox (одна транзакция)
    │
    │  (падение здесь НЕ теряет событие — оно уже в outbox)
    ▼
[Outbox Relay]   ── читает outbox, публикует в event_bus, помечает sent
    │
    ▼
[Event Bus]      ── таблица event_bus (имитация Kafka topic)
    │
    ├──► [Projection Service]  (идемпотентный consumer)
    │         обновляет read-модель orders_view
    │
    └──► [Saga / Choreography]
              order_created  → Payment
              order_paid     → Inventory
              inventory_reserved → Delivery
              при ошибке     → компенсирующие события
```

## Как запускать

```bash
python -m venv venv
source venv/bin/activate   # Windows: venv\Scripts\activate
pip install -r requirements.txt

# инициализация БД
python init_db.py

# в отдельных терминалах (или через demo.sh):
python relay.py            # outbox → event_bus
python projection_service.py
python order_service.py    # HTTP API на :8000
```

Быстрый сценарий одной командой:

```bash
bash demo.sh
```

## 1. Event Sourcing — состояние заказа из событий

Состояние заказа **никогда не хранится** как «текущая строка».  
Есть только поток событий:

- `order_created`
- `order_paid`
- `order_cancelled`
- `inventory_reserved`
- `order_shipped`
- `order_failed` (компенсация)

Функция `rebuild_order(order_id)` в `order_service.py` читает все события по `order_id` в порядке `version` и сворачивает их в объект состояния.

Пример (после `demo.sh`):

```
События заказа order-1:
  1. order_created   {items: [...], amount: 1500}
  2. order_paid      {payment_id: "pay-1"}
  3. inventory_reserved {reservation_id: "res-1"}

Восстановленное состояние:
  status = "reserved"
  amount = 1500
  payment_id = "pay-1"
  ...
```

Если прочитать поток заново — получится **то же самое** состояние.  
Это и есть источник правды.

## 2. CQRS-проекция

- Боевое состояние = свёртка событий (Event Sourcing).
- Витрина для чтения = таблица `orders_view` (обновляется Projection Service).

До обработки события проекция **отстаёт** (eventual consistency).  
После обработки — сходится.

`demo.sh` показывает:

```
[до проекции]  orders_view пустая или старая
[после]        orders_view.status == "reserved"
```

## 3. Outbox — гарантия доставки

В одной транзакции Order Service пишет:

1. событие в `events`
2. ту же запись в `outbox`

Relay (`relay.py`) в цикле:

- читает `outbox WHERE sent = 0`
- публикует в `event_bus`
- ставит `sent = 1`

**Эксперимент потери** (уже встроен в `demo.sh`):

1. Создаём заказ (событие попадает в `events` + `outbox`).
2. «Убиваем» процесс до того, как relay успел отправить.
3. Запускаем relay снова → событие всё равно уходит в `event_bus`.

Событие не теряется, потому что оно уже зафиксировано в outbox.

## 4. Идемпотентный consumer

Projection Service хранит таблицу `processed_events (event_id PRIMARY KEY)`.

При повторной доставке того же `event_id`:

```python
if already_processed(event_id):
    return   # ничего не меняем
```

Повторная доставка **не** удваивает обновление витрины.

## 5. Saga (хореография)

Выбрана **хореография** (см. `adr.md`).

Цепочка:

| Событие              | Кто реагирует   | Успех                     | Отказ / компенсация              |
|----------------------|-----------------|---------------------------|----------------------------------|
| order_created        | Payment         | order_paid                | order_cancelled                  |
| order_paid           | Inventory       | inventory_reserved        | payment_refunded + order_failed  |
| inventory_reserved   | Delivery        | order_shipped             | inventory_released + order_failed|

Компенсации реализованы как новые события (тоже пишутся через outbox).

## Файлы

| Файл                    | Назначение                          |
|-------------------------|-------------------------------------|
| order_service.py        | Event Sourcing + Outbox + API       |
| projection_service.py   | Идемпотентный consumer + витрина    |
| relay.py                | Outbox relay                        |
| saga_handlers.py        | Хореография + компенсации           |
| init_db.py              | Схема БД                            |
| demo.sh                 | Полный сценарий с доказательствами |
| adr.md                  | Architecture Decision Record        |
| requirements.txt        | Зависимости                         |
