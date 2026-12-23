[![CI](https://github.com)](https://github.com)

**Language / Мова:** [English](README.md) | Українська

# spreadgate-websocket_MOD-01 (`spreadgate-guard`)

> **Модуль надійності ринкових даних: асинхронне перепідключення WebSocket, детекція «тихого зависання» та детермінована цілісність L2-стакана ордерів.**

Цей open-source демонстраційний модуль показує архітектуру прийому даних і самовідновлюваного транспорту, що лежить в основі **SpreadGate**. Розроблений для квантових торгових систем, арбітражних сканерів та пайплайнів крипто-ринкових даних, де пошкоджений стан стакана ордерів або «зомбі»-з'єднання WebSocket напряму призводять до помилок виконання ордерів.

---

## 1. Архітектура та обробка збоїв

Стандартні обгортки над біржовими WebSocket часто відмовляють непомітно під час реальної деградації мережі:
- **Зомбі-з'єднання (Zombie Connections):** TCP-сокети залишаються у стані `ESTABLISHED`, але пакети з ринковими даними перестають надходити без викидання винятку сокета.
- **Пошкоджені L2-стакани (Corrupted L2 OrderBooks):** Втрачені пакети або дельти, що прийшли не по порядку, створюють перехрещені стакани (`best_bid >= best_ask`), викликаючи хибні торгові сигнали.
- **Шторми перепідключень (Reconnect Storms):** Повторні спроби з фіксованим інтервалом призводять до блокування IP-адреси біржею (rate-limit ban) під час регіональних збоїв мережі.

### Потік даних та шлюз довіри (Data Flow & Trust Gate)

```text
Exchange WS Feed ──► ResilientWebSocketClient (FSM + Watchdog + Full Jitter)
                            │
                            ▼
                     BybitSpotAdapter (Sequence Guard + u==1 Reset)
                            │
              ┌─────────────┴─────────────┐
              ▼                           ▼
     LocalOrderBook (Decimal)      StreamTelemetry
     [Crossed Book Guard]          [is_data_trustworthy()]
              │
              └──► On Gap / Crossed Book ──► Auto REST Reconciliation
```

### Ключові інженерні компоненти

- **Watchdog «тихого відключення» (`client.py`):** Відстежує монотонний вік потоку (`feed_age_ms`). Якщо кадри затримуються довше за `stale_threshold_ms`, потік переходить у стан `STALE` і запускає чисте перепідключення.
- **Явний скінченний автомат (`telemetry.py`):** Детермінований життєвий цикл (`DISCONNECTED -> CONNECTING -> CONNECTED -> STALE -> RECONNECTING`), що надає єдиний передторговий шлюз довіри (`telemetry.is_data_trustworthy()`).
- **Експоненційна затримка + Full Jitter (`client.py`):** Запобігає синхронізованим штормам повторних запитів (`random.uniform(0, min(max_delay, base * 2^attempt))`).
- **Детермінований L2 OrderBook (`orderbook.py`):** Сувора точність `Decimal` із вбудованим **Crossed Book Guard** (`best_bid >= best_ask` -> `CrossedBookError`), який миттєво інвалідує локальний стан при виявленні аномалії.
- **Самовідновлювана REST-звірка (`adapters/bybit.py`):** Еталонний адаптер Bybit Spot v5, що контролює послідовність оновлень, обробляє скидання матчинг-рушія (`u == 1`) та відновлює стан через публічний REST-знімок.
- **Контроль годинника та одиниць часу (`telemetry.py`):** Відокремлює `time.monotonic()` (RTT та вік потоку) від системного часу UTC, нормалізуючи секундні та мілісекундні мітки часу біржі.

---

## 2. Результати тестів та демонстрація відновлення

Усі тести та хаос-симуляції запускаються на 100% офлайн проти контрольованих локальних mock-серверів WebSocket та REST (API-ключі або підключення до реальних бірж не потрібні).

### Вивід демо-симуляції хаосу та самовідновлення

Запуск `python examples/chaos_demo.py` інжектує **тихе відключення** (`feed_age_ms > 400ms`), за яким іде **порушення послідовності пакетів** (`seq=150 <= last_seq=200`), перевіряючи автоматичне відновлення через REST (`seq=500`) та подальшу синхронізацію дельт (`seq=501`):

```text
=== SpreadGate MOD-01: Chaos & Self-Healing Telemetry Demo ===

[t=1.05s] state=CONNECTED    | trustworthy=True  | age=230.518ms | seq= 500 | bid=95005.0 | ask=95006.0 | reconn=1 | rest_ok=1
[t=1.20s] state=CONNECTED    | trustworthy=True  | age=132.082ms | seq= 501 | bid=95005.5 | ask=95006.0 | reconn=1 | rest_ok=1
[t=1.35s] state=CONNECTED    | trustworthy=True  | age=298.059ms | seq= 501 | bid=95005.5 | ask=95006.0 | reconn=1 | rest_ok=1
[bybit BTCUSDT] Disconnected (TimeoutError: Silent disconnect detected: feed_age_ms=434.168 > threshold=400.0). Scheduling reconnect...
[t=1.50s] state=CONNECTING   | trustworthy=False | age=450.635ms | seq= 501 | bid=95005.5 | ask=95006.0 | reconn=2 | rest_ok=1
[t=1.65s] state=CONNECTED    | trustworthy=True  | age=162.193ms | seq= 200 | bid=95002.0 | ask=95003.0 | reconn=2 | rest_ok=1
[Bybit BTCUSDT] Integrity violation: Orderbook update gap for BTCUSDT: expected u=201, got u=205
[t=1.80s] state=CONNECTED    | trustworthy=True  | age=124.795ms | seq= 500 | bid=95005.0 | ask=95006.0 | reconn=2 | rest_ok=2
[t=1.95s] state=CONNECTED    | trustworthy=True  | age=17.154ms  | seq= 501 | bid=95005.5 | ask=95006.0 | reconn=2 | rest_ok=2
[t=2.10s] state=CONNECTED    | trustworthy=True  | age=182.625ms | seq= 501 | bid=95005.5 | ask=95006.0 | reconn=2 | rest_ok=2
```

### Швидкий старт та офлайн-набір тестів

```bash
# 1. Створити та активувати віртуальне середовище
# Windows (PowerShell - вкажіть повний шлях до python.exe, якщо його немає в PATH):
python -m venv .venv
.\.venv\Scripts\Activate.ps1
# Linux / macOS:
# python3 -m venv .venv && source .venv/bin/activate

# 2. Встановити в режимі розробки (editable mode) із dev-залежностями
pip install -e ".[dev]"

# 3. Запустити офлайн-тести
pytest

# 4. Запустити симуляцію хаосу та самовідновлення (автоматично завершиться через ~2.1с)
python examples/chaos_demo.py
```

---

## 3. Обмеження, ліцензія Open-Core та контакти

- **Сфера застосування та обмеження:** Цей модуль є шаром надійності та цілісності ринкових даних на чистому Python (`asyncio`). Він не є HFT-рушієм із обходом ядра ОС (kernel-bypass), а реальна затримка залежить від маршрутизації мережі та навантаження на біржу.
- **Примітка про Open-Core:** Транспортний шар, watchdog та модуль цілісності стакана ордерів (`MOD-01`) випущені під ліцензією **MIT License** як інженерна демонстрація (не є торговою стратегією чи інвестиційною порадою). Пропрієтарні рушії виконання ордерів, мультибіржова маршрутизація, калькулятори ліквідності VWAP та модулі передторгового Risk Gate залишаються частиною закритого ядра SpreadGate (доступні для комерційної інтеграції під NDA).
- **Контакти та кастомна інтеграція:** Щодо розробки кастомних адаптерів бірж, аудиту надійності WebSocket або запитів під NDA пишіть напряму на **sm7studia@gmail.com**.
