[![CI](https://github.comSpaseMaker/spreadgate-websocket_MOD-01/actions/workflows/ci.yml/badge.svg)](https://github.comSpaseMaker/spreadgate-websocket_MOD-01/actions/workflows/ci.yml)

# spreadgate-websocket_MOD-01 (`spreadgate-guard`)

> **Market data reliability module: asynchronous WebSocket reconnect, silent-hang detection, and deterministic L2 orderbook integrity.**

This open-source showcase module demonstrates the ingestion and self-healing transport architecture behind **SpreadGate**. Designed for quantitative trading systems, arbitrage scanners, and crypto market data pipelines where corrupted orderbook state or zombie WebSocket connections directly cause execution errors.

---

## 1. Architecture & Failure Handling

Standard exchange WebSocket wrappers often fail silently under real network degradation:
- **Zombie Connections:** TCP sockets stay `ESTABLISHED`, but market data frames freeze without raising a socket exception.
- **Corrupted L2 OrderBooks:** Dropped packets or out-of-order deltas create crossed books (`best_bid >= best_ask`), triggering false trading signals.
- **Reconnect Storms:** Fixed-interval retries trigger exchange IP rate-limit bans during regional network outages.

### Data Flow & Trust Gate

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

### Key Engineering Components

- **Silent Disconnect Watchdog (`client.py`):** Tracks monotonic feed age (`feed_age_ms`). If frames stall beyond `stale_threshold_ms`, the stream transitions to `STALE` and triggers a clean reconnect.
- **Explicit Finite State Machine (`telemetry.py`):** Deterministic lifecycle (`DISCONNECTED -> CONNECTING -> CONNECTED -> STALE -> RECONNECTING`) exposing a single pre-trade trust gate (`telemetry.is_data_trustworthy()`).
- **Exponential Backoff + Full Jitter (`client.py`):** Prevents synchronized retry storms (`random.uniform(0, min(max_delay, base * 2^attempt))`).
- **Deterministic L2 OrderBook (`orderbook.py`):** Strict `Decimal` precision with a built-in **Crossed Book Guard** (`best_bid >= best_ask` -> `CrossedBookError`) that invalidates local state immediately upon anomaly.
- **Self-Healing REST Reconciliation (`adapters/bybit.py`):** Reference Bybit Spot v5 adapter enforcing sequence progression, handling matching-engine resets (`u == 1`), and restoring state via Public REST snapshot.
- **Clock & Timestamp Unit Guard (`telemetry.py`):** Separates `time.monotonic()` (RTT and feed age) from UTC wall-clock time, normalizing second vs. millisecond exchange timestamps.

---

## 2. Test Results & Recovery Demonstration

All tests and chaos simulations run 100% offline against controlled local mock WebSocket and REST servers (no API keys or live exchange connections required).

### Chaos & Self-Healing Demo Output

Running `python examples/chaos_demo.py` injects a **Silent Disconnect** (`feed_age_ms > 400ms`) followed by an **Out-of-Order Sequence Gap** (`seq=150 <= last_seq=200`), verifying automatic REST recovery (`seq=500`) and subsequent delta synchronization (`seq=501`):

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

### Quick Start & Offline Test Suite

```bash
# 1. Create and activate virtual environment
# Windows (PowerShell - use full path to python.exe if not in PATH):
python -m venv .venv
.\.venv\Scripts\Activate.ps1
# Linux / macOS:
# python3 -m venv .venv && source .venv/bin/activate

# 2. Install in editable mode with dev dependencies
pip install -e ".[dev]"

# 3. Run offline test suite
pytest

# 4. Run chaos & self-healing simulation (auto-exits after ~2.1s)
python examples/chaos_demo.py
```

---

## 3. Limitations, Open-Core License & Contact

- **Scope & Limitations:** This module is a pure-Python (`asyncio`) market data reliability and integrity layer. It is not a kernel-bypass HFT engine, and live latency depends on network routing and exchange load.
- **Open-Core Notice:** The transport, watchdog, and orderbook integrity layer (`MOD-01`) is released under the **MIT License** as an engineering demonstration (not a trading strategy and not investment advice). Proprietary execution engines, multi-exchange routing, VWAP liquidity calculators, and pre-trade Risk Gate modules remain part of the private SpreadGate core (available for commercial integration under NDA).
- **Contact & Custom Integration:** For custom exchange adapters, WebSocket reliability audits, or NDA inquiries, reach out directly at **sm7studia@gmail.com**.
