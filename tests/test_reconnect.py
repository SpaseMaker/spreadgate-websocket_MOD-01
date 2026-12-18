from __future__ import annotations

import asyncio
import json

import websockets

from spreadgate_guard.client import (
    ResilientWebSocketClient,
    compute_backoff_with_full_jitter,
)
from spreadgate_guard.telemetry import (
    ConnectionState,
    StreamTelemetry,
    normalize_exchange_ts_ms,
)


def test_timestamp_unit_guard() -> None:
    assert normalize_exchange_ts_ms(None) is None
    assert normalize_exchange_ts_ms(1700000000) == 1700000000000.0
    assert normalize_exchange_ts_ms(1700000000123) == 1700000000123.0


def test_exponential_backoff_with_full_jitter_bounds() -> None:
    for attempt in range(0, 6):
        max_bound = min(30.0, 0.5 * (2**attempt))
        for _ in range(50):
            delay = compute_backoff_with_full_jitter(
                attempt=attempt, base_delay_sec=0.5, max_delay_sec=30.0
            )
            assert 0.0 <= delay <= max_bound


async def test_silent_disconnect_watchdog_triggers_auto_reconnect() -> None:
    connections_seen = 0
    second_connection_ready = asyncio.Event()

    async def handler(ws):
        nonlocal connections_seen
        connections_seen += 1
        conn_num = connections_seen
        if conn_num == 1:
            await ws.send(json.dumps({"hello": 1}))
            await asyncio.sleep(5.0)
        else:
            await ws.send(json.dumps({"hello": 2}))
            second_connection_ready.set()
            await asyncio.sleep(5.0)

    server = await websockets.serve(handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]

    telemetry = StreamTelemetry(
        exchange="mock",
        symbol="BTCUSDT",
        stale_threshold_ms=150.0,
    )
    telemetry.is_synchronized = True
    received = []

    async def on_msg(raw: str | bytes) -> None:
        telemetry.record_message()
        received.append(json.loads(raw))

    client = ResilientWebSocketClient(
        url=f"ws://127.0.0.1:{port}",
        telemetry=telemetry,
        on_message=on_msg,
        watchdog_interval_sec=0.05,
        base_backoff_sec=0.05,
        max_backoff_sec=0.1,
    )

    task = asyncio.create_task(client.start())
    try:
        await asyncio.wait_for(second_connection_ready.wait(), timeout=3.0)
        await asyncio.sleep(0.05)

        assert connections_seen >= 2
        assert telemetry.stale_events >= 1
        assert telemetry.reconnect_count >= 1
        assert telemetry.state == ConnectionState.CONNECTED
        assert any(msg.get("hello") == 2 for msg in received)
    finally:
        await client.stop()
        await asyncio.wait_for(task, timeout=2.0)
        server.close()
        await server.wait_closed()

async def test_clean_peer_close_triggers_auto_reconnect() -> None:
    connections_seen = 0
    second_connection_ready = asyncio.Event()

    async def handler(ws):
        nonlocal connections_seen
        connections_seen += 1
        if connections_seen == 1:
            await ws.send(json.dumps({"hello": 1}))
            await ws.close(code=1000, reason="Normal close")
        else:
            await ws.send(json.dumps({"hello": 2}))
            second_connection_ready.set()
            await asyncio.sleep(5.0)

    server = await websockets.serve(handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    telemetry = StreamTelemetry(exchange="mock", symbol="BTCUSDT", stale_threshold_ms=5000.0)
    telemetry.is_synchronized = True

    client = ResilientWebSocketClient(
        url=f"ws://127.0.0.1:{port}",
        telemetry=telemetry,
        on_message=lambda raw: asyncio.sleep(0),
        base_backoff_sec=0.05,
        max_backoff_sec=0.1,
    )
    task = asyncio.create_task(client.start())
    try:
        await asyncio.wait_for(second_connection_ready.wait(), timeout=3.0)
        assert connections_seen >= 2
        assert telemetry.reconnect_count >= 1
    finally:
        await client.stop()
        await asyncio.wait_for(task, timeout=2.0)
        server.close()
        await server.wait_closed()