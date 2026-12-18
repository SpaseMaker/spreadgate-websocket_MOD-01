from __future__ import annotations

import asyncio
import json
import time
from decimal import Decimal

import httpx
import pytest
import websockets

from spreadgate_guard.adapters.bybit import BybitSpotAdapter
from spreadgate_guard.orderbook import CrossedBookError, LocalOrderBook


def test_local_orderbook_crossed_book_guard() -> None:
    book = LocalOrderBook(symbol="BTCUSDT")
    book.apply_snapshot(
        bids=[(Decimal("100.0"), Decimal("1.5"))],
        asks=[(Decimal("101.0"), Decimal("2.0"))],
        seq=10,
    )
    assert book.best_bid == (Decimal("100.0"), Decimal("1.5"))
    assert book.best_ask == (Decimal("101.0"), Decimal("2.0"))

    with pytest.raises(CrossedBookError):
        book.apply_delta(
            bids=[(Decimal("101.5"), Decimal("1.0"))],
            asks=[],
            seq=11,
        )

    assert book.best_bid[0] >= book.best_ask[0]


async def test_bybit_adapter_snapshot_delta_and_u1_reset() -> None:
    done_event = asyncio.Event()

    async def ws_handler(ws):
        sub = json.loads(await ws.recv())
        await ws.send(json.dumps({"op": "subscribe", "success": True, "args": sub["args"]}))

        await ws.send(json.dumps({
            "topic": "orderbook.50.BTCUSDT",
            "type": "snapshot",
            "ts": int(time.time() * 1000),
            "data": {"s": "BTCUSDT", "b": [["50000.0", "1.0"]], "a": [["50001.0", "2.0"]], "u": 100, "seq": 1000},
        }))
        await asyncio.sleep(0.05)

        await ws.send(json.dumps({
            "topic": "orderbook.50.BTCUSDT",
            "type": "delta",
            "ts": int(time.time() * 1000),
            "data": {"s": "BTCUSDT", "b": [["50000.5", "0.5"]], "a": [["50001.0", "0"]], "u": 101, "seq": 1005},
        }))
        await asyncio.sleep(0.05)

        await ws.send(json.dumps({
            "topic": "orderbook.50.BTCUSDT",
            "type": "delta",
            "ts": int(time.time() * 1000),
            "data": {"s": "BTCUSDT", "b": [["51000.0", "3.0"]], "a": [["51002.0", "4.0"]], "u": 1, "seq": 2000},
        }))
        done_event.set()
        await asyncio.sleep(5.0)

    server = await websockets.serve(ws_handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]

    adapter = BybitSpotAdapter(symbol="BTCUSDT", depth=50, ws_url=f"ws://127.0.0.1:{port}")
    task = asyncio.create_task(adapter.start())
    try:
        await asyncio.wait_for(done_event.wait(), timeout=3.0)
        await asyncio.sleep(0.1)

        assert adapter.telemetry.is_data_trustworthy()
        assert adapter.orderbook.last_seq == 1
        assert adapter.orderbook.best_bid == (Decimal("51000.0"), Decimal("3.0"))
        assert adapter.orderbook.best_ask == (Decimal("51002.0"), Decimal("4.0"))
    finally:
        await adapter.stop()
        await asyncio.wait_for(task, timeout=2.0)
        server.close()
        await server.wait_closed()


async def test_bybit_adapter_recovers_via_rest_on_sequence_gap() -> None:
    recovered_event = asyncio.Event()

    def rest_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "retCode": 0,
                "retMsg": "OK",
                "result": {
                    "s": "BTCUSDT",
                    "b": [["60000.0", "2.0"]],
                    "a": [["60001.0", "2.5"]],
                    "ts": int(time.time() * 1000),
                    "u": 500,
                    "seq": 5000,
                },
                "time": int(time.time() * 1000),
            },
        )

    mock_http = httpx.AsyncClient(transport=httpx.MockTransport(rest_handler))

    async def ws_handler(ws):
        await ws.recv()
        await ws.send(json.dumps({
            "topic": "orderbook.50.BTCUSDT",
            "type": "snapshot",
            "ts": int(time.time() * 1000),
            "data": {"s": "BTCUSDT", "b": [["59000.0", "1.0"]], "a": [["59001.0", "1.0"]], "u": 100, "seq": 1000},
        }))
        await asyncio.sleep(0.05)

        # True update ID gap: expected u=101, got u=105
        await ws.send(json.dumps({
            "topic": "orderbook.50.BTCUSDT",
            "type": "delta",
            "ts": int(time.time() * 1000),
            "data": {"s": "BTCUSDT", "b": [["59000.5", "1.0"]], "a": [], "u": 105, "seq": 1050},
        }))
        await asyncio.sleep(0.15)
        recovered_event.set()
        await asyncio.sleep(5.0)

    server = await websockets.serve(ws_handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]

    adapter = BybitSpotAdapter(
        symbol="BTCUSDT",
        depth=50,
        ws_url=f"ws://127.0.0.1:{port}",
        http_client=mock_http,
    )
    task = asyncio.create_task(adapter.start())
    try:
        await asyncio.wait_for(recovered_event.wait(), timeout=3.0)
        await asyncio.sleep(0.05)

        assert adapter.sequence_gaps == 1
        assert adapter.successful_recoveries == 1
        assert adapter.telemetry.is_data_trustworthy()
        assert adapter.orderbook.last_seq == 500
        assert adapter.orderbook.best_bid == (Decimal("60000.0"), Decimal("2.0"))
    finally:
        await adapter.stop()
        await asyncio.wait_for(task, timeout=2.0)
        server.close()
        await server.wait_closed()
        await mock_http.aclose()


async def test_bybit_adapter_recovers_via_rest_on_crossed_book() -> None:
    recovered_event = asyncio.Event()

    def rest_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "retCode": 0,
                "retMsg": "OK",
                "result": {
                    "s": "BTCUSDT",
                    "b": [["70000.0", "1.5"]],
                    "a": [["70001.0", "1.5"]],
                    "ts": int(time.time() * 1000),
                    "u": 900,
                    "seq": 9000,
                },
                "time": int(time.time() * 1000),
            },
        )

    mock_http = httpx.AsyncClient(transport=httpx.MockTransport(rest_handler))

    async def ws_handler(ws):
        await ws.recv()
        await ws.send(json.dumps({
            "topic": "orderbook.50.BTCUSDT",
            "type": "snapshot",
            "ts": int(time.time() * 1000),
            "data": {"s": "BTCUSDT", "b": [["69000.0", "1.0"]], "a": [["69001.0", "1.0"]], "u": 100, "seq": 1000},
        }))
        await asyncio.sleep(0.05)

        await ws.send(json.dumps({
            "topic": "orderbook.50.BTCUSDT",
            "type": "delta",
            "ts": int(time.time() * 1000),
            "data": {"s": "BTCUSDT", "b": [["69005.0", "1.0"]], "a": [], "u": 101, "seq": 1010},
        }))
        await asyncio.sleep(0.15)
        recovered_event.set()
        await asyncio.sleep(5.0)

    server = await websockets.serve(ws_handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]

    adapter = BybitSpotAdapter(
        symbol="BTCUSDT",
        depth=50,
        ws_url=f"ws://127.0.0.1:{port}",
        http_client=mock_http,
    )
    task = asyncio.create_task(adapter.start())
    try:
        await asyncio.wait_for(recovered_event.wait(), timeout=3.0)
        await asyncio.sleep(0.05)

        assert adapter.crossed_books == 1
        assert adapter.successful_recoveries == 1
        assert adapter.telemetry.is_data_trustworthy()
        assert adapter.orderbook.last_seq == 900
        assert adapter.orderbook.best_bid == (Decimal("70000.0"), Decimal("1.5"))
    finally:
        await adapter.stop()
        await asyncio.wait_for(task, timeout=2.0)
        server.close()
        await server.wait_closed()
        await mock_http.aclose()