from __future__ import annotations

import json
from decimal import Decimal

import httpx
import pytest

from spreadgate_guard.adapters.bybit import BybitSpotAdapter
from spreadgate_guard.orderbook import CrossedBookError, LocalOrderBook


def make_mock_rest_client(
    bids: list[list[str]],
    asks: list[list[str]],
    seq: int = 500,
) -> httpx.AsyncClient:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "retCode": 0,
                "retMsg": "OK",
                "result": {
                    "s": "BTCUSDT",
                    "b": bids,
                    "a": asks,
                    "ts": 1700000005000,
                    "u": seq,
                    "seq": seq,
                },
                "time": 1700000005000,
            },
        )

    transport = httpx.MockTransport(handler)
    return httpx.AsyncClient(transport=transport)


def test_local_orderbook_crossed_book_guard() -> None:
    book = LocalOrderBook(symbol="BTCUSDT", depth=10)
    book.apply_snapshot(
        bids=[("100.00", "1.5"), ("99.50", "2.0")],
        asks=[("100.50", "1.0"), ("101.00", "3.0")],
        seq=1,
    )
    assert book.best_bid == (Decimal("100.00"), Decimal("1.5"))
    assert book.best_ask == (Decimal("100.50"), Decimal("1.0"))
    assert book.spread == Decimal("0.50")

    with pytest.raises(CrossedBookError):
        book.apply_delta(
            bids=[("100.60", "1.0")],
            asks=[],
            seq=2,
        )
    assert book.is_synchronized is False


async def test_bybit_adapter_snapshot_delta_and_u1_reset() -> None:
    mock_http = make_mock_rest_client(bids=[["100", "1"]], asks=[["101", "1"]])
    adapter = BybitSpotAdapter(symbol="BTCUSDT", depth=50, http_client=mock_http)

    try:
        # 1. Initial snapshot
        await adapter._handle_ws_message(
            json.dumps(
                {
                    "topic": "orderbook.50.BTCUSDT",
                    "type": "snapshot",
                    "ts": 1700000001000,
                    "data": {
                        "s": "BTCUSDT",
                        "b": [["50000.0", "1.0"], ["49999.0", "2.0"]],
                        "a": [["50001.0", "1.5"], ["50002.0", "3.0"]],
                        "u": 10,
                        "seq": 100,
                    },
                }
            )
        )
        assert adapter.orderbook.is_synchronized is True
        assert adapter.orderbook.best_bid == (Decimal("50000.0"), Decimal("1.0"))
        assert adapter.orderbook.best_ask == (Decimal("50001.0"), Decimal("1.5"))

        # 2. Valid delta (removes 50001.0 ask, updates bid)
        await adapter._handle_ws_message(
            json.dumps(
                {
                    "topic": "orderbook.50.BTCUSDT",
                    "type": "delta",
                    "ts": 1700000002000,
                    "data": {
                        "s": "BTCUSDT",
                        "b": [["50000.5", "0.8"]],
                        "a": [["50001.0", "0"]],
                        "u": 11,
                        "seq": 101,
                    },
                }
            )
        )
        assert adapter.orderbook.best_bid == (Decimal("50000.5"), Decimal("0.8"))
        assert adapter.orderbook.best_ask == (Decimal("50002.0"), Decimal("3.0"))

        # 3. Server reset event (u == 1) treated as fresh snapshot
        await adapter._handle_ws_message(
            json.dumps(
                {
                    "topic": "orderbook.50.BTCUSDT",
                    "type": "delta",
                    "ts": 1700000003000,
                    "data": {
                        "s": "BTCUSDT",
                        "b": [["50010.0", "1.2"]],
                        "a": [["50011.0", "1.4"]],
                        "u": 1,
                        "seq": 1,
                    },
                }
            )
        )
        assert adapter.orderbook.is_synchronized is True
        assert adapter.orderbook.last_seq == 1
        assert adapter.orderbook.best_bid == (Decimal("50010.0"), Decimal("1.2"))
        assert adapter.orderbook.best_ask == (Decimal("50011.0"), Decimal("1.4"))
    finally:
        await mock_http.aclose()


async def test_bybit_adapter_recovers_via_rest_on_sequence_gap() -> None:
    mock_http = make_mock_rest_client(
        bids=[["51000.0", "2.5"]],
        asks=[["51001.0", "3.5"]],
        seq=500,
    )
    adapter = BybitSpotAdapter(symbol="BTCUSDT", depth=50, http_client=mock_http)

    try:
        await adapter._handle_ws_message(
            json.dumps(
                {
                    "topic": "orderbook.50.BTCUSDT",
                    "type": "snapshot",
                    "ts": 1700000001000,
                    "data": {
                        "s": "BTCUSDT",
                        "b": [["50000.0", "1.0"]],
                        "a": [["50001.0", "1.0"]],
                        "u": 10,
                        "seq": 200,
                    },
                }
            )
        )
        assert adapter.orderbook.last_seq == 200

        # Out-of-order seq (199 <= 200) must trigger SequenceGapError -> REST reconciliation
        await adapter._handle_ws_message(
            json.dumps(
                {
                    "topic": "orderbook.50.BTCUSDT",
                    "type": "delta",
                    "ts": 1700000002000,
                    "data": {
                        "s": "BTCUSDT",
                        "b": [["50000.5", "1.0"]],
                        "a": [],
                        "u": 11,
                        "seq": 199,
                    },
                }
            )
        )

        assert adapter.telemetry.sequence_gaps == 1
        assert adapter.rest_reconciliations == 1
        assert adapter.successful_recoveries == 1
        assert adapter.orderbook.is_synchronized is True
        assert adapter.orderbook.last_seq == 500
        assert adapter.orderbook.best_bid == (Decimal("51000.0"), Decimal("2.5"))
        assert adapter.orderbook.best_ask == (Decimal("51001.0"), Decimal("3.5"))
    finally:
        await mock_http.aclose()


async def test_bybit_adapter_recovers_via_rest_on_crossed_book() -> None:
    mock_http = make_mock_rest_client(
        bids=[["52000.0", "1.0"]],
        asks=[["52002.0", "1.0"]],
        seq=900,
    )
    adapter = BybitSpotAdapter(symbol="BTCUSDT", depth=50, http_client=mock_http)

    try:
        await adapter._handle_ws_message(
            json.dumps(
                {
                    "topic": "orderbook.50.BTCUSDT",
                    "type": "snapshot",
                    "ts": 1700000001000,
                    "data": {
                        "s": "BTCUSDT",
                        "b": [["50000.0", "1.0"]],
                        "a": [["50001.0", "1.0"]],
                        "u": 10,
                        "seq": 300,
                    },
                }
            )
        )

        # Corrupted delta sets bid >= ask (50005.0 >= 50001.0) -> CrossedBookError -> REST recovery
        await adapter._handle_ws_message(
            json.dumps(
                {
                    "topic": "orderbook.50.BTCUSDT",
                    "type": "delta",
                    "ts": 1700000002000,
                    "data": {
                        "s": "BTCUSDT",
                        "b": [["50005.0", "1.0"]],
                        "a": [],
                        "u": 11,
                        "seq": 301,
                    },
                }
            )
        )

        assert adapter.telemetry.sequence_gaps == 1
        assert adapter.rest_reconciliations == 1
        assert adapter.successful_recoveries == 1
        assert adapter.orderbook.is_synchronized is True
        assert adapter.orderbook.best_bid == (Decimal("52000.0"), Decimal("1.0"))
        assert adapter.orderbook.best_ask == (Decimal("52002.0"), Decimal("1.0"))
    finally:
        await mock_http.aclose()