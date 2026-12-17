from __future__ import annotations

import json
import logging
from typing import Optional

import httpx
from websockets.asyncio.client import ClientConnection

from ..client import ResilientWebSocketClient
from ..orderbook import CrossedBookError, LocalOrderBook
from ..telemetry import StreamTelemetry

logger = logging.getLogger(__name__)


class SequenceGapError(Exception):
    """Raised when Bybit delta sequence ID is not strictly greater than last_seq."""


class BybitSpotAdapter:
    """
    Reference Market Data Adapter for Bybit Spot v5:
    - Subscribes to orderbook.{depth}.{symbol}
    - Handles 'snapshot' and 'delta'
    - Handles u == 1 reset
    - Enforces strict sequence growth (new_seq > last_seq) & Crossed Book Guard
    - Automatically triggers REST reconciliation on sequence gap or crossed book
    """

    DEFAULT_WS_URL = "wss://stream.bybit.com/v5/public/spot"
    DEFAULT_REST_URL = "https://api.bybit.com/v5/market/orderbook"

    def __init__(
        self,
        symbol: str = "BTCUSDT",
        depth: int = 50,
        ws_url: str = DEFAULT_WS_URL,
        rest_url: str = DEFAULT_REST_URL,
        stale_threshold_ms: float = 2000.0,
        http_client: Optional[httpx.AsyncClient] = None,
    ) -> None:
        self.symbol = symbol.upper()
        self.depth = depth
        self.ws_url = ws_url
        self.rest_url = rest_url

        self.telemetry = StreamTelemetry(
            exchange="bybit",
            symbol=self.symbol,
            stale_threshold_ms=stale_threshold_ms,
        )
        self.orderbook = LocalOrderBook(symbol=self.symbol, depth=depth)
        self._owns_http = http_client is None
        self._http = http_client or httpx.AsyncClient(timeout=5.0)

        self.rest_reconciliations: int = 0
        self.successful_recoveries: int = 0
        self.failed_recoveries: int = 0

        self.client = ResilientWebSocketClient(
            url=self.ws_url,
            telemetry=self.telemetry,
            on_message=self._handle_ws_message,
            on_connected=self._on_ws_connected,
            ping_payload=json.dumps({"op": "ping"}),
            ping_interval_sec=15.0,
        )

    async def start(self) -> None:
        await self.client.start()

    async def stop(self) -> None:
        await self.client.stop()
        if self._owns_http:
            await self._http.aclose()

    async def _on_ws_connected(self, ws: ClientConnection) -> None:
        self.orderbook.clear()
        self.telemetry.is_synchronized = False
        sub_msg = {
            "op": "subscribe",
            "args": [f"orderbook.{self.depth}.{self.symbol}"],
        }
        await ws.send(json.dumps(sub_msg))

    async def _handle_ws_message(self, raw_msg: str | bytes) -> None:
        text = raw_msg.decode("utf-8") if isinstance(raw_msg, bytes) else raw_msg
        payload = json.loads(text)

        if not isinstance(payload, dict):
            return

        if "op" in payload and "topic" not in payload:
            self.telemetry.record_message()
            return

        topic = payload.get("topic", "")
        if not topic.startswith(f"orderbook.{self.depth}.{self.symbol}"):
            return

        exch_ts = payload.get("ts")
        self.telemetry.record_message(exch_ts=exch_ts)

        msg_type = payload.get("type")
        data = payload.get("data") or {}

        bids = data.get("b", [])
        asks = data.get("a", [])
        update_id = data.get("u")
        seq = data.get("seq")
        effective_seq = int(seq) if seq is not None else (int(update_id) if update_id is not None else None)

        try:
            if msg_type == "snapshot" or update_id == 1:
                self.orderbook.apply_snapshot(bids=bids, asks=asks, seq=effective_seq)
                self.telemetry.is_synchronized = True
                return

            if msg_type == "delta":
                if not self.orderbook.is_synchronized:
                    await self.reconcile_via_rest()
                    return

                if (
                    effective_seq is not None
                    and self.orderbook.last_seq is not None
                    and effective_seq <= self.orderbook.last_seq
                ):
                    raise SequenceGapError(
                        f"Out-of-order or duplicate seq for {self.symbol}: "
                        f"new_seq={effective_seq} <= last_seq={self.orderbook.last_seq}"
                    )

                self.orderbook.apply_delta(bids=bids, asks=asks, seq=effective_seq)
                self.telemetry.is_synchronized = True

        except (SequenceGapError, CrossedBookError) as exc:
            logger.warning("[Bybit %s] Integrity violation: %s", self.symbol, exc)
            self.telemetry.record_sequence_gap()
            self.orderbook.is_synchronized = False
            await self.reconcile_via_rest()

    async def reconcile_via_rest(self) -> bool:
        self.rest_reconciliations += 1
        try:
            resp = await self._http.get(
                self.rest_url,
                params={
                    "category": "spot",
                    "symbol": self.symbol,
                    "limit": self.depth,
                },
            )
            resp.raise_for_status()
            body = resp.json()
            if body.get("retCode") != 0:
                raise RuntimeError(f"Bybit REST error: {body}")

            result = body["result"]
            bids = result.get("b", [])
            asks = result.get("a", [])
            seq = result.get("seq") or result.get("u")
            exch_ts = result.get("ts") or body.get("time")

            self.orderbook.apply_snapshot(
                bids=bids,
                asks=asks,
                seq=int(seq) if seq is not None else None,
            )
            self.telemetry.record_message(exch_ts=exch_ts)
            self.telemetry.is_synchronized = True
            self.successful_recoveries += 1
            return True
        except Exception as exc:
            logger.error("[Bybit %s] REST reconciliation failed: %s", self.symbol, exc)
            self.telemetry.is_synchronized = False
            self.failed_recoveries += 1
            return False