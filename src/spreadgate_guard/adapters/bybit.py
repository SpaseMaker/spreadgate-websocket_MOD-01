from __future__ import annotations

import asyncio
import json
import logging
from decimal import Decimal
from typing import Any, Optional

import httpx
from websockets.asyncio.client import ClientConnection

from ..client import ResilientWebSocketClient
from ..orderbook import CrossedBookError, LocalOrderBook
from ..telemetry import StreamTelemetry, normalize_exchange_ts_ms

logger = logging.getLogger(__name__)


class SequenceGapError(RuntimeError):
    """Raised when incoming Bybit orderbook update ID (u) breaks strict continuity."""


class BybitSpotAdapter:
    WS_URL = "wss://https://bybit.com"
    REST_URL = "https://bybit.com"

    def __init__(
        self,
        symbol: str = "BTCUSDT",
        depth: int = 50,
        ws_url: str = WS_URL,
        rest_url: str = REST_URL,
        stale_threshold_ms: float = 2000.0,
        http_client: Optional[httpx.AsyncClient] = None,
    ) -> None:
        self.symbol = symbol.upper()
        self.depth = depth
        self.topic = f"orderbook.{depth}.{self.symbol}"
        self.rest_url = rest_url

        self.telemetry = StreamTelemetry(
            exchange="bybit",
            symbol=self.symbol,
            stale_threshold_ms=stale_threshold_ms,
        )
        self.orderbook = LocalOrderBook(symbol=self.symbol)
        self._external_http = http_client is not None
        self._http = http_client or httpx.AsyncClient(timeout=5.0)
        self._recovery_lock = asyncio.Lock()

        self.sequence_gaps = 0
        self.crossed_books = 0
        self.recovery_attempts = 0
        self.successful_recoveries = 0
        self.last_cross_seq: Optional[int] = None

        self.client = ResilientWebSocketClient(
            url=ws_url,
            telemetry=self.telemetry,
            on_message=self._on_raw_message,
            on_connected=self._on_connected,
            ping_payload=json.dumps({"op": "ping"}),
            ping_interval_sec=15.0,
        )

    async def start(self) -> None:
        await self.client.start()

    async def stop(self) -> None:
        await self.client.stop()
        if not self._external_http:
            await self._http.aclose()

    async def _on_connected(self, ws: ClientConnection) -> None:
        self.telemetry.is_synchronized = False
        self.orderbook.clear()
        sub_msg = {"op": "subscribe", "args": [self.topic]}
        await ws.send(json.dumps(sub_msg))

    async def _on_raw_message(self, raw_msg: str | bytes) -> None:
        text = raw_msg.decode("utf-8") if isinstance(raw_msg, bytes) else raw_msg
        payload = json.loads(text)

        if not isinstance(payload, dict):
            return

        if payload.get("op") in ("pong", "subscribe") or "ret_msg" in payload:
            self.telemetry.record_message()
            return

        if payload.get("topic") != self.topic:
            return

        msg_type = payload.get("type")
        data = payload.get("data")
        if not isinstance(data, dict) or msg_type not in ("snapshot", "delta"):
            return

        exchange_ts = normalize_exchange_ts_ms(payload.get("ts"))
        try:
            self._apply_orderbook_payload(msg_type=msg_type, data=data)
            self.telemetry.record_message(exchange_ts)
        except (SequenceGapError, CrossedBookError) as exc:
            logger.warning("[Bybit %s] Integrity violation: %s", self.symbol, exc)
            self.telemetry.is_synchronized = False
            self.orderbook.clear()
            await self.recover_from_rest()

    def _apply_orderbook_payload(self, msg_type: str, data: dict[str, Any]) -> None:
        raw_u = data.get("u")
        if raw_u is None:
            return
        update_id = int(raw_u)
        cross_seq = int(data["seq"]) if data.get("seq") is not None else None
        bids = [(Decimal(p), Decimal(q)) for p, q in data.get("b", [])]
        asks = [(Decimal(p), Decimal(q)) for p, q in data.get("a", [])]

        if msg_type == "snapshot":
            self.orderbook.apply_snapshot(bids=bids, asks=asks, seq=update_id)
            self.last_cross_seq = cross_seq
            self.telemetry.is_synchronized = True
            return

        if self.orderbook.last_seq is None:
            raise SequenceGapError(
                f"Received delta u={update_id} before initial snapshot for {self.symbol}"
            )

        if update_id == 1:
            logger.info("[Bybit %s] Detected engine reset u==1; resetting book.", self.symbol)
            self.orderbook.clear()
            self.orderbook.apply_snapshot(bids=bids, asks=asks, seq=1)
            self.last_cross_seq = cross_seq
            self.telemetry.is_synchronized = True
            return

        expected_u = self.orderbook.last_seq + 1
        if update_id != expected_u:
            self.sequence_gaps += 1
            raise SequenceGapError(
                f"Orderbook update gap for {self.symbol}: expected u={expected_u}, got u={update_id}"
            )

        try:
            self.orderbook.apply_delta(bids=bids, asks=asks, seq=update_id)
            self.last_cross_seq = cross_seq
        except CrossedBookError:
            self.crossed_books += 1
            raise

    async def recover_from_rest(self) -> bool:
        async with self._recovery_lock:
            self.recovery_attempts += 1
            try:
                resp = await self._http.get(
                    self.rest_url,
                    params={"category": "spot", "symbol": self.symbol, "limit": self.depth},
                )
                resp.raise_for_status()
                body = resp.json()
                if body.get("retCode") != 0:
                    raise RuntimeError(f"Bybit REST error: {body}")

                result = body["result"]
                update_id = int(result["u"])
                cross_seq = int(result["seq"]) if result.get("seq") is not None else None
                bids = [(Decimal(p), Decimal(q)) for p, q in result.get("b", [])]
                asks = [(Decimal(p), Decimal(q)) for p, q in result.get("a", [])]

                self.orderbook.apply_snapshot(bids=bids, asks=asks, seq=update_id)
                self.last_cross_seq = cross_seq
                self.telemetry.is_synchronized = True
                self.telemetry.record_message(
                    normalize_exchange_ts_ms(result.get("ts"))
                )
                self.successful_recoveries += 1
                return True
            except Exception as exc:
                self.telemetry.is_synchronized = False
                logger.error("[Bybit %s] REST recovery failed: %s", self.symbol, exc)
                return False