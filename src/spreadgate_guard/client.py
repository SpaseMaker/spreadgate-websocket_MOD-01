from __future__ import annotations

import asyncio
import json
import logging
import random
from typing import Awaitable, Callable, Optional

import websockets
from websockets.asyncio.client import ClientConnection

from .telemetry import ConnectionState, StreamTelemetry, now_monotonic_ms

logger = logging.getLogger(__name__)


def compute_backoff_with_full_jitter(
    attempt: int,
    base_delay_sec: float = 0.5,
    max_delay_sec: float = 30.0,
) -> float:
    exp_delay = min(max_delay_sec, base_delay_sec * (2 ** max(0, attempt)))
    return random.uniform(0.0, exp_delay)


class ResilientWebSocketClient:
    def __init__(
        self,
        url: str,
        telemetry: StreamTelemetry,
        on_message: Callable[[str | bytes], Awaitable[None]],
        on_connected: Optional[Callable[[ClientConnection], Awaitable[None]]] = None,
        ping_payload: Optional[str] = None,
        ping_interval_sec: float = 15.0,
        watchdog_interval_sec: float = 0.25,
        base_backoff_sec: float = 0.5,
        max_backoff_sec: float = 30.0,
    ) -> None:
        self.url = url
        self.telemetry = telemetry
        self.on_message = on_message
        self.on_connected = on_connected
        self.ping_payload = ping_payload
        self.ping_interval_sec = ping_interval_sec
        self.watchdog_interval_sec = watchdog_interval_sec
        self.base_backoff_sec = base_backoff_sec
        self.max_backoff_sec = max_backoff_sec

        self._stop_event = asyncio.Event()
        self._ws: Optional[ClientConnection] = None
        self._last_ping_sent_monotonic_ms: Optional[float] = None
        self._attempt = 0

    async def start(self) -> None:
        self._stop_event.clear()
        while not self._stop_event.is_set():
            self.telemetry.state = ConnectionState.CONNECTING
            try:
                async with websockets.connect(
                    self.url,
                    ping_interval=None,
                    close_timeout=2.0,
                ) as ws:
                    self._ws = ws
                    self._attempt = 0
                    self.telemetry.mark_connected()
                    self.telemetry.record_message()

                    if self.on_connected is not None:
                        await self.on_connected(ws)

                    tasks = [
                        asyncio.create_task(self._read_loop(ws), name="ws_read_loop"),
                        asyncio.create_task(self._watchdog_loop(ws), name="ws_watchdog"),
                    ]
                    if self.ping_payload is not None:
                        tasks.append(
                            asyncio.create_task(self._ping_loop(ws), name="ws_ping_loop")
                        )

                    done, pending = await asyncio.wait(
                        tasks, return_when=asyncio.FIRST_COMPLETED
                    )
                    for task in pending:
                        task.cancel()
                    await asyncio.gather(*pending, return_exceptions=True)

                    for task in done:
                        exc = task.exception()
                        if exc is not None:
                            raise exc

                    if not self._stop_event.is_set():
                        raise ConnectionError("WebSocket stream closed cleanly by peer (EOF)")

            except asyncio.CancelledError:
                break
            except Exception as exc:
                if self._stop_event.is_set():
                    break
                reason = f"{type(exc).__name__}: {exc}"
                logger.warning(
                    "[%s %s] Disconnected (%s). Scheduling reconnect...",
                    self.telemetry.exchange,
                    self.telemetry.symbol,
                    reason,
                )
                self.telemetry.mark_reconnecting(reason)
                delay = compute_backoff_with_full_jitter(
                    self._attempt, self.base_backoff_sec, self.max_backoff_sec
                )
                self._attempt += 1
                try:
                    await asyncio.wait_for(self._stop_event.wait(), timeout=delay)
                except asyncio.TimeoutError:
                    pass
            finally:
                self._ws = None

        self.telemetry.mark_disconnected("Client stopped")

    async def stop(self) -> None:
        self._stop_event.set()
        if self._ws is not None:
            await self._ws.close()

    async def _read_loop(self, ws: ClientConnection) -> None:
        async for raw_msg in ws:
            if self._stop_event.is_set():
                break
            self._handle_pong_timing(raw_msg)
            await self.on_message(raw_msg)

    async def _ping_loop(self, ws: ClientConnection) -> None:
        while not self._stop_event.is_set():
            await asyncio.sleep(self.ping_interval_sec)
            if self.ping_payload is not None:
                self._last_ping_sent_monotonic_ms = now_monotonic_ms()
                await ws.send(self.ping_payload)

    async def _watchdog_loop(self, ws: ClientConnection) -> None:
        while not self._stop_event.is_set():
            await asyncio.sleep(self.watchdog_interval_sec)
            if self.telemetry.is_stale:
                self.telemetry.mark_stale()
                raise TimeoutError(
                    f"Silent disconnect detected: feed_age_ms={self.telemetry.feed_age_ms} "
                    f"> threshold={self.telemetry.stale_threshold_ms}"
                )

    def _handle_pong_timing(self, raw_msg: str | bytes) -> None:
        if self._last_ping_sent_monotonic_ms is None:
            return
        try:
            text = raw_msg.decode("utf-8") if isinstance(raw_msg, bytes) else raw_msg
            data = json.loads(text)
            if isinstance(data, dict) and (
                data.get("op") == "pong" or data.get("ret_msg") == "pong"
            ):
                rtt = now_monotonic_ms() - self._last_ping_sent_monotonic_ms
                self.telemetry.record_rtt(rtt)
                self._last_ping_sent_monotonic_ms = None
        except Exception:
            pass