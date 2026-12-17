from __future__ import annotations

import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


class ConnectionState(str, Enum):
    DISCONNECTED = "DISCONNECTED"
    CONNECTING = "CONNECTING"
    CONNECTED = "CONNECTED"
    STALE = "STALE"
    RECONNECTING = "RECONNECTING"


def normalize_exchange_ts_ms(exch_ts: Optional[int | float]) -> Optional[float]:
    """
    Timestamp Unit Guard:
    Protects against exchanges sending Unix timestamps in seconds instead of milliseconds.
    """
    if exch_ts is None:
        return None
    ts = float(exch_ts)
    if ts < 1_000_000_000_000:
        ts *= 1000.0
    return ts


def now_utc_ms() -> float:
    """Wall-clock UTC time in milliseconds (for comparing against exchange timestamps)."""
    return time.time() * 1000.0


def now_monotonic_ms() -> float:
    """Monotonic clock in milliseconds (for measuring local RTT and durations)."""
    return time.monotonic() * 1000.0


@dataclass
class StreamTelemetry:
    """Health passport of a market data stream."""

    exchange: str
    symbol: str
    stale_threshold_ms: float = 2000.0

    state: ConnectionState = ConnectionState.DISCONNECTED
    is_synchronized: bool = False

    last_exchange_ts_ms: Optional[float] = None
    last_received_monotonic_ms: Optional[float] = None
    last_received_utc_ms: Optional[float] = None

    ping_rtt_ms: Optional[float] = None
    sequence_gaps: int = 0
    reconnect_count: int = 0
    stale_events: int = 0
    last_disconnect_reason: Optional[str] = None

    connected_since_monotonic_ms: Optional[float] = None
    _rtt_samples: list[float] = field(default_factory=list, repr=False)

    def record_message(self, exch_ts: Optional[int | float] = None) -> None:
        self.last_received_monotonic_ms = now_monotonic_ms()
        self.last_received_utc_ms = now_utc_ms()
        if exch_ts is not None:
            self.last_exchange_ts_ms = normalize_exchange_ts_ms(exch_ts)
        if self.state == ConnectionState.STALE:
            self.state = ConnectionState.CONNECTED

    def record_rtt(self, rtt_ms: float) -> None:
        self.ping_rtt_ms = round(rtt_ms, 3)
        self._rtt_samples.append(rtt_ms)
        if len(self._rtt_samples) > 1000:
            self._rtt_samples.pop(0)

    def record_sequence_gap(self) -> None:
        self.sequence_gaps += 1
        self.is_synchronized = False

    def mark_connected(self) -> None:
        self.state = ConnectionState.CONNECTED
        self.connected_since_monotonic_ms = now_monotonic_ms()

    def mark_reconnecting(self, reason: str) -> None:
        self.state = ConnectionState.RECONNECTING
        self.is_synchronized = False
        self.reconnect_count += 1
        self.last_disconnect_reason = reason
        self.connected_since_monotonic_ms = None

    def mark_disconnected(self, reason: Optional[str] = None) -> None:
        self.state = ConnectionState.DISCONNECTED
        self.is_synchronized = False
        if reason:
            self.last_disconnect_reason = reason
        self.connected_since_monotonic_ms = None

    def mark_stale(self) -> None:
        if self.state != ConnectionState.STALE:
            self.state = ConnectionState.STALE
            self.stale_events += 1

    @property
    def feed_age_ms(self) -> Optional[float]:
        if self.last_received_monotonic_ms is None:
            return None
        return round(now_monotonic_ms() - self.last_received_monotonic_ms, 3)

    @property
    def is_stale(self) -> bool:
        age = self.feed_age_ms
        if age is None:
            return True
        return age > self.stale_threshold_ms

    def is_data_trustworthy(self) -> bool:
        return (
            self.state == ConnectionState.CONNECTED
            and self.is_synchronized
            and not self.is_stale
        )

    def snapshot(self) -> dict:
        return {
            "exchange": self.exchange,
            "symbol": self.symbol,
            "state": self.state.value,
            "is_synchronized": self.is_synchronized,
            "is_data_trustworthy": self.is_data_trustworthy(),
            "feed_age_ms": self.feed_age_ms,
            "ping_rtt_ms": self.ping_rtt_ms,
            "sequence_gaps": self.sequence_gaps,
            "reconnect_count": self.reconnect_count,
            "stale_events": self.stale_events,
            "last_disconnect_reason": self.last_disconnect_reason,
        }