from __future__ import annotations

from decimal import Decimal
from typing import Iterable, Optional


class CrossedBookError(Exception):
    """Raised when best_bid >= best_ask, indicating corrupted orderbook state."""


class LocalOrderBook:
    """
    Deterministic L2 Local OrderBook using strict Decimal precision
    and built-in Crossed Book Guard.
    """

    def __init__(self, symbol: str, depth: int = 50) -> None:
        self.symbol = symbol
        self.depth = depth
        self._bids: dict[Decimal, Decimal] = {}
        self._asks: dict[Decimal, Decimal] = {}
        self.last_seq: Optional[int] = None
        self.is_synchronized: bool = False

    def clear(self) -> None:
        self._bids.clear()
        self._asks.clear()
        self.last_seq = None
        self.is_synchronized = False

    def apply_snapshot(
        self,
        bids: Iterable[tuple[str | Decimal, str | Decimal]],
        asks: Iterable[tuple[str | Decimal, str | Decimal]],
        seq: Optional[int] = None,
    ) -> None:
        self._bids.clear()
        self._asks.clear()

        for price_raw, qty_raw in bids:
            price = Decimal(str(price_raw))
            qty = Decimal(str(qty_raw))
            if qty > 0:
                self._bids[price] = qty

        for price_raw, qty_raw in asks:
            price = Decimal(str(price_raw))
            qty = Decimal(str(qty_raw))
            if qty > 0:
                self._asks[price] = qty

        self._trim()
        self.last_seq = seq
        self.validate_integrity()
        self.is_synchronized = True

    def apply_delta(
        self,
        bids: Iterable[tuple[str | Decimal, str | Decimal]],
        asks: Iterable[tuple[str | Decimal, str | Decimal]],
        seq: Optional[int] = None,
    ) -> None:
        if not self.is_synchronized:
            raise RuntimeError("Cannot apply delta to an unsynchronized orderbook.")

        for price_raw, qty_raw in bids:
            price = Decimal(str(price_raw))
            qty = Decimal(str(qty_raw))
            if qty == 0:
                self._bids.pop(price, None)
            elif qty > 0:
                self._bids[price] = qty

        for price_raw, qty_raw in asks:
            price = Decimal(str(price_raw))
            qty = Decimal(str(qty_raw))
            if qty == 0:
                self._asks.pop(price, None)
            elif qty > 0:
                self._asks[price] = qty

        self._trim()
        if seq is not None:
            self.last_seq = seq
        self.validate_integrity()

    def validate_integrity(self) -> None:
        best_bid = self.best_bid
        best_ask = self.best_ask
        if best_bid is not None and best_ask is not None:
            if best_bid[0] >= best_ask[0]:
                self.is_synchronized = False
                raise CrossedBookError(
                    f"Crossed book detected for {self.symbol}: "
                    f"best_bid={best_bid[0]} >= best_ask={best_ask[0]}"
                )

    def _trim(self) -> None:
        if len(self._bids) > self.depth:
            sorted_bid_prices = sorted(self._bids.keys(), reverse=True)[: self.depth]
            self._bids = {p: self._bids[p] for p in sorted_bid_prices}
        if len(self._asks) > self.depth:
            sorted_ask_prices = sorted(self._asks.keys())[: self.depth]
            self._asks = {p: self._asks[p] for p in sorted_ask_prices}

    @property
    def bids(self) -> list[tuple[Decimal, Decimal]]:
        return sorted(self._bids.items(), key=lambda x: x[0], reverse=True)

    @property
    def asks(self) -> list[tuple[Decimal, Decimal]]:
        return sorted(self._asks.items(), key=lambda x: x[0])

    @property
    def best_bid(self) -> Optional[tuple[Decimal, Decimal]]:
        if not self._bids:
            return None
        price = max(self._bids.keys())
        return (price, self._bids[price])

    @property
    def best_ask(self) -> Optional[tuple[Decimal, Decimal]]:
        if not self._asks:
            return None
        price = min(self._asks.keys())
        return (price, self._asks[price])

    @property
    def spread(self) -> Optional[Decimal]:
        bb = self.best_bid
        ba = self.best_ask
        if bb is None or ba is None:
            return None
        return ba[0] - bb[0]