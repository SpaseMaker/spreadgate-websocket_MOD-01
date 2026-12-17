from __future__ import annotations

import asyncio
import json
import time

import httpx
import websockets

from spreadgate_guard.adapters.bybit import BybitSpotAdapter


async def run_demo() -> None:
    print("=== SpreadGate MOD-01: Chaos & Self-Healing Telemetry Demo ===\n")

    def rest_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "retCode": 0,
                "retMsg": "OK",
                "result": {
                    "s": "BTCUSDT",
                    "b": [["95005.0", "2.4"], ["95004.0", "5.0"]],
                    "a": [["95006.0", "1.8"], ["95007.0", "4.1"]],
                    "ts": int(time.time() * 1000),
                    "u": 500,
                    "seq": 500,
                },
                "time": int(time.time() * 1000),
            },
        )

    mock_http = httpx.AsyncClient(transport=httpx.MockTransport(rest_handler))

    conn_count = 0

    async def ws_handler(ws):
        nonlocal conn_count
        conn_count += 1
        current_conn = conn_count

        sub = json.loads(await ws.recv())
        await ws.send(json.dumps({"op": "subscribe", "success": True, "args": sub.get("args")}))

        if current_conn == 1:
            await ws.send(json.dumps({
                "topic": "orderbook.50.BTCUSDT",
                "type": "snapshot",
                "ts": int(time.time() * 1000),
                "data": {"s": "BTCUSDT", "b": [["95000.0", "1.0"]], "a": [["95001.0", "1.2"]], "u": 100, "seq": 100},
            }))
            await asyncio.sleep(0.2)
            await ws.send(json.dumps({
                "topic": "orderbook.50.BTCUSDT",
                "type": "delta",
                "ts": int(time.time() * 1000),
                "data": {"s": "BTCUSDT", "b": [["95000.5", "1.5"]], "a": [], "u": 101, "seq": 101},
            }))
            # Fault 1: SILENT DISCONNECT
            await asyncio.sleep(5.0)
        else:
            await ws.send(json.dumps({
                "topic": "orderbook.50.BTCUSDT",
                "type": "snapshot",
                "ts": int(time.time() * 1000),
                "data": {"s": "BTCUSDT", "b": [["95002.0", "1.0"]], "a": [["95003.0", "1.0"]], "u": 200, "seq": 200},
            }))
            await asyncio.sleep(0.2)
            # Fault 2: Out-of-order Sequence Gap (150 < 200) -> REST recovery (seq=500)
            await ws.send(json.dumps({
                "topic": "orderbook.50.BTCUSDT",
                "type": "delta",
                "ts": int(time.time() * 1000),
                "data": {"s": "BTCUSDT", "b": [["95002.5", "1.0"]], "a": [], "u": 201, "seq": 150},
            }))
            await asyncio.sleep(0.25)
            # Verification step: Next valid delta (seq=501) applied cleanly on top of REST snapshot
            await ws.send(json.dumps({
                "topic": "orderbook.50.BTCUSDT",
                "type": "delta",
                "ts": int(time.time() * 1000),
                "data": {"s": "BTCUSDT", "b": [["95005.5", "3.0"]], "a": [], "u": 501, "seq": 501},
            }))
            await asyncio.sleep(5.0)

    server = await websockets.serve(ws_handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]

    adapter = BybitSpotAdapter(
        symbol="BTCUSDT",
        depth=50,
        ws_url=f"ws://127.0.0.1:{port}",
        stale_threshold_ms=400.0,
        http_client=mock_http,
    )
    adapter.client.watchdog_interval_sec = 0.05
    adapter.client.base_backoff_sec = 0.05
    adapter.client.max_backoff_sec = 0.1

    task = asyncio.create_task(adapter.start())

    try:
        for step in range(1, 15):
            await asyncio.sleep(0.15)
            snap = adapter.telemetry.snapshot()
            bb = adapter.orderbook.best_bid
            ba = adapter.orderbook.best_ask
            print(
                f"[t={step*0.15:4.2f}s] state={snap['state']:<12} | "
                f"trustworthy={str(snap['is_data_trustworthy']):<5} | "
                f"age={str(snap['feed_age_ms']):>6}ms | "
                f"seq={str(adapter.orderbook.last_seq):>4} | "
                f"bid={bb[0] if bb else 'None'} | ask={ba[0] if ba else 'None'} | "
                f"reconn={snap['reconnect_count']} | rest_ok={adapter.successful_recoveries}"
            )
    finally:
        await adapter.stop()
        await asyncio.wait_for(task, timeout=2.0)
        server.close()
        await server.wait_closed()
        await mock_http.aclose()


if __name__ == "__main__":
    asyncio.run(run_demo())