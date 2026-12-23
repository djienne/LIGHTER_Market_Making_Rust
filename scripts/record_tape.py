#!/usr/bin/env python3
"""Record public Lighter data for `lighter-mm --validate-fills` and `lighter-mm --grid ... --tape`.

    python scripts/record_tape.py tape.jsonl.gz 60        # minutes; market 1 = BTC
    zcat tape.jsonl.gz | lighter-mm --validate-fills

Every WebSocket message, plus the REST list of individual resting orders every 10 s (weight 300 of
the IP's request budget each). Needs `websockets`; no account."""
import asyncio, gzip, json, sys, time, urllib.request

import websockets

HOST = "mainnet.zklighter.elliot.ai"
path, minutes = sys.argv[1], float(sys.argv[2])
market = int(sys.argv[3]) if len(sys.argv) > 3 else 1
end = time.time() + 60 * minutes


def orders():
    url = f"https://{HOST}/api/v1/orderBookOrders?market_id={market}&limit=250"
    request = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    return urllib.request.urlopen(request, timeout=10).read().decode()


async def main():
    with gzip.open(path, "wt", compresslevel=3, encoding="utf-8", newline="\n") as f:
        def put(kind, raw):
            f.write(json.dumps({"k": kind, "t": round(time.time() * 1000), "m": raw}) + "\n")

        async def rest():
            while time.time() < end:
                try:
                    put("rest", await asyncio.to_thread(orders))
                    await asyncio.sleep(10)
                except Exception as e:
                    put("error", repr(e))
                    await asyncio.sleep(30)

        async def stream():
            while time.time() < end:
                try:
                    async with websockets.connect(f"wss://{HOST}/stream", max_size=None) as ws:
                        for channel in ("trade", "order_book", "ticker", "market_stats"):
                            await ws.send(json.dumps({"type": "subscribe", "channel": f"{channel}/{market}"}))
                        while time.time() < end:
                            raw = await asyncio.wait_for(ws.recv(), 15)
                            if json.loads(raw).get("type") == "ping":
                                await ws.send('{"type":"pong"}')
                            else:
                                put("ws", raw)
                except Exception as e:
                    put("disconnect", repr(e))
                    await asyncio.sleep(1)

        await asyncio.gather(rest(), stream())


asyncio.run(main())
