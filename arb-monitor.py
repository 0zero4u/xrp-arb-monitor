import asyncio
import websockets
import json
import time
from datetime import datetime
from collections import deque

# State
binance_price = None
delta_price = None
signal_active = False
msg_count = {"binance": 0, "delta": 0}
signal_count = 0

# Config
BASELINE_WINDOW = 120  # 2 minutes rolling average
THRESHOLD = 0.0007     # 0.07% above baseline
FEE = 0.0005           # 0.05% round trip

# Rolling baseline storage
divergence_history = deque()

print("=" * 60)
print("XRP ARBITRAGE MONITOR")
print("Binance Futures (fast) vs Delta Exchange (slow)")
print(f"Baseline: {BASELINE_WINDOW}s rolling | Threshold: {THRESHOLD*100}%")
print("=" * 60 + "\n")


def get_baseline():
    """Calculate rolling average divergence."""
    now = time.time()
    cutoff = now - BASELINE_WINDOW

    # Remove old entries
    while divergence_history and divergence_history[0][0] < cutoff:
        divergence_history.popleft()

    # Need minimum data points
    if len(divergence_history) < 10:
        return None

    return sum(d for _, d in divergence_history) / len(divergence_history)


async def binance_stream():
    """Fast price feed from Binance Futures."""
    global binance_price
    url = "wss://fstream.binance.com/ws/xrpusdt@trade"

    try:
        async with websockets.connect(url, ping_interval=20) as ws:
            async for msg in ws:
                data = json.loads(msg)
                binance_price = float(data["p"])
                msg_count["binance"] += 1
                await check_signal()
    except Exception as e:
        print(f"[Binance] Connection error: {e}")


async def delta_stream():
    """Slow price feed from Delta Exchange."""
    global delta_price
    url = "wss://public-socket.india.delta.exchange"

    try:
        async with websockets.connect(url, ping_interval=20) as ws:
            # Subscribe to XRPUSD trades
            await ws.send(json.dumps({
                "type": "subscribe",
                "payload": {
                    "channels": [{"name": "trades", "symbols": ["XRPUSD"]}]
                }
            }))

            async for msg in ws:
                data = json.loads(msg)
                if data.get("type") == "trades" and data.get("sy") == "XRPUSD":
                    delta_price = float(data["p"])
                    msg_count["delta"] += 1
                    await check_signal()
    except Exception as e:
        print(f"[Delta] Connection error: {e}")


async def check_signal():
    """Check for arbitrage signal."""
    global signal_active, signal_count

    if binance_price is None or delta_price is None or binance_price == 0:
        return

    # Calculate current divergence
    divergence = abs(binance_price - delta_price) / binance_price
    divergence_history.append((time.time(), divergence))

    # Get baseline
    baseline = get_baseline()
    if baseline is None:
        return  # Still warming up

    # Check threshold
    current_above = divergence - baseline
    above_threshold = current_above >= THRESHOLD

    # Edge-triggered signal
    if above_threshold and not signal_active:
        signal_count += 1
        side = "BUY" if binance_price > delta_price else "SELL"
        profit = (divergence - FEE) * 100
        ts = datetime.now().strftime("%H:%M:%S.%f")[:-3]

        print(f"\n{'='*60}")
        print(f"[{ts}] SIGNAL #{signal_count}: {side} on Delta @ {delta_price}")
        print(f"  Binance: {binance_price} | Delta: {delta_price}")
        print(f"  Divergence: {divergence*100:.4f}% | Baseline: {baseline*100:.4f}%")
        print(f"  Above baseline: {current_above*100:.4f}% | Profit: {profit:.4f}%")
        print(f"{'='*60}\n")

        signal_active = True

    elif not above_threshold and signal_active:
        signal_active = False  # Reset when back to normal


async def run_monitor():
    """Main monitor loop."""
    print("Starting streams... (Ctrl+C to stop)\n")

    tasks = [
        asyncio.create_task(binance_stream()),
        asyncio.create_task(delta_stream())
    ]

    # Status updates every 60s
    start = time.time()
    while True:
        await asyncio.sleep(60)
        elapsed = time.time() - start
        baseline = get_baseline()
        b = f"{baseline*100:.4f}%" if baseline else "warming up"
        print(f"[{elapsed:.0f}s] Binance: {msg_count['binance']} | Delta: {msg_count['delta']} | Baseline: {b} | Signals: {signal_count}")


if __name__ == "__main__":
    try:
        asyncio.run(run_monitor())
    except KeyboardInterrupt:
        print("\n\nShutting down...")
        print(f"Total: Binance={msg_count['binance']} Delta={msg_count['delta']} Signals={signal_count}")
