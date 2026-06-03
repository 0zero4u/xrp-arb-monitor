# XRP Arbitrage Monitor

Real-time latency arbitrage signal monitor for XRP/USD between Binance Futures (fast) and Delta Exchange (slow).

## How It Works

```
Binance WS (fast) ──┐
                     ├──→ Signal Engine ──→ Signal when divergence > baseline + threshold
Delta WS (slow)  ───┘
```

- **Baseline**: 120-second rolling average of price divergence (auto-calibrates)
- **Threshold**: Fixed % above baseline (default 0.07%)
- **Signal**: Fires when divergence exceeds baseline + threshold

## Setup

```bash
pip install websockets
python arb-monitor.py
```

## Configuration

| Parameter | Default | Description |
|-----------|---------|-------------|
| `BASELINE_WINDOW` | 120s | Rolling average window |
| `THRESHOLD` | 0.0007 (0.07%) | Divergence above baseline to trigger |
| `FEE` | 0.0005 (0.05%) | Round-trip trading fee |

## Example Output

```
SIGNAL #1: SELL @ 1.2172
  Binance: 1.2156 | Delta: 1.2172
  Divergence: 0.1316% | Baseline: 0.0611%
  Above baseline: 0.0705% | Profit: 0.0816%
```

## Stats (5-min test)

| Source | Rate |
|--------|------|
| Binance | ~1200/min |
| Delta | ~20/min |
| Signals | 4 in 5 min |
