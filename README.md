# Forex Latency Arbitrage Bot

Real-time tick collector for two Forex brokers (default symbol XAUUSD), with feed-speed
classification, gap detection, Telegram alerts, and dual storage (SQLite + CSV).

**Status by default: data collection / signal phase.** Order execution is wired in but
disabled via `ENABLE_EXECUTION=false`. Keep it that way until you've reviewed at least a
few days of `data/gaps/*.csv` and confirmed your strategy is viable.

## Requirements

- **Windows** (recommended for live use) — the `MetaTrader5` Python package only works
  on Windows. Use a low-latency VPS near your brokers' data centers in production.
- Python 3.10+
- Two MetaTrader 5 terminal installations, one per broker (each in its own directory)
- A Telegram bot token + chat id (BotFather → `/newbot`)

For local development on macOS/Linux, set both brokers' `KIND=mock` to use the built-in
mock feed.

## Install

```bash
python -m venv .venv
.venv\Scripts\activate           # Windows
# source .venv/bin/activate      # Linux/macOS
pip install -r requirements.txt
cp .env.example .env
# edit .env with your broker logins and Telegram token
```

## MT5 setup (per broker terminal)

1. Install each broker's MT5 terminal in its own directory (e.g.
   `C:\MT5_BrokerA\`, `C:\MT5_BrokerB\`).
2. In each terminal: Tools → Options → Expert Advisors:
   - ☑ Allow algorithmic trading
   - ☑ Allow DLL imports
3. Log in to your account and verify the symbol (`XAUUSD`, `XAUUSDm`, etc.) shows in
   Market Watch. If not, right-click → Show All.
4. Note the exact terminal64.exe path and the exact symbol name. Put them in `.env`.
5. **Leave both terminals running** while the bot is running.

## Telegram setup

1. In Telegram, message `@BotFather`, send `/newbot`, follow the prompts. Save the token.
2. Message your new bot anything (so it can DM you back).
3. Visit `https://api.telegram.org/bot8409082193:AAGdXZZOaJRu4cgpeg541pM3iuUga6eDMLw/getUpdates`, find `chat.id`. Put both
   values into `.env`.

If you want alerts in a group, add the bot to the group and use the group's negative
chat id.

## Run

```bash
python main.py
```

The bot prints a console dashboard, sends Telegram alerts, and writes:

- `logs/system.log` — lifecycle
- `logs/error.log` — warnings and errors
- `logs/gap.log` — every gap evaluated (VALID, INVALID, EXTREME)
- `logs/trade.log` — order activity (execution phase only)
- `data/arbitrage.sqlite` — queryable history
- `data/ticks/`, `data/gaps/`, `data/latency/`, `data/trades/` — daily CSV files

Stop cleanly with Ctrl-C. Shutdown flushes buffers and takes ~2s.

## Tuning

Open `data/gaps/gaps-YYYYMMDD.csv` in pandas/Excel and look at:

- Distribution of `gap_buy` and `gap_sell` over the day
- How often `status == VALID_*` vs `INVALID`
- Median spread per broker

Then tune `.env`:

- `SLIPPAGE_POINTS` — if real fills (when you enable execution) show worse slippage than this, raise it
- `LATENCY_RISK_POINTS` — set to `avg_execution_ms * volatility_per_ms` (compute from data)
- `EXTREME_GAP_POINTS` — gaps above MinGap + this are flagged as stale/news and ignored
- `SIGNAL_COOLDOWN_SEC` — how long between same-direction Telegram alerts

## Architecture in 30 seconds

Each broker runs in its own subprocess (MT5's Python connection is process-local).
Subprocesses push ticks onto a `multiprocessing.Queue`. The main process runs an
asyncio loop with one task per concern: tick router, gap engine, latency engine,
signal dispatcher, Telegram sender, SQLite writer, CSV writer, dashboard. Everything
storage-related is batched and runs off the hot path.

To add a third broker: append another `BrokerConfig` to the list in `config.py`
(and an env block in `.env`). The pipeline doesn't care.

To add a FIX broker: write `brokers/fix_broker.py` implementing the `BaseBroker`
interface (see `brokers/base_broker.py`) and register it in `brokers/__init__.py`.

## Going live (execution phase)

Before flipping `ENABLE_EXECUTION=true`:

- [ ] At least 3 days of data collected and reviewed
- [ ] `data/gaps/` shows realistic, frequent VALID signals (not just news spikes)
- [ ] Feed classification is stable (one broker consistently faster, not flipping)
- [ ] Average feed delay < your target execution latency
- [ ] You've added position sizing and a daily-loss kill switch (not included in this
  template — see `core/signal_engine.py` for where to plug it in)
- [ ] Tested on a demo account first

Latency arbitrage strategies that look great on paper often lose money in practice
because the slow broker fills you at the *new* price, not the stale one. Execution
slippage is the silent killer. Be paranoid.
