"""
Configuration. All tunables live here so the rest of the code is free of magic numbers.

For secrets (broker passwords, Telegram token), put them in `.env` next to this file.
The values below are sane defaults for a research/data-collection run on XAUUSD.
"""
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import List

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass  # python-dotenv is optional; values still readable from os.environ

BASE_DIR = Path(__file__).resolve().parent


@dataclass
class BrokerConfig:
    name: str                       # display name, e.g. "BrokerA"
    kind: str                       # "mt5" or "mock"
    terminal_path: str = ""
    login: int = 0
    password: str = ""
    server: str = ""
    symbol: str = "XAUUSD"
    magic: int = 990090             # set by load_config from ArbitrageConfig
    slippage_order_pts: int = 15    # set by load_config from ArbitrageConfig


@dataclass
class CostConfig:
    commission_points: float = 0.0  # per-side commission in points
    slippage_points: float = 5.0    # expected adverse fill, tune from data


@dataclass
class SafetyConfig:
    latency_risk_points: float = 10.0     # buffer for execution latency
    volatility_risk_points: float = 8.0   # buffer for short-term volatility
    extreme_gap_points: float = 300.0     # MaxGap = TotalCost + Safety + this


@dataclass
class ArbitrageConfig:
    """Strategy parameters mirroring v9.mq5."""
    enabled: bool = False               # ENABLE_EXECUTION must also be True
    lot_size: float = 0.01
    magic: int = 990090
    slippage_order_pts: int = 15        # MT5 order deviation

    # Cost model
    commission_usd_per_leg: float = 0.0
    slippage_pts: float = 10.0          # estimated adverse fill per leg
    safety_buffer_pts: float = 10.0

    # Entry
    entry_threshold_pts: float = 30.0   # edge must exceed cost + this tang lenh 50 - 70 de tu lam moi tot hon
    max_edge_pts: float = 400.0         # reject spikes above this

    # Exit
    target_profit_usd: float = 0.30     # close when total profit >= this
    edge_converge_pts: float = 5.0      # edge collapsed to this → consider closing
    close_on_convergence: bool = True
    require_profit_on_conv: bool = True  # convergence close only when profit >= 0

    # Safety timing
    cooldown_ms: int = 1000             # wait after a close before next entry
    peer_timeout_ms: int = 2000         # mark broker data stale after this
    grace_period_ms: int = 2500         # hold open even if peer disappears for this long


@dataclass
class TelegramConfig:
    token: str = ""
    chat_id: int = 0
    feed_report_interval_sec: int = 300   # how often to send feed-speed reports
    signal_cooldown_sec: float = 5.0      # don't spam same-direction signals


@dataclass
class Config:
    symbol: str = "XAUUSD"
    brokers: List[BrokerConfig] = field(default_factory=list)
    cost: CostConfig = field(default_factory=CostConfig)
    safety: SafetyConfig = field(default_factory=SafetyConfig)
    telegram: TelegramConfig = field(default_factory=TelegramConfig)
    arb: ArbitrageConfig = field(default_factory=ArbitrageConfig)

    db_path: str = str(BASE_DIR / "data" / "arbitrage.sqlite")
    data_dir: str = str(BASE_DIR / "data")
    log_dir: str = str(BASE_DIR / "logs")

    # Performance / sizes
    tick_queue_max: int = 200_000
    rolling_window: int = 10_000
    dashboard_hz: float = 5.0

    # Runtime
    enable_execution: bool = False


def load_config() -> Config:
    cfg = Config()
    cfg.symbol = os.getenv("SYMBOL", cfg.symbol)

    cfg.brokers = [
        BrokerConfig(
            name=os.getenv("BROKER_A_NAME", "BrokerA"),
            kind=os.getenv("BROKER_A_KIND", "mt5"),
            terminal_path=os.getenv("BROKER_A_TERMINAL", ""),
            login=int(os.getenv("BROKER_A_LOGIN", "0") or 0),
            password=os.getenv("BROKER_A_PASSWORD", ""),
            server=os.getenv("BROKER_A_SERVER", ""),
            symbol=os.getenv("BROKER_A_SYMBOL", cfg.symbol),
        ),
        BrokerConfig(
            name=os.getenv("BROKER_B_NAME", "BrokerB"),
            kind=os.getenv("BROKER_B_KIND", "mt5"),
            terminal_path=os.getenv("BROKER_B_TERMINAL", ""),
            login=int(os.getenv("BROKER_B_LOGIN", "0") or 0),
            password=os.getenv("BROKER_B_PASSWORD", ""),
            server=os.getenv("BROKER_B_SERVER", ""),
            symbol=os.getenv("BROKER_B_SYMBOL", cfg.symbol),
        ),
    ]

    cfg.cost.commission_points = float(os.getenv("COMMISSION_POINTS", cfg.cost.commission_points))
    cfg.cost.slippage_points = float(os.getenv("SLIPPAGE_POINTS", cfg.cost.slippage_points))
    cfg.safety.latency_risk_points = float(os.getenv("LATENCY_RISK_POINTS", cfg.safety.latency_risk_points))
    cfg.safety.volatility_risk_points = float(os.getenv("VOLATILITY_RISK_POINTS", cfg.safety.volatility_risk_points))
    cfg.safety.extreme_gap_points = float(os.getenv("EXTREME_GAP_POINTS", cfg.safety.extreme_gap_points))

    cfg.telegram.token = os.getenv("TELEGRAM_BOT_TOKEN", "")
    cfg.telegram.chat_id = int(os.getenv("TELEGRAM_CHAT_ID", "0") or 0)
    cfg.telegram.feed_report_interval_sec = int(os.getenv("FEED_REPORT_INTERVAL", cfg.telegram.feed_report_interval_sec))
    cfg.telegram.signal_cooldown_sec = float(os.getenv("SIGNAL_COOLDOWN_SEC", cfg.telegram.signal_cooldown_sec))

    cfg.enable_execution = os.getenv("ENABLE_EXECUTION", "false").lower() in ("1", "true", "yes")

    cfg.arb.enabled = cfg.enable_execution
    cfg.arb.lot_size = float(os.getenv("ARB_LOT_SIZE", cfg.arb.lot_size))
    cfg.arb.magic = int(os.getenv("ARB_MAGIC", cfg.arb.magic))
    cfg.arb.slippage_order_pts = int(os.getenv("ARB_SLIPPAGE_ORDER_PTS", cfg.arb.slippage_order_pts))
    cfg.arb.commission_usd_per_leg = float(os.getenv("ARB_COMMISSION_USD_LEG", cfg.arb.commission_usd_per_leg))
    cfg.arb.slippage_pts = float(os.getenv("ARB_SLIPPAGE_PTS", cfg.arb.slippage_pts))
    cfg.arb.safety_buffer_pts = float(os.getenv("ARB_SAFETY_BUFFER_PTS", cfg.arb.safety_buffer_pts))
    cfg.arb.entry_threshold_pts = float(os.getenv("ARB_ENTRY_THRESHOLD_PTS", cfg.arb.entry_threshold_pts))
    cfg.arb.max_edge_pts = float(os.getenv("ARB_MAX_EDGE_PTS", cfg.arb.max_edge_pts))
    cfg.arb.target_profit_usd = float(os.getenv("ARB_TARGET_PROFIT_USD", cfg.arb.target_profit_usd))
    cfg.arb.edge_converge_pts = float(os.getenv("ARB_EDGE_CONVERGE_PTS", cfg.arb.edge_converge_pts))
    cfg.arb.close_on_convergence = os.getenv("ARB_CLOSE_ON_CONVERGENCE", "true").lower() in ("1", "true", "yes")
    cfg.arb.require_profit_on_conv = os.getenv("ARB_REQUIRE_PROFIT_ON_CONV", "true").lower() in ("1", "true", "yes")
    cfg.arb.cooldown_ms = int(os.getenv("ARB_COOLDOWN_MS", cfg.arb.cooldown_ms))

    # Propagate magic + slippage to each broker so subprocess knows them
    for b in cfg.brokers:
        b.magic = cfg.arb.magic
        b.slippage_order_pts = cfg.arb.slippage_order_pts

    return cfg
