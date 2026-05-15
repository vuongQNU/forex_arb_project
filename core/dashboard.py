"""Console dashboard. Uses rich.live for a flicker-free refresh."""
import asyncio
from datetime import datetime, timezone

try:
    from rich.console import Console
    from rich.live import Live
    from rich.table import Table
    from rich.panel import Panel
    from rich.layout import Layout
    HAVE_RICH = True
except ImportError:
    HAVE_RICH = False


class Dashboard:
    def __init__(self, gap_engine, latency_engine, stats_engine, hz: float = 5.0):
        self.gap = gap_engine
        self.lat = latency_engine
        self.stats = stats_engine
        self.hz = hz
        self._stop = False

    async def run(self):
        if not HAVE_RICH:
            # fall back to plain text
            while not self._stop:
                await asyncio.sleep(1 / self.hz)
                self._print_plain()
            return
        console = Console()
        with Live(self._render(), refresh_per_second=self.hz, console=console, screen=False) as live:
            while not self._stop:
                live.update(self._render())
                await asyncio.sleep(1 / self.hz)

    def stop(self):
        self._stop = True

    def _render(self):
        layout = Layout()
        layout.split_column(
            Layout(self._brokers_panel(), name="brokers", size=10),
            Layout(self._gap_panel(), name="gap", size=8),
            Layout(self._stats_panel(), name="stats"),
        )
        return Panel(layout, title=f"Forex Latency Arbitrage — {datetime.now(timezone.utc).strftime('%H:%M:%S UTC')}")

    def _brokers_panel(self):
        view = self.gap.latest_snapshot_view()
        t = Table(show_header=True, header_style="bold cyan", expand=True)
        t.add_column("Broker"); t.add_column("Bid"); t.add_column("Ask")
        t.add_column("Spread (pts)"); t.add_column("Ticks")
        snap = self.stats.snapshot()
        for name, b in view["brokers"].items():
            n = snap["tick_count"].get(name, 0)
            t.add_row(name, f"{b['bid']:.2f}", f"{b['ask']:.2f}", f"{b['spread']:.0f}", str(n))
        return Panel(t, title="Brokers")

    def _gap_panel(self):
        view = self.gap.latest_snapshot_view()
        fast = view.get("fast") or "?"
        slow = view.get("slow") or "?"
        lat = view.get("latency_ms") or 0.0
        snap = self.stats.snapshot()
        gb = snap["gap_buy"]; gs = snap["gap_sell"]
        t = Table.grid(padding=(0, 2), expand=True)
        t.add_row(f"[bold]Fast Feed[/bold]: {fast}", f"[bold]Slow Feed[/bold]: {slow}", f"[bold]Latency[/bold]: {lat:.0f}ms")
        gb_mean = gb['mean']; gs_mean = gs['mean']
        gb_max = gb['max']; gs_max = gs['max']
        t.add_row(
            f"BUY  gap avg={gb_mean:+.0f}" if gb_mean is not None else "BUY  gap n/a",
            f"max={gb_max:+.0f}" if gb_max is not None else "max=?",
            f"SELL gap avg={gs_mean:+.0f}" if gs_mean is not None else "SELL gap n/a",
        )
        return Panel(t, title="Gap")

    def _stats_panel(self):
        snap = self.stats.snapshot()
        t = Table.grid(padding=(0, 2), expand=True)
        valid = snap["signal_count_valid"]; extreme = snap["signal_count_extreme"]
        t.add_row(f"Signals valid: [green]{valid}[/green]", f"Extreme rejected: [red]{extreme}[/red]")
        spreads = ", ".join(f"{b}: {s['mean']:.0f}" for b, s in snap["spread"].items() if s["mean"] is not None) or "n/a"
        t.add_row(f"Avg spreads: {spreads}", "")
        return Panel(t, title="Stats")

    def _print_plain(self):
        view = self.gap.latest_snapshot_view()
        print(f"[{datetime.now(timezone.utc).strftime('%H:%M:%S')}] "
              f"fast={view.get('fast')} slow={view.get('slow')} lat={view.get('latency_ms',0):.0f}ms "
              f"brokers={view['brokers']}", flush=True)
