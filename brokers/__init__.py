"""Broker subprocess entry-point resolver.

The main process imports `get_broker_runner` here. The broker subprocess imports
the concrete broker module (which imports MetaTrader5, which is Windows-only).
"""


def get_broker_runner(kind: str):
    """Return the subprocess entrypoint function for the broker kind.
    Signature: runner(broker_cfg, out_queue, cmd_queue)
    """
    if kind == "mt5":
        from brokers.mt5_broker import run_mt5_broker
        return run_mt5_broker
    if kind == "mock":
        from brokers.mock_broker import run_mock_broker
        return run_mock_broker
    raise ValueError(f"unknown broker kind: {kind}")
