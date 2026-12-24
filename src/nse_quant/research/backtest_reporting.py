from __future__ import annotations

import logging
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pandas as pd
import quantstats as qs

from nse_quant.core.settings import get_settings
from nse_quant.data_platform.json_codec import dumps_str, loads
from nse_quant.ops.notifier import Notifier

logger = logging.getLogger(__name__)


def load_walk_forward_equity(
    *,
    run_id: str,
    backtest_dir: Path | str,
) -> pd.Series:
    backtest_dir = Path(backtest_dir)
    pattern = f"{run_id}_fold*_test"
    fold_dirs = sorted(backtest_dir.glob(pattern))

    if not fold_dirs:
        raise FileNotFoundError(f"No walk-forward fold directories found for {run_id!r} in {backtest_dir}")

    frames = []
    for fold_dir in fold_dirs:
        equity_path = fold_dir / "equity_curve.csv"
        if not equity_path.exists():
            raise FileNotFoundError(f"Missing equity curve: {equity_path}")

        frame = pd.read_csv(equity_path)
        frame["fold_dir"] = fold_dir.name
        frames.append(frame)

    equity = pd.concat(frames, ignore_index=True)

    timestamp_column = next(
        (column for column in ("timestamp", "ts", "date", "datetime") if column in equity.columns),
        None,
    )
    if timestamp_column is None:
        raise ValueError(f"No timestamp column found in equity curve for {run_id!r}")

    equity_column = next(
        (column for column in ("equity", "equity_value", "portfolio_value", "nav") if column in equity.columns),
        None,
    )
    if equity_column is None:
        raise ValueError(f"No equity column found in equity curve for {run_id!r}")

    equity[timestamp_column] = pd.to_datetime(equity[timestamp_column])

    equity_series = (
        equity[[timestamp_column, equity_column]]
        .sort_values(timestamp_column)
        .drop_duplicates(subset=[timestamp_column], keep="last")
        .set_index(timestamp_column)[equity_column]
        .astype(float)
        .sort_index()
    )

    return equity_series


def equity_to_returns(equity: pd.Series) -> pd.Series:
    returns = equity.pct_change().fillna(0.0)
    return returns.iloc[1:] if len(returns) > 1 else returns


def load_walk_forward_trade_stats(
    *,
    run_id: str,
    backtest_dir: Path | str,
) -> pd.DataFrame | None:
    backtest_dir = Path(backtest_dir)
    fold_dirs = sorted(backtest_dir.glob(f"{run_id}_fold*_test"))
    trade_frames = []

    for fold_dir in fold_dirs:
        trades_path = fold_dir / "trades.csv"
        if not trades_path.exists():
            continue

        if trades_path.stat().st_size == 0:
            logger.warning("Skipping empty trades file: %s", trades_path)
            continue

        try:
            frame = pd.read_csv(trades_path)
        except pd.errors.EmptyDataError:
            logger.warning("Skipping empty trades file: %s", trades_path)
            continue

        if frame.empty:
            logger.warning("Skipping trades file with no rows: %s", trades_path)
            continue

        frame["fold_dir"] = fold_dir.name
        trade_frames.append(frame)

    if not trade_frames:
        return None

    return pd.concat(trade_frames, ignore_index=True)


def calculate_summary(
    equity: pd.Series,
    returns: pd.Series,
    trade_stats: pd.DataFrame | None,
    risk_free_rate: float,
) -> dict[str, float | int | str | None]:
    if equity.empty:
        raise ValueError("Equity series is empty")

    start_equity = float(equity.iloc[0])
    end_equity = float(equity.iloc[-1])

    elapsed_years = max(
        (equity.index[-1] - equity.index[0]).total_seconds() / (365.25 * 24 * 60 * 60),
        1.0 / (365.25 * 24 * 60 * 60),
    )

    total_return: float | None = None
    cagr: float | None = None
    if start_equity > 0:
        ratio = end_equity / start_equity
        total_return = float(ratio - 1.0)
        if ratio > 0:
            cagr = float(ratio ** (1 / elapsed_years) - 1.0)

    def metric(func: Any, default: float | None = None) -> float | None:
        try:
            value = func()
            if pd.isna(value):
                return default
            return float(value)
        except (ValueError, TypeError, ZeroDivisionError):
            return default

    trade_summary: dict[str, float | int | None]
    if trade_stats is None or trade_stats.empty:
        trade_summary = {
            "trade_count": 0,
            "win_rate": None,
            "profit_factor": None,
        }
    else:
        pnl_column = next(
            (column for column in ("realized_pnl", "pnl", "net_pnl") if column in trade_stats.columns),
            None,
        )

        if pnl_column is None:
            trade_summary = {
                "trade_count": int(len(trade_stats)),
                "win_rate": None,
                "profit_factor": None,
            }
        else:
            pnl = pd.to_numeric(trade_stats[pnl_column], errors="coerce").dropna()
            wins = pnl[pnl > 0]
            losses = pnl[pnl < 0]

            trade_summary = {
                "trade_count": int(len(pnl)),
                "win_rate": float(len(wins) / len(pnl)) if len(pnl) else None,
                "profit_factor": (
                    float(wins.sum() / abs(losses.sum())) if not losses.empty and losses.sum() != 0 else None
                ),
            }

    return {
        "total_return": total_return,
        "cagr": cagr,
        "sharpe_ratio": metric(
            lambda: qs.stats.sharpe(
                returns,
                rf=risk_free_rate,
                periods=252,
                annualize=True,
            )
        ),
        "sortino_ratio": metric(
            lambda: qs.stats.sortino(
                returns,
                rf=risk_free_rate,
                periods=252,
                annualize=True,
            )
        ),
        "max_drawdown": metric(lambda: qs.stats.max_drawdown(returns)),
        "volatility": metric(lambda: qs.stats.volatility(returns, periods=252, annualize=True)),
        **trade_summary,
    }


def compare_experiments(
    registry_path: Path,
    *,
    min_trades: int,
    output_path: Path,
) -> pd.DataFrame:
    if not registry_path.exists():
        raise FileNotFoundError(f"Experiment registry not found: {registry_path}")

    registry = pd.read_csv(registry_path)

    required_columns = {
        "run_id",
        "start_date",
        "end_date",
        "out_of_sample_trades",
        "out_of_sample_pnl",
        "research_grade_status",
        "min_iv_rank",
        "max_spread_pct",
    }

    missing = required_columns - set(registry.columns)
    if missing:
        raise ValueError(f"Registry is missing required columns: {sorted(missing)}")

    eligible = registry[registry["out_of_sample_trades"] >= min_trades].copy()
    eligible = eligible.sort_values(
        ["out_of_sample_pnl", "out_of_sample_trades"],
        ascending=[False, False],
    )

    output_path.parent.mkdir(parents=True, exist_ok=True)
    eligible.to_csv(output_path, index=False)

    return eligible


def count_warehouse_days(warehouse_dir: Path) -> int:
    return len(list(warehouse_dir.glob("**/option_stream_*.parquet")))


def generate_digest(
    *,
    readiness_path: Path,
    registry_path: Path,
    warehouse_dir: Path,
    output_path: Path,
) -> dict[str, object]:
    readiness = loads(readiness_path.read_bytes()) if readiness_path.exists() else {}
    latest_experiment_row = latest_experiment(registry_path)
    warehouse_days = count_warehouse_days(warehouse_dir)
    regime_days = count_regime_days(warehouse_dir)

    alerts = build_alerts(warehouse_days, regime_days, readiness, latest_experiment_row)
    digest = {
        "generated_at": datetime.now(UTC).isoformat(),
        "warehouse_option_stream_days": warehouse_days,
        "readiness": readiness,
        "latest_experiment": latest_experiment_row,
        "warehouse_regime_days": regime_days,
        "alerts": alerts,
        "status": "ALERT" if alerts else "OK",
    }

    settings = get_settings()
    if (
        digest["status"] == "ALERT"
        and settings.notifier.enabled
        and settings.notifier.telegram.enabled
        and settings.notifier.research_alerts.enabled
    ):
        Notifier().send("NSE Quant research status alert\n" + "\n".join(alerts))

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(
        dumps_str(digest, indent_2=True, default=str),
        encoding="utf-8",
    )

    return digest


def latest_experiment(registry_path: Path) -> dict[str, object] | None:
    if not registry_path.exists() or registry_path.stat().st_size == 0:
        return None

    try:
        registry = pd.read_csv(registry_path)
    except pd.errors.EmptyDataError:
        return None

    if registry.empty or "registered_at" not in registry.columns:
        return None

    latest = registry.sort_values("registered_at").iloc[-1]
    return latest.to_dict()


def count_regime_days(warehouse_dir: Path) -> int:
    return len(list(warehouse_dir.glob("**/market_regime_*.parquet")))


def build_alerts(
    warehouse_option_stream_days: int,
    warehouse_regime_days: int,
    readiness: dict[str, object],
    experiment: dict[str, object] | None,
) -> list[str]:
    alerts: list[str] = []

    if warehouse_option_stream_days == 0:
        alerts.append("No option-stream warehouse days found")

    if warehouse_regime_days == 0:
        alerts.append("No market-regime warehouse days found")

    if not readiness.get("ready", False):
        blockers = readiness.get("blockers", [])
        if isinstance(blockers, list):
            alerts.extend(f"Readiness blocker: {blocker}" for blocker in blockers)

    if experiment is None:
        alerts.append("No registered walk-forward experiment")

    return alerts
