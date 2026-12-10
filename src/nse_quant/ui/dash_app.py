"""Readable Plotly Dash operations console.

The dashboard is read-only with respect to trading. It can activate or reset
the persistent kill switch, but it cannot place, modify, approve, or cancel
orders.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

import plotly.graph_objects as go
from dash import Dash, Input, Output, callback_context, dcc, html

from nse_quant.core.settings import get_settings
from nse_quant.data_platform import medallion_decision_context_relay
from nse_quant.ops.kill_switch import KillSwitch
from nse_quant.ops.live_snapshot import read_live_snapshot

settings = get_settings()
kill_switch = KillSwitch()

APP_BACKGROUND = "#0b1220"
CARD_BACKGROUND = "#111a2b"
CARD_BORDER = "#223047"
TEXT_PRIMARY = "#e6edf7"
TEXT_MUTED = "#94a3b8"
ACCENT = "#38bdf8"
GREEN = "#22c55e"
AMBER = "#f59e0b"
RED = "#ef4444"


def format_number(value: Any, decimals: int = 2) -> str:
    if value is None:
        return "—"

    try:
        return f"{float(value):,.{decimals}f}"
    except (TypeError, ValueError):
        return str(value)


def format_time(value: Any) -> str:
    if not value:
        return "Never"

    try:
        parsed = datetime.fromisoformat(str(value))
        return parsed.strftime("%d %b %Y, %H:%M:%S %Z")
    except ValueError:
        return str(value)


def status_pill(label: str, value: str, color: str) -> html.Div:
    return html.Div(
        [
            html.Div(
                label,
                style={
                    "fontSize": "11px",
                    "letterSpacing": "0.08em",
                    "textTransform": "uppercase",
                    "color": TEXT_MUTED,
                    "marginBottom": "6px",
                },
            ),
            html.Div(
                value,
                style={
                    "fontSize": "18px",
                    "fontWeight": "700",
                    "color": color,
                },
            ),
        ],
        style={
            "backgroundColor": CARD_BACKGROUND,
            "border": f"1px solid {CARD_BORDER}",
            "borderRadius": "12px",
            "padding": "16px 18px",
            "minWidth": "170px",
            "flex": "1",
        },
    )


def safety_banner(snapshot: dict[str, Any]) -> html.Div:
    kill_switch_active = bool(snapshot.get("kill_switch_active", False))
    loop_status = snapshot.get("loop_status", "idle")
    quality = snapshot.get("data_quality", {})
    eligibility = snapshot.get("strategy_eligibility") or {}

    eligibility_passed = eligibility.get("passed")
    eligibility_reason = eligibility.get("reason")

    if eligibility_passed is True:
        eligibility_label = "ELIGIBLE"
        eligibility_color = GREEN
    elif eligibility_passed is False:
        eligibility_label = str(eligibility_reason or "REJECTED").upper()
        eligibility_color = RED
    else:
        eligibility_label = "UNKNOWN"
        eligibility_color = AMBER
    trading_color = GREEN if settings.safety.paper_trading else RED
    kill_color = RED if kill_switch_active else GREEN
    loop_color = (
        GREEN
        if loop_status in {"paper_filled", "dry_run"}
        else AMBER
        if loop_status in {"no_proposal", "risk_rejected", "idle"}
        else RED
    )
    iv_history = snapshot.get("iv_history", {})
    history_count = iv_history.get("observation_count", 0)
    minimum_required = iv_history.get("minimum_required", 0)

    return html.Div(
        [
            status_pill(
                "Execution mode",
                "PAPER ONLY",
                trading_color,
            ),
            status_pill(
                "Live trading",
                "BLOCKED",
                RED,
            ),
            status_pill(
                "Kill switch",
                "ACTIVE" if kill_switch_active else "CLEAR",
                kill_color,
            ),
            status_pill(
                "Loop status",
                str(loop_status).upper(),
                loop_color,
            ),
            status_pill(
                "Strategy eligibility",
                eligibility_label,
                eligibility_color,
            ),
            status_pill(
                "Data quality",
                "OK" if quality.get("is_usable") else "DEGRADED",
                GREEN if quality.get("is_usable") else AMBER,
            ),
            status_pill(
                "IV history",
                f"{history_count}/{minimum_required}",
                GREEN if history_count >= minimum_required else AMBER,
            ),
            status_pill(
                "Last update",
                format_time(snapshot.get("updated_at")),
                TEXT_PRIMARY,
            ),
        ],
        style={
            "display": "flex",
            "gap": "14px",
            "flexWrap": "wrap",
            "marginBottom": "22px",
        },
    )


def strategy_eligibility_section(
    snapshot: dict[str, Any],
) -> html.Div:
    eligibility = snapshot.get("strategy_eligibility")

    if not eligibility:
        return empty_state("No strategy eligibility evaluation available yet.")

    details = eligibility.get("details") or {}
    reason = eligibility.get("reason", "—")
    regime_label = details.get("regime_label", "—")
    regime_source = details.get("regime_label_source", "—")
    market_context = details.get("market_context") or {}
    daily_trend_vol = market_context.get("daily_trend_vol", "—")
    intraday_shape = details.get("intraday_shape", "—")
    allowed_regimes = details.get("allowed_regimes") or []
    institutional_evidence = details.get("institutional_regime_evidence") or {}
    missing_components = institutional_evidence.get("missing_components") or []
    iv_rank = details.get("iv_rank")

    regime_list = (
        html.Ul([html.Li(str(regime).replace("_", " ")) for regime in allowed_regimes])
        if allowed_regimes
        else empty_state("No allowed regimes configured.")
    )

    return html.Div(
        [
            html.P(
                [
                    html.Strong("Decision: "),
                    "Eligible" if eligibility.get("passed") else "Rejected",
                ],
                style={"marginBottom": "8px"},
            ),
            html.P(
                [
                    html.Strong("Reason: "),
                    str(reason).replace("_", " "),
                ],
                style={"marginBottom": "8px"},
            ),
            html.P(
                [
                    html.Strong("Canonical regime label: "),
                    str(regime_label).replace("_", " "),
                ],
                style={"marginBottom": "8px"},
            ),
            html.P(
                [
                    html.Strong("Canonical regime source: "),
                    str(regime_source).replace("_", " "),
                ],
                style={"marginBottom": "12px"},
            ),
            html.P(
                [
                    html.Strong("Classifier evidence readiness: "),
                    (
                        f"available={institutional_evidence.get('available', False)}, "
                        f"complete={institutional_evidence.get('complete', False)}, "
                        f"canonical={institutional_evidence.get('regime_label_canonical', False)}, "
                        f"eligible={institutional_evidence.get('regime_label_eligible', False)}, "
                        f"thresholds_provisional={institutional_evidence.get('thresholds_provisional')}"
                    ),
                ],
                style={"marginBottom": "8px"},
            ),
            html.P(
                [
                    html.Strong("Missing regime components: "),
                    ", ".join(str(component) for component in missing_components) or "None reported",
                ],
                style={"marginBottom": "12px"},
            ),
            html.P(
                [
                    html.Strong("Market context (daily trend/vol): "),
                    str(daily_trend_vol).replace("_", " "),
                ],
                style={"marginBottom": "8px"},
            ),
            html.P(
                [
                    html.Strong("Intraday shape: "),
                    str(intraday_shape).replace("_", " "),
                ],
                style={"marginBottom": "12px"},
            ),
            html.P(
                [
                    html.Strong("IV rank: "),
                    format_number(iv_rank, 1),
                ],
                style={"marginBottom": "12px"},
            ),
            html.H3("Allowed regimes"),
            regime_list,
        ]
    )


def data_quality_section(snapshot: dict[str, Any]) -> html.Div:
    quality = snapshot.get("data_quality", {})

    issues = quality.get("issues", [])
    warnings = quality.get("warnings", [])

    if not issues and not warnings:
        return html.Div("Market data quality is healthy.")

    return html.Div(
        [
            html.H3("Market data quality"),
            html.Ul([html.Li(str(issue)) for issue in issues]),
            html.Ul([html.Li(str(warning)) for warning in warnings]),
        ]
    )


def metric_card(
    label: str,
    value: Any,
    suffix: str = "",
    decimals: int = 2,
    color: str | None = None,
) -> html.Div:
    return html.Div(
        [
            html.Div(
                label,
                style={
                    "fontSize": "11px",
                    "letterSpacing": "0.08em",
                    "textTransform": "uppercase",
                    "color": TEXT_MUTED,
                    "marginBottom": "6px",
                },
            ),
            html.Div(
                [
                    html.Span(
                        format_number(value, decimals),
                        style={
                            "fontSize": "22px",
                            "fontWeight": "700",
                            "fontFamily": "Consolas, monospace",
                            "color": color or TEXT_PRIMARY,
                        },
                    ),
                    html.Span(
                        f" {suffix}",
                        style={
                            "fontSize": "13px",
                            "color": TEXT_MUTED,
                        },
                    ),
                ]
            ),
        ],
        style={
            "backgroundColor": CARD_BACKGROUND,
            "border": f"1px solid {CARD_BORDER}",
            "borderRadius": "12px",
            "padding": "16px 18px",
            "minWidth": "155px",
            "flex": "1",
        },
    )


def market_metric_cards(snapshot: dict[str, Any]) -> html.Div:
    features = snapshot.get("features") or {}

    iv_rank = features.get("iv_rank")
    iv_rank_color = GREEN if iv_rank is not None and iv_rank >= settings.analytics.min_iv_rank else AMBER

    expected_move = features.get("expected_move_points")

    return html.Div(
        [
            metric_card(
                "NIFTY spot",
                features.get("spot"),
                decimals=2,
            ),
            metric_card(
                "ATM IV",
                features.get("atm_iv"),
                suffix="%",
                decimals=2,
            ),
            metric_card(
                "IV rank",
                iv_rank,
                suffix="%",
                decimals=1,
                color=iv_rank_color,
            ),
            metric_card(
                "IV − RV",
                features.get("iv_rv_spread"),
                decimals=3,
            ),
            metric_card(
                "PCR",
                features.get("pcr"),
                decimals=2,
            ),
            metric_card(
                "Expected move",
                expected_move,
                suffix="pts",
                decimals=1,
                color=ACCENT,
            ),
            metric_card(
                "Intraday shape",
                str(features.get("intraday_shape", "UNKNOWN")).replace("_", " "),
                decimals=0,
            ),
        ],
        style={
            "display": "flex",
            "gap": "14px",
            "flexWrap": "wrap",
            "marginBottom": "22px",
        },
    )


def section_card(
    title: str,
    child: Any,
    subtitle: str | None = None,
) -> html.Div:
    return html.Div(
        [
            html.Div(
                [
                    html.H2(
                        title,
                        style={
                            "fontSize": "18px",
                            "margin": "0",
                            "color": TEXT_PRIMARY,
                        },
                    ),
                    html.Div(
                        subtitle or "",
                        style={
                            "fontSize": "13px",
                            "color": TEXT_MUTED,
                            "marginTop": "4px",
                        },
                    ),
                ],
                style={"marginBottom": "16px"},
            ),
            child,
        ],
        style={
            "backgroundColor": CARD_BACKGROUND,
            "border": f"1px solid {CARD_BORDER}",
            "borderRadius": "14px",
            "padding": "20px",
            "marginBottom": "20px",
        },
    )


def data_table(
    columns: list[str],
    rows: list[list[Any]],
) -> html.Table:
    header = html.Tr(
        [
            html.Th(
                column,
                style={
                    "textAlign": "left",
                    "padding": "10px 12px",
                    "color": TEXT_MUTED,
                    "fontSize": "12px",
                    "textTransform": "uppercase",
                    "letterSpacing": "0.06em",
                    "borderBottom": f"1px solid {CARD_BORDER}",
                },
            )
            for column in columns
        ]
    )

    body = [
        html.Tr(
            [
                html.Td(
                    format_number(cell) if isinstance(cell, (int, float)) else str(cell),
                    style={
                        "padding": "10px 12px",
                        "borderBottom": f"1px solid {CARD_BORDER}",
                        "fontFamily": ("Consolas, monospace" if isinstance(cell, (int, float)) else "inherit"),
                        "textAlign": ("right" if isinstance(cell, (int, float)) else "left"),
                        "color": TEXT_PRIMARY,
                    },
                )
                for cell in row
            ]
        )
        for row in rows
    ]

    return html.Table(
        [header, *body],
        style={
            "width": "100%",
            "borderCollapse": "collapse",
            "fontSize": "14px",
        },
    )


def empty_state(message: str) -> html.Div:
    return html.Div(
        message,
        style={
            "color": TEXT_MUTED,
            "backgroundColor": "#0f172a",
            "border": f"1px dashed {CARD_BORDER}",
            "borderRadius": "10px",
            "padding": "22px",
            "textAlign": "center",
        },
    )


def market_features_table(snapshot: dict[str, Any]) -> html.Div | html.Table:
    features = snapshot.get("features")

    if not features:
        return empty_state("No market feature snapshot available yet.")

    eligibility = snapshot.get("strategy_eligibility") or {}
    eligibility_details = eligibility.get("details") or {}
    market_context = eligibility_details.get("market_context") or {}
    institutional_evidence = eligibility_details.get("institutional_regime_evidence") or {}
    classifier_readiness = (
        f"available={institutional_evidence.get('available', False)}, "
        f"complete={institutional_evidence.get('complete', False)}, "
        f"canonical={institutional_evidence.get('regime_label_canonical', False)}, "
        f"eligible={institutional_evidence.get('regime_label_eligible', False)}, "
        f"thresholds_provisional={institutional_evidence.get('thresholds_provisional')}"
    )
    missing_components = (
        ", ".join(str(component) for component in institutional_evidence.get("missing_components", []))
        or "None reported"
    )
    rows = [
        ["Spot", format_number(features.get("spot"))],
        ["ATM IV", format_number(features.get("atm_iv"), 2)],
        ["IV rank", format_number(features.get("iv_rank"), 1)],
        ["IV percentile", format_number(features.get("iv_percentile"), 1)],
        ["Realized volatility", format_number(features.get("realized_vol"), 2)],
        ["IV − RV spread", format_number(features.get("iv_rv_spread"), 3)],
        ["PCR", format_number(features.get("pcr"), 2)],
        ["Max pain", format_number(features.get("max_pain"), 0)],
        ["Expected move", format_number(features.get("expected_move_points"), 1)],
        [
            "Institutional regime (eligibility evidence)",
            str(eligibility_details.get("regime_label", "UNAVAILABLE")).replace("_", " "),
        ],
        ["Classifier evidence readiness", classifier_readiness],
        ["Missing regime components", missing_components],
        [
            "Daily market context (legacy)",
            str(market_context.get("daily_trend_vol", "UNAVAILABLE")).replace("_", " "),
        ],
        [
            "Intraday shape",
            str(features.get("intraday_shape", "UNKNOWN")).replace("_", " "),
        ],
    ]

    return data_table(["Metric", "Value"], rows)


def iv_smile_figure(snapshot: dict[str, Any]) -> go.Figure:
    features = snapshot.get("features") or {}
    diagnostics = features.get("diagnostics") or {}
    smile_rows = diagnostics.get("iv_smile", [])

    figure = go.Figure()

    for option_type, color in (("CE", GREEN), ("PE", RED)):
        selected = [row for row in smile_rows if row.get("option_type") == option_type]

        figure.add_trace(
            go.Scatter(
                x=[row.get("strike") for row in selected],
                y=[row.get("iv") for row in selected],
                mode="lines+markers",
                name=option_type,
                line={"color": color, "width": 2},
                marker={"size": 6},
            )
        )

    figure.update_layout(
        title={
            "text": "IV Smile",
            "font": {"color": TEXT_PRIMARY},
        },
        template="plotly_dark",
        height=380,
        margin={"l": 50, "r": 25, "t": 55, "b": 45},
        paper_bgcolor=CARD_BACKGROUND,
        plot_bgcolor=CARD_BACKGROUND,
        font={"color": TEXT_PRIMARY},
        xaxis={
            "title": {"text": "Strike"},
            "gridcolor": CARD_BORDER,
        },
        yaxis={
            "title": {"text": "Implied volatility"},
            "gridcolor": CARD_BORDER,
        },
        legend={
            "orientation": "h",
            "y": -0.2,
        },
    )
    return figure


def positions_table(snapshot: dict[str, Any]) -> html.Div | html.Table:
    positions = snapshot.get("open_positions", [])

    if not positions:
        return empty_state("No open strategy positions.")

    rows = []

    for position in positions:
        rows.append(
            [
                position.get("strategy", "—"),
                position.get("underlying", "—"),
                format_number(position.get("entry_price")),
                format_number(position.get("current_price")),
                format_number(position.get("unrealized_pnl")),
                position.get("status", "—"),
            ]
        )

    return data_table(
        [
            "Strategy",
            "Underlying",
            "Entry",
            "Mark",
            "Unrealized P&L",
            "Status",
        ],
        rows,
    )


app = Dash(
    __name__,
    title="NSE Quant Decision Platform",
    suppress_callback_exceptions=True,
)

app.layout = html.Div(
    [
        html.Div(
            [
                html.Div(
                    [
                        html.H1(
                            "NSE Quant Decision Platform",
                            style={
                                "margin": "0",
                                "fontSize": "24px",
                                "color": TEXT_PRIMARY,
                            },
                        ),
                        html.Div(
                            "NIFTY options paper-trading decision console",
                            style={
                                "color": TEXT_MUTED,
                                "fontSize": "14px",
                                "marginTop": "4px",
                            },
                        ),
                    ]
                ),
                html.Div(
                    [
                        html.Button(
                            "Activate kill switch",
                            id="activate-kill-switch",
                            n_clicks=0,
                            style={
                                "backgroundColor": RED,
                                "color": "white",
                                "border": "none",
                                "borderRadius": "8px",
                                "padding": "10px 16px",
                                "fontWeight": "600",
                                "cursor": "pointer",
                            },
                        ),
                        html.Button(
                            "Reset kill switch",
                            id="reset-kill-switch",
                            n_clicks=0,
                            style={
                                "backgroundColor": CARD_BACKGROUND,
                                "color": TEXT_PRIMARY,
                                "border": f"1px solid {CARD_BORDER}",
                                "borderRadius": "8px",
                                "padding": "10px 16px",
                                "fontWeight": "600",
                                "cursor": "pointer",
                                "marginLeft": "10px",
                            },
                        ),
                        html.Div(
                            id="kill-switch-status",
                            style={
                                "marginTop": "8px",
                                "color": TEXT_MUTED,
                                "fontSize": "13px",
                            },
                        ),
                    ]
                ),
            ],
            style={
                "display": "flex",
                "justifyContent": "space-between",
                "alignItems": "center",
                "flexWrap": "wrap",
                "gap": "16px",
                "marginBottom": "22px",
            },
        ),
        html.Div(id="safety-banner"),
        html.Div(id="market-metrics"),
        section_card(
            "Strategy eligibility",
            html.Div(id="strategy-eligibility"),
            "Latest iron_condor_monitor regime and IV-rank eligibility",
        ),
        section_card(
            "Published Medallion decision context",
            html.Div(id="decision-context"),
            "Receipt-confirmed immutable Gold/feature pins delivered to paper_loop; read-only evidence view",
        ),
        html.Div(id="data-quality"),
        section_card(
            "IV smile",
            dcc.Graph(
                id="iv-smile",
                config={"displayModeBar": False},
            ),
            "Latest implied-volatility smile from the active chain snapshot",
        ),
        section_card(
            "Market features",
            html.Div(id="market-features"),
        ),
        section_card(
            "Open strategy positions",
            html.Div(id="open-positions"),
            "Each iron condor is a logical group of independent option legs",
        ),
        html.Div(
            "Paper trading only. Live execution is structurally disabled in v0.3.0.",
            style={
                "color": TEXT_MUTED,
                "textAlign": "center",
                "marginTop": "20px",
                "fontSize": "13px",
            },
        ),
        dcc.Interval(id="refresh", interval=1000),
    ],
    style={
        "maxWidth": "1280px",
        "margin": "0 auto",
        "padding": "28px 22px",
        "backgroundColor": APP_BACKGROUND,
        "color": TEXT_PRIMARY,
        "fontFamily": "Inter, Segoe UI, system-ui, sans-serif",
        "minHeight": "100vh",
    },
)


@app.callback(
    Output("safety-banner", "children"),
    Output("market-metrics", "children"),
    Output("strategy-eligibility", "children"),
    Output("decision-context", "children"),
    Output("data-quality", "children"),
    Output("iv-smile", "figure"),
    Output("market-features", "children"),
    Output("open-positions", "children"),
    Input("refresh", "n_intervals"),
)
def refresh_dashboard(_n_intervals: int):
    snapshot = read_live_snapshot()
    try:
        contexts = medallion_decision_context_relay.read_received_contexts(
            relay_root=settings.medallion.root_path / "decision_context_relay",
        )
        context_view = decision_context_section(contexts)
    except Exception as exc:  # noqa: BLE001
        context_view = empty_state(f"Medallion context unavailable: {type(exc).__name__}")

    return (
        safety_banner(snapshot),
        market_metric_cards(snapshot),
        strategy_eligibility_section(snapshot),
        context_view,
        data_quality_section(snapshot),
        iv_smile_figure(snapshot),
        market_features_table(snapshot),
        positions_table(snapshot),
    )


@app.callback(
    Output("kill-switch-status", "children"),
    Input("activate-kill-switch", "n_clicks"),
    Input("reset-kill-switch", "n_clicks"),
    prevent_initial_call=True,
)
def control_kill_switch(
    activate_clicks: int,
    reset_clicks: int,
) -> str:
    triggered = callback_context.triggered

    if not triggered:
        return ""

    trigger_id = triggered[0]["prop_id"].split(".")[0]

    if trigger_id == "activate-kill-switch" and activate_clicks:
        kill_switch.activate("dashboard_manual_kill_switch")
        return "Kill switch activated. New order creation is blocked."

    if trigger_id == "reset-kill-switch" and reset_clicks:
        kill_switch.reset("dashboard_manual_reset")
        return "Kill switch reset."

    return ""




def _context_age(value: Any, limit: Any) -> str:
    """Format an age and its configured limit without deriving a status."""
    if value is None:
        return "—"
    age = format_number(value, 1)
    return f"{age}s / {format_number(limit, 1)}s" if limit is not None else f"{age}s"


def _gold_result_rows(family: str, payload: Any) -> list[list[str]]:
    """Summarize existing published Gold outputs without re-evaluating them."""
    if not isinstance(payload, dict):
        return [["Published source result", "NOT AVAILABLE"]]

    rows: list[list[str]] = []
    if family == "spot_features":
        quality = payload.get("quality") or {}
        features = payload.get("features") or {}
        rows.extend(
            [
                ["Source quality", str(quality.get("status", "NOT PINNED"))],
                ["Close", format_number(features.get("close"))],
                [
                    "SMA 20 / SMA 50",
                    f"{format_number(features.get('sma_20'))} / {format_number(features.get('sma_50'))}",
                ],
                ["Momentum 5", format_number(features.get("momentum_5"), 4)],
                ["RSI 14", format_number(features.get("rsi_14"))],
                [
                    "Realized volatility 21d annualized",
                    format_number(features.get("realized_volatility_21d_annualized"), 4),
                ],
                ["Volume ratio 20", format_number(features.get("volume_ratio_20"), 3)],
            ]
        )
    elif family == "multi_timeframe":
        rows.append(["Cross-timeframe alignment", str(payload.get("alignment", "NOT AVAILABLE"))])
        timeframes = payload.get("timeframes_features") or {}
        if isinstance(timeframes, dict):
            for timeframe, result in sorted(timeframes.items()):
                if not isinstance(result, dict):
                    continue
                features = result.get("features") or {}
                rows.append(
                    [
                        f"{timeframe} trend / change",
                        f"{features.get('trend', '—')} / {format_number(features.get('relative_change'), 4)}",
                    ]
                )
                rows.append(
                    [
                        f"{timeframe} completed / required",
                        f"{result.get('completed_buckets', '—')} / {result.get('required_buckets', '—')}",
                    ]
                )
    elif family == "har_rv":
        forecast = payload.get("har_rv_forecast") or {}
        daily_rv = payload.get("daily_rv") or {}
        calibration = payload.get("calibration") or {}
        rows.extend(
            [
                [
                    "HAR-RV forecast annualized volatility",
                    format_number(forecast.get("forecast_annualized_volatility"), 4),
                ],
                ["Forecast horizon (days)", str(forecast.get("horizon_days", "—"))],
                [
                    "Realized volatility 21d annualized",
                    format_number(daily_rv.get("annualized_realized_volatility_21d"), 4),
                ],
                ["Calibration samples", str(calibration.get("samples", "—"))],
                ["Forecast diagnostic-only", str(forecast.get("diagnostic_only", "UNKNOWN"))],
                ["HAR gate eligible", str(forecast.get("gate_eligible", "UNKNOWN"))],
            ]
        )
    elif family == "vrp":
        gate = payload.get("gate") or {}
        iv30 = payload.get("iv30") or {}
        har_rv = payload.get("har_rv") or {}
        rows.extend(
            [
                ["Published VRP gate available", str(gate.get("available", "UNKNOWN"))],
                ["Published VRP gate passed", str(gate.get("passed", "UNKNOWN"))],
                ["Variance risk premium", format_number(gate.get("variance_risk_premium"), 4)],
                ["IV30 (internal constant maturity)", format_number(iv30.get("iv"), 4)],
                ["Expected realized volatility", format_number(har_rv.get("forecast_annualized_volatility"), 4)],
                [
                    "Configured / effective minimum VRP",
                    f"{format_number(gate.get('configured_minimum_vrp'), 4)} / "
                    f"{format_number(gate.get('effective_minimum_vrp'), 4)}",
                ],
                ["VRP gate reasons", ", ".join(str(item) for item in gate.get("reasons", [])) or "—"],
            ]
        )
    elif family == "institutional_regime":
        result = payload.get("result") or {}
        rows.extend(
            [
                ["Regime label", str(result.get("regime_label", "NOT AVAILABLE"))],
                ["Classifier complete", str(result.get("complete", "UNKNOWN"))],
                ["Thresholds provisional", str(result.get("thresholds_provisional", "UNKNOWN"))],
                ["Research-only", str(result.get("research_only", "UNKNOWN"))],
                ["Missing components", ", ".join(str(item) for item in result.get("missing_components", [])) or "—"],
            ]
        )
    elif family == "option_chain":
        feature = payload.get("feature") or {}
        rows.extend(
            [
                ["Option-chain quality", str(feature.get("quality_status", "NOT PINNED"))],
                ["ATM IV", format_number(feature.get("atm_iv"), 4)],
                ["Put/call OI ratio", format_number(feature.get("pcr"), 3)],
                ["Expected move", format_number(feature.get("expected_move"), 2)],
                [
                    "Spot / ATM strike",
                    f"{format_number(feature.get('spot'))} / "
                    f"{format_number(feature.get('atm_strike'))}",
                ],
                ["Quote marks complete", str(feature.get("quote_marks_complete", "UNKNOWN"))],
                ["Observation count", str(feature.get("observation_count", "—"))],
            ]
        )
    return rows or [["Published source result", "NO SUMMARY FIELDS"]]


def decision_context_section(contexts: list[dict[str, Any]]) -> html.Div:
    """Render receipt-confirmed context, freshness and registry metadata read-only."""
    if not contexts:
        return empty_state("No receipt-confirmed Medallion decision context is available yet.")

    families = (
        "spot_features",
        "multi_timeframe",
        "har_rv",
        "vrp",
        "institutional_regime",
        "option_chain",
    )
    cards: list[html.Div] = []
    for context in contexts:
        payload = context.get("payload") or {}
        members = payload.get("members") or {}
        freshness = payload.get("freshness_assessment") or {}
        freshness_families = freshness.get("families") or {}
        evidence = payload.get("evidence") or {}
        policy_snapshot = evidence.get("policy_snapshot") or {}
        evaluations = evidence.get("evaluations") or {}
        policy_impact = evidence.get("policy_impact") or {}
        impact_families = policy_impact.get("families") or {}
        impact_summary = policy_impact.get("summary") or {}
        rows: list[list[str]] = []
        result_rows: list[list[str]] = []
        impact_rows: list[list[str]] = []
        if isinstance(impact_families, dict):
            impact_rows = [
                [
                    family.replace("_", " ").title(),
                    str(item.get("role", "NOT PINNED")),
                    str(item.get("status", "NOT PINNED")),
                    str(item.get("effect", "NOT PINNED")),
                    str(item.get("reason", "NOT PINNED")),
                ]
                for family, item in sorted(impact_families.items())
                if isinstance(item, dict)
            ]
        if not impact_rows:
            impact_rows = [
                [
                    "All families",
                    "NOT PINNED",
                    "NOT PINNED",
                    "NOT PINNED",
                    "No policy-impact assessment in this context",
                ]
            ]
        for family in families:
            member = members.get(family) or {}
            assessment = freshness_families.get(family) or {}
            evaluation = evaluations.get(family) or {}
            result_rows.extend(
                [
                    [family.replace("_", " ").title(), name, value]
                    for name, value in _gold_result_rows(family, member.get("payload"))
                ]
            )
            rows.append(
                [
                    family.replace("_", " ").title(),
                    str(member.get("build_id", "UNAVAILABLE")),
                    str(assessment.get("status", "NOT PINNED")),
                    str(assessment.get("reason") or "—"),
                    _context_age(
                        assessment.get("market_age_seconds"),
                        assessment.get("max_market_age_seconds"),
                    ),
                    _context_age(
                        assessment.get("knowledge_age_seconds"),
                        assessment.get("max_knowledge_age_seconds"),
                    ),
                    _context_age(
                        assessment.get("publication_lag_seconds"),
                        assessment.get("max_publication_lag_seconds"),
                    ),
                    str(evaluation.get("role", "NOT PINNED")),
                    str(evaluation.get("evaluation_id", "NOT PINNED")),
                ]
            )

        freshness_summary = (
            f"Freshness policy: {freshness.get('policy_id', 'NOT PINNED')} "
            f"v{freshness.get('policy_version', '—')} · "
            f"mode={freshness.get('mode', '—')} · "
            f"all_fresh={freshness.get('all_fresh', 'UNKNOWN')} · "
            f"publication_allowed={freshness.get('publication_allowed', 'UNKNOWN')}"
        )
        evidence_summary = (
            f"Evidence policy: {policy_snapshot.get('policy_id', 'NOT PINNED')} "
            f"v{policy_snapshot.get('policy_version', '—')} · "
            f"snapshot={evidence.get('policy_snapshot_id', 'NOT PINNED')}"
        )
        policy_impact_summary = (
            f"Policy impact: {impact_summary.get('status', 'NOT PINNED')} · "
            f"would_block_new_entries={impact_summary.get('would_block_new_entries', 'UNKNOWN')} · "
            f"assessment={policy_impact.get('assessment_id', 'NOT PINNED')}"
        )
        cards.append(
            html.Div(
                [
                    html.H3(
                        f"{context.get('symbol', 'UNKNOWN')} · "
                        f"publication {context.get('publication_seq', '—')}"
                    ),
                    html.P(f"Bundle: {context.get('bundle_id', '—')}"),
                    html.P(f"Market as of: {format_time(payload.get('market_as_of'))}"),
                    html.P(f"Knowledge cutoff: {format_time(payload.get('knowledge_cutoff'))}"),
                    html.P(f"Received by paper_loop: {format_time(context.get('received_at'))}"),
                    html.P(freshness_summary),
                    html.P(evidence_summary),
                    data_table(
                        [
                            "Context family",
                            "Exact build ID",
                            "Freshness",
                            "Freshness reason",
                            "Market age / limit",
                            "Knowledge age / limit",
                            "Publication lag / limit",
                            "Assigned policy role",
                            "Evaluation ID",
                        ],
                        rows,
                    ),
                    html.H4("Published Gold results · read-only"),
                    data_table(
                        ["Evidence family", "Published output", "Value"],
                        result_rows,
                    ),
                    html.H4("Strategy policy impact · immutable assessment"),
                    html.P(policy_impact_summary),
                    data_table(
                        [
                            "Evidence family",
                            "Assigned role",
                            "Assessment",
                            "Policy effect",
                            "Reason",
                        ],
                        impact_rows,
                    ),
                    html.P(
                        "Registry roles are provenance/classification metadata only; "
                        "the separate impact assessment applies only charter-defined, "
                        "source-published hard-gate semantics. Confirmation criteria and "
                        "other unapproved role semantics remain unevaluated."
                    ),
                    html.P(
                        "Publication confirmed · decision eligibility asserted: FALSE"
                    ),
                ],
                style={
                    "backgroundColor": "#0f172a",
                    "border": f"1px solid {CARD_BORDER}",
                    "borderRadius": "10px",
                    "padding": "16px",
                    "marginBottom": "12px",
                    "overflowX": "auto",
                },
            )
        )
    return html.Div(cards)


def run() -> None:
    app.run(
        host=settings.storage.dashboard_host,
        port=settings.storage.dashboard_port,
        debug=False,
    )


if __name__ == "__main__":
    run()
