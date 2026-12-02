"""Interactive, self-contained HTML report built only from the saved warehouse."""

import html
import json
import uuid

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go

from carbon_core import atomic_bytes, event, iso, now_utc, utc, warehouse, write_json

LABELS = {
    "earliest": "Earliest feasible",
    "carbon": "Carbon-aware",
    "capacity_greedy": "Capacity greedy",
}
COLORS = {"Earliest feasible": "#7d8d98", "Carbon-aware": "#13856c", "Capacity greedy": "#ba7725"}
EXPORTS = [
    "mart_daily_grid",
    "mart_generation_daily",
    "mart_strategy_summary",
    "mart_strategy_comparison",
    "mart_forecast_accuracy",
    "job_requests",
    "schedules",
]


def monitoring(connection, config, decision_id, as_of=None):
    as_of = utc(as_of) if as_of is not None else now_utc()
    rows = []
    forecast = connection.execute(
        "SELECT max(received_at) FROM snapshots WHERE kind='forecast'"
    ).fetchone()[0]
    age = (as_of - utc(forecast)).total_seconds() / 60 if forecast else None
    rows.append(
        dict(
            check="Latest forecast age now",
            status="pass"
            if age is not None and 0 <= age <= config.forecast_max_age_minutes
            else "warn",
            detail=f"{age:.1f} minutes since capture"
            if age is not None
            else "No forecast captured",
        )
    )
    actual = connection.execute(
        "SELECT max(interval_end) FROM v_intensity_latest WHERE actual_gco2_kwh IS NOT NULL"
    ).fetchone()[0]
    lag = (as_of - utc(actual)).total_seconds() / 3600 if actual else None
    rows.append(
        dict(
            check="Historical estimate lag now",
            status="pass" if lag is not None and 0 <= lag <= 4 else "warn",
            detail=f"{lag:.1f} hours since latest interval end"
            if lag is not None
            else "No historical estimates",
        )
    )
    last = connection.execute(
        "SELECT mode,status FROM pipeline_runs ORDER BY started_at DESC LIMIT 1"
    ).fetchone()
    rows.append(
        dict(
            check="Latest load",
            status="pass" if last and last[1] == "succeeded" else "warn",
            detail=f"{last[0]}: {last[1]}" if last else "No load recorded",
        )
    )
    rejected = connection.execute(
        "SELECT count(*) FROM schedules WHERE decision_id=? AND status='unscheduled'", [decision_id]
    ).fetchone()[0]
    rows.append(
        dict(
            check="Scheduling feasibility",
            status="warn" if rejected else "pass",
            detail=f"{rejected} unscheduled job-strategy pairs",
        )
    )
    gaps = (
        connection.execute("""SELECT sum(CASE WHEN interval_start>previous_end THEN
        date_diff('minute',previous_end,interval_start)/30 ELSE 0 END) FROM
        (SELECT interval_start,lag(interval_end) OVER(ORDER BY interval_start) previous_end FROM v_intensity_latest)""").fetchone()[
            0
        ]
        or 0
    )
    rows.append(
        dict(
            check="Internal history gaps",
            status="warn" if gaps else "pass",
            detail=f"{int(gaps)} missing half-hour intervals",
        )
    )
    return pd.DataFrame(rows)


def summarize_comparisons(comparison):
    """Use identical job sets for each alternative and its baseline."""
    summaries = []
    for strategy in ("carbon", "capacity_greedy"):
        rows = comparison[comparison.strategy == strategy]
        paired = rows[(rows.baseline_status == "scheduled") & (rows.strategy_status == "scheduled")]
        evaluated = rows[rows.evaluated_difference_gco2.notna()]
        base = float(paired.baseline_predicted_gco2.sum())
        planned = float(paired.strategy_predicted_gco2.sum())
        observed_base = float(evaluated.baseline_estimated_gco2.sum())
        observed = float(evaluated.strategy_estimated_gco2.sum())
        summaries.append(
            dict(
                strategy=strategy,
                paired_jobs=len(paired),
                predicted_baseline_gco2=base if len(paired) else None,
                predicted_strategy_gco2=planned if len(paired) else None,
                predicted_difference_gco2=base - planned if len(paired) else None,
                predicted_difference_pct=100 * (base - planned) / base if base > 0 else None,
                evaluated_pairs=len(evaluated),
                evaluated_baseline_gco2=observed_base if len(evaluated) else None,
                evaluated_strategy_gco2=observed if len(evaluated) else None,
                evaluated_difference_gco2=observed_base - observed if len(evaluated) else None,
                evaluated_difference_pct=100 * (observed_base - observed) / observed_base
                if observed_base > 0
                else None,
            )
        )
    return summaries


def table(frame):
    return (
        '<div class="table-wrap">'
        + frame.to_html(
            index=False,
            border=0,
            escape=True,
            float_format=lambda value: f"{value:,.2f}",
            na_rep="Unavailable",
        )
        + "</div>"
    )


def percent(value):
    return f"{value:.1f}%" if value is not None else "Unavailable"


def build_html(connection, config, decision_id):
    decision = connection.execute(
        """SELECT d.*,s.received_at,s.requested_end,s.sha256,s.raw_path
        FROM decisions d JOIN snapshots s ON d.forecast_snapshot_id=s.snapshot_id
        WHERE decision_id=?""",
        [decision_id],
    ).df()
    if decision.empty:
        raise ValueError("Unknown decision")
    d = decision.iloc[0]
    comparison = connection.execute(
        "SELECT * FROM mart_strategy_comparison WHERE decision_id=? ORDER BY strategy,job_id",
        [decision_id],
    ).df()
    summary = connection.execute(
        "SELECT * FROM mart_strategy_summary WHERE decision_id=? ORDER BY strategy", [decision_id]
    ).df()
    schedules = connection.execute(
        "SELECT * FROM schedules WHERE decision_id=? ORDER BY strategy,start_at,job_id",
        [decision_id],
    ).df()
    jobs = connection.execute(
        "SELECT * EXCLUDE(decision_id) FROM job_requests WHERE decision_id=? ORDER BY deadline,job_id",
        [decision_id],
    ).df()
    forecast = connection.execute(
        "SELECT * FROM intensity_versions WHERE snapshot_id=? ORDER BY interval_start",
        [d.forecast_snapshot_id],
    ).df()
    daily = connection.execute("SELECT * FROM mart_daily_grid ORDER BY day_utc").df()
    mix = connection.execute("SELECT * FROM mart_generation_daily ORDER BY day_utc,fuel").df()
    accuracy = connection.execute(
        "SELECT * FROM mart_forecast_accuracy WHERE decision_id=?", [decision_id]
    ).df()
    evaluated_at = connection.execute(
        "SELECT max(evaluated_at) FROM evaluation_runs WHERE decision_id=?", [decision_id]
    ).fetchone()[0]
    alerts = monitoring(connection, config, decision_id)
    comparisons = summarize_comparisons(comparison)
    history_count = connection.execute("SELECT count(*) FROM v_intensity_latest").fetchone()[0]
    capture_count = connection.execute(
        "SELECT count(*) FROM snapshots WHERE kind='forecast'"
    ).fetchone()[0]
    metrics = dict(
        decision_id=decision_id,
        decision_time=iso(d.decided_at),
        forecast_captured_at=iso(d.received_at),
        evaluated_at=iso(evaluated_at) if evaluated_at else None,
        history_intervals=history_count,
        forecast_snapshots=capture_count,
        jobs=len(jobs),
        worker_capacity=int(d.capacity),
        comparisons=comparisons,
        forecast_accuracy=json.loads(accuracy.to_json(orient="records"))[0],
        scenario=d.scenario,
        report_created_at=iso(now_utc()),
    )

    figures = []
    f = go.Figure()
    f.add_scatter(
        x=forecast.interval_start,
        y=forecast.forecast_gco2_kwh,
        mode="lines",
        name="Captured forecast",
        line_color="#13856c",
    )
    f.add_vline(
        x=utc(d.decided_at).strftime("%Y-%m-%dT%H:%M:%S.%f"), line_dash="dash", line_color="#ba7725"
    )
    f.update_layout(
        title="Forecast available for this decision", yaxis_title="gCO₂ / kWh", xaxis_title="UTC"
    )
    figures.append(f)
    scheduled = schedules[schedules.status == "scheduled"].copy()
    scheduled["Strategy"] = scheduled.strategy.map(LABELS)
    if not scheduled.empty:
        # Separate rows keep overlapping strategies visible instead of hiding bars.
        f = px.timeline(
            scheduled,
            x_start="start_at",
            x_end="end_at",
            y="job_id",
            color="Strategy",
            facet_row="Strategy",
            color_discrete_map=COLORS,
            hover_data=["energy_kwh", "predicted_gco2"],
            title="Simulated job timelines · each strategy has its own workers",
        )
        f.update_yaxes(autorange="reversed", title=None)
        f.update_xaxes(title="UTC")
        f.update_layout(height=870)
        figures.append(f)
    if not comparison.empty:
        paired = comparison[
            (comparison.baseline_status == "scheduled")
            & (comparison.strategy_status == "scheduled")
        ].copy()
        if not paired.empty:
            paired["Strategy"] = paired.strategy.map(LABELS)
            f = px.bar(
                paired,
                x="job_id",
                y="predicted_difference_gco2",
                color="Strategy",
                barmode="group",
                color_discrete_map=COLORS,
                title="Forecast-based difference versus earliest feasible",
            )
            f.update_xaxes(title=None, tickangle=-25)
            f.update_yaxes(title="Estimated gCO₂ difference · positive favours alternative")
            figures.append(f)
    if not daily.empty:
        f = px.line(
            daily,
            x="day_utc",
            y="mean_actual_gco2_kwh",
            hover_data=["intervals", "intervals_with_actual"],
            title="Historical daily carbon intensity",
        )
        f.update_traces(line_color="#13856c")
        f.update_layout(xaxis_title="UTC day", yaxis_title="Mean gCO₂ / kWh")
        figures.append(f)
    if not mix.empty:
        f = px.area(
            mix,
            x="day_utc",
            y="mean_share_pct",
            color="fuel",
            title="Historical daily generation mix",
        )
        f.update_layout(xaxis_title="UTC day", yaxis_title="Mean share (%)")
        figures.append(f)
    chart_html = []
    for index, figure in enumerate(figures):
        figure.update_layout(
            template="plotly_white",
            font=dict(family="Arial", color="#253d39"),
            paper_bgcolor="white",
            plot_bgcolor="white",
            margin=dict(l=65, r=40, t=70, b=110),
            height=figure.layout.height or 460,
            legend=dict(orientation="h", y=-0.20),
        )
        chart_html.append(
            figure.to_html(
                full_html=False,
                include_plotlyjs=(index == 0),
                config={"responsive": True, "displaylogo": False},
                div_id=f"chart-{index}",
            )
        )

    carbon = comparisons[0]
    cards = [
        ("Historical half-hours", f"{history_count:,}"),
        ("Synthetic jobs", str(len(jobs))),
        ("Worker capacity", str(d.capacity)),
        ("Carbon-aware projection", percent(carbon["predicted_difference_pct"])),
    ]
    cards_html = "".join(
        f'<div class="card"><span>{label}</span><strong>{value}</strong></div>'
        for label, value in cards
    )
    prediction_table = pd.DataFrame(comparisons)[
        [
            "strategy",
            "paired_jobs",
            "predicted_baseline_gco2",
            "predicted_strategy_gco2",
            "predicted_difference_pct",
            "evaluated_pairs",
            "evaluated_difference_pct",
        ]
    ]
    prediction_table["strategy"] = prediction_table.strategy.map(LABELS)
    prediction_table.columns = [
        "Alternative",
        "Paired jobs",
        "Baseline gCO₂",
        "Alternative gCO₂",
        "Forecast difference %",
        "Evaluated pairs",
        "Historical difference %",
    ]
    strategy_table = summary[
        [
            "strategy",
            "requested_jobs",
            "scheduled_jobs",
            "completed_on_time",
            "on_time_pct",
            "mean_delay_minutes",
        ]
    ].copy()
    strategy_table["strategy"] = strategy_table.strategy.map(LABELS)
    strategy_table.columns = [
        "Strategy",
        "Requested jobs",
        "Scheduled jobs",
        "Completed by deadline",
        "Completion %",
        "Mean delay (min)",
    ]
    scheduled_table = schedules[
        [
            "strategy",
            "job_id",
            "status",
            "reason",
            "start_at",
            "end_at",
            "energy_kwh",
            "predicted_gco2",
        ]
    ].copy()
    evaluated_table = comparison[
        [
            "strategy",
            "job_id",
            "baseline_evaluation",
            "strategy_evaluation",
            "evaluated_difference_gco2",
        ]
    ].copy()
    freshness_note = (
        "This is an archived demonstration. Current-age warnings are expected; the forecast was checked against its original decision time."
        if "archived" in d.scenario
        else "Freshness is measured at report generation time. A saved decision keeps its original forecast."
    )
    if carbon["predicted_difference_pct"] is not None:
        direction = "lower" if carbon["predicted_difference_pct"] >= 0 else "higher"
        result_text = (
            f"For {carbon['paired_jobs']} jobs feasible under both schedules, the carbon-aware plan projects "
            f"{abs(carbon['predicted_difference_pct']):.1f}% {direction} emissions than earliest feasible. "
            f"{carbon['evaluated_pairs']} of those job pairs have complete later historical evaluation."
        )
    else:
        result_text = "No percentage comparison is available: the common job set is empty or its baseline emissions are zero."
    if carbon["evaluated_difference_pct"] is not None:
        direction = "lower" if carbon["evaluated_difference_pct"] >= 0 else "higher"
        result_text += (
            f" Later historical estimates indicate {abs(carbon['evaluated_difference_pct']):.1f}% "
            f"{direction} emissions for the evaluated pairs. Forecast-based improvements are not guaranteed."
        )
    time_rows = pd.DataFrame(
        [
            ["Forecast captured", iso(d.received_at)],
            ["Decision made", iso(d.decided_at)],
            ["Forecast window ends", iso(d.requested_end)],
            ["Evaluation cutoff", iso(evaluated_at) if evaluated_at else "Not evaluated"],
            ["Report generated", metrics["report_created_at"]],
        ],
        columns=["Clock", "UTC timestamp"],
    )
    accuracy_table = accuracy.drop(columns="decision_id").rename(
        columns={
            "ended_forecast_intervals": "Ended forecast slots",
            "matched_intervals": "Slots with observations",
            "mae_gco2_kwh": "Mean absolute error (gCO₂/kWh)",
            "bias_gco2_kwh": "Mean forecast minus actual (gCO₂/kWh)",
        }
    )

    content = f"""<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Carbon-aware computing | Scheduling report</title><style>
*{{box-sizing:border-box}}body{{margin:0;background:#f3f6f3;color:#203b35;font:15px/1.6 Arial,sans-serif}}main{{max-width:1280px;margin:auto;padding:32px 24px 60px}}
header{{background:#103f36;color:white;padding:38px;border-radius:18px}}h1{{font-size:clamp(28px,4vw,44px);line-height:1.15;margin:12px 0}}h2{{font-size:22px;margin:0 0 12px}}p{{margin:10px 0}}
.eyebrow{{text-transform:uppercase;letter-spacing:.15em;color:#b2dac9;font-size:12px}}.sub{{color:#d4e7df;max-width:840px}}.meta{{font-size:12px;overflow-wrap:anywhere}}
.cards{{display:grid;grid-template-columns:repeat(4,1fr);gap:14px;margin:22px 0}}.card{{background:white;border:1px solid #dce6df;border-radius:12px;padding:18px}}
.card span{{display:block;font-size:12px;text-transform:uppercase;letter-spacing:.04em;color:#59746b}}.card strong{{font-size:30px}}
section{{margin-top:20px;background:white;border:1px solid #dce6df;border-radius:14px;padding:24px;min-width:0;overflow:hidden}}.notice{{border-left:4px solid #ba7725;background:#fff9ef;padding:18px;border-radius:8px;margin-top:20px}}
.table-wrap{{overflow-x:auto;max-width:100%}}table{{border-collapse:collapse;width:100%;font-size:12px}}th,td{{text-align:left;padding:11px 12px;border-bottom:1px solid #e3e9e4;white-space:nowrap}}th{{background:#edf4ef}}a{{color:#13795c}}
.chart{{min-width:0}}footer{{font-size:12px;color:#526e63;margin-top:26px}}details{{margin-top:16px}}summary{{cursor:pointer;font-weight:bold}}code{{overflow-wrap:anywhere}}
@media(max-width:700px){{main{{padding:14px 10px}}header{{padding:25px 20px}}.cards{{grid-template-columns:repeat(2,1fr);gap:8px}}.card{{padding:13px}}.card strong{{font-size:24px}}section{{padding:15px 8px}}}}
</style></head><body><main><header><div class="eyebrow">Great Britain · Real grid data · Synthetic workloads</div>
<h1>When should flexible<br>computing jobs run?</h1><p class="sub">Compare three simple schedules against the same saved electricity forecast, deadlines, and worker capacity.</p>
<p class="meta">Decision {html.escape(decision_id)} · Scenario: {html.escape(str(d.scenario))}</p></header>
<div class="cards">{cards_html}</div><div class="notice"><strong>Simulation, with assumed power.</strong> These are estimated electricity-related emissions, not measured emissions reductions. No real computing jobs are dispatched.</div>
<section><h2>What this run shows</h2><p>{html.escape(result_text)}</p>{table(prediction_table)}
<p>Each alternative is compared with earliest feasible on their common jobs only. Positive differences favour the alternative; negative differences remain visible. Historical percentages use only fully evaluated pairs and may cover fewer jobs.</p></section>
<section><h2>Deadlines and waiting time</h2>{table(strategy_table)}<p>Completion means success in the virtual simulation by the deadline, divided by <strong>all requested jobs</strong>. Mean delay covers scheduled jobs, measured from the later of readiness and decision time.</p></section>
<section><h2>The timestamps behind the decision</h2>{table(time_rows)}<p>The electricity interval, API capture, planning decision, and later evaluation are separate clocks. Capture time is evidence that a forecast was available; it is not the provider's forecast issue time.</p>
<details><summary>Forecast provenance</summary><p class="meta">Snapshot: {html.escape(str(d.forecast_snapshot_id))}<br>Raw response: {html.escape(str(d.raw_path))}<br>SHA-256: {html.escape(str(d.sha256))}</p></details></section>
{"".join('<section class="chart">' + chart + "</section>" for chart in chart_html)}
<section><h2>Later historical evaluation</h2>{table(accuracy_table)}<p>Forecast error uses ended intervals starting at or after the decision, with historical estimates captured by the evaluation cutoff. Missing estimates stay unavailable.</p>{table(evaluated_table)}</section>
<section><h2>Synthetic workload assumptions</h2><p>Each job occupies one worker continuously. Power is constant total site power, including any assumed overhead. Energy = power × hours. Estimated gCO₂ = sum of power × 0.5 hours × interval intensity.</p>{table(jobs)}</section>
<section><h2>Saved scheduling decisions</h2>{table(scheduled_table)}<p>Energy is the requested job energy; an unscheduled job has no emissions estimate. Earliest feasible and carbon-aware use deadline order. Capacity greedy orders by least spare time, then deadline and id. All three enforce capacity, continuous forecast coverage, and deadlines.</p></section>
<section><h2>Pipeline checks</h2><p>{freshness_note}</p>{table(alerts)}</section>
<section><h2>Assumptions and limits</h2><p>Every workload assumes Great Britain's national-average electricity supply. The carbon strategies are deterministic greedy heuristics, not globally optimal solvers. Separate decisions are independent experiments with separate worker reservations.</p>
<p>Missing forecast slots are never filled to make a schedule feasible. Historical forecasts downloaded later cannot justify earlier choices. Evaluation uses the provider's “actual” field, which is itself an estimate. Power variation, embodied carbon, marginal emissions, networking, and real infrastructure behaviour are outside this model.</p>
<p>Historical daily means use available half-hours; hover to see coverage. Generation shares are arithmetic means, not energy-weighted totals.</p></section>
<footer>Source: <a href="https://carbonintensity.org.uk/">NESO Carbon Intensity API</a> · <a href="https://creativecommons.org/licenses/by/4.0/">CC BY 4.0</a>. Data transformed and hypothetical calculations added by this project. All times UTC. Generated {html.escape(metrics["report_created_at"])}.</footer>
</main></body></html>"""
    return content, metrics, alerts


def publish(config, decision_id):
    publish_id = "publish_" + uuid.uuid4().hex[:12]
    with warehouse(config) as connection:
        event(connection, config, publish_id, "publish", "running", {"decision_id": decision_id})
        try:
            content, metrics, alerts = build_html(connection, config, decision_id)
            export_dir = config.root / "gold" / "latest"
            export_dir.mkdir(parents=True, exist_ok=True)
            for name in EXPORTS:
                frame = connection.execute(f"SELECT * FROM {name}").df()
                atomic_bytes(export_dir / (name + ".parquet"), frame.to_parquet(index=False))
            comparison = connection.execute(
                "SELECT * FROM mart_strategy_comparison WHERE decision_id=?", [decision_id]
            ).df()
            atomic_bytes(
                export_dir / "job_comparison.csv", comparison.to_csv(index=False).encode("utf-8")
            )
            report = config.root / "reports/latest.html"
            atomic_bytes(report, content.encode("utf-8"))
            write_json(export_dir / "metrics.json", metrics)
            write_json(config.root / "alerts/latest.json", alerts.to_dict("records"))
            write_json(
                config.root / "latest.json",
                dict(
                    decision_id=decision_id,
                    publish_id=publish_id,
                    gold=str(export_dir.relative_to(config.root)),
                    report="reports/latest.html",
                    metrics=metrics,
                ),
            )
            event(connection, config, publish_id, "publish", "succeeded")
            return dict(report=str(report), gold=str(export_dir), metrics=metrics)
        except Exception as exc:
            event(connection, config, publish_id, "publish", "failed", {"error": str(exc)})
            raise
