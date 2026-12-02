"""Evaluate saved plans against historical estimates available at an explicit time."""

import pandas as pd

from carbon_core import digest, event, insert_frame, iso, now_utc, utc, warehouse


def evaluate(config, decision_id, as_of=None):
    as_of = utc(as_of) if as_of is not None else now_utc()
    with warehouse(config) as connection:
        decision = connection.execute(
            "SELECT decided_at FROM decisions WHERE decision_id=?", [decision_id]
        ).fetchone()
        if not decision:
            raise ValueError("Unknown decision")
        if as_of < utc(decision[0]):
            raise ValueError("Evaluation time cannot precede the decision")
        schedules = connection.execute(
            """SELECT s.*,j.site_power_kw FROM schedules s
            JOIN job_requests j USING(decision_id,job_id) WHERE decision_id=?""",
            [decision_id],
        ).df()
        actuals = connection.execute(
            """SELECT i.interval_start,i.actual_gco2_kwh FROM intensity_versions i
            JOIN snapshots s USING(snapshot_id) WHERE s.kind='history_intensity' AND s.received_at<=?
            AND i.interval_end<=?
            QUALIFY row_number() OVER(PARTITION BY interval_start ORDER BY received_at DESC,snapshot_id DESC)=1""",
            [as_of.to_pydatetime(), as_of.to_pydatetime()],
        ).df()
        mapping = dict(zip(actuals.interval_start, actuals.actual_gco2_kwh))
        succeeded = set(
            connection.execute(
                "SELECT strategy,job_id FROM job_events WHERE decision_id=? AND event_type='succeeded'",
                [decision_id],
            ).fetchall()
        )
        rows = []
        for row in schedules.to_dict("records"):
            status, coverage, estimate = "unscheduled", 0.0, None
            if row["status"] == "scheduled":
                starts = pd.date_range(
                    utc(row["start_at"]), utc(row["end_at"]), freq="30min", inclusive="left"
                )
                values = [mapping.get(t) for t in starts]
                present = [v is not None and not pd.isna(v) for v in values]
                coverage = sum(present) / len(starts)
                if utc(row["end_at"]) > as_of:
                    status = "pending_future"
                elif (row["strategy"], row["job_id"]) not in succeeded:
                    status = "simulation_not_completed"
                elif not all(present):
                    status = "pending_actuals"
                else:
                    status = "complete_estimate"
                    estimate = row["site_power_kw"] * 0.5 * sum(values)
            rows.append(
                dict(
                    decision_id=decision_id,
                    strategy=row["strategy"],
                    job_id=row["job_id"],
                    status=status,
                    coverage_fraction=coverage,
                    estimated_gco2=estimate,
                )
            )
        # The result hash makes an identical evaluation safe to repeat while retaining revisions.
        evaluation_id = digest([decision_id, iso(as_of), rows])[:24]
        if connection.execute(
            "SELECT 1 FROM evaluation_runs WHERE evaluation_id=?", [evaluation_id]
        ).fetchone():
            return evaluation_id
        connection.execute("BEGIN")
        try:
            connection.execute(
                "INSERT INTO evaluation_runs VALUES (?,?,?)",
                [evaluation_id, as_of.to_pydatetime(), decision_id],
            )
            frame = pd.DataFrame(rows)
            frame.insert(0, "evaluation_id", evaluation_id)
            insert_frame(connection, "evaluations", frame, ignore=False)
            connection.execute("COMMIT")
        except Exception:
            connection.execute("ROLLBACK")
            raise
        event(
            connection,
            config,
            decision_id,
            "evaluate",
            "succeeded",
            {"evaluation_id": evaluation_id},
        )
        return evaluation_id
