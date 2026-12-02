CREATE TABLE IF NOT EXISTS project_meta(key VARCHAR PRIMARY KEY, value VARCHAR);
CREATE TABLE IF NOT EXISTS pipeline_runs(
 run_id VARCHAR PRIMARY KEY, mode VARCHAR, started_at TIMESTAMPTZ,
 finished_at TIMESTAMPTZ, status VARCHAR, capture_id VARCHAR,
 intensity_rows BIGINT DEFAULT 0, generation_rows BIGINT DEFAULT 0, error VARCHAR);
CREATE TABLE IF NOT EXISTS task_events(
 event_id VARCHAR PRIMARY KEY, run_id VARCHAR, task VARCHAR, status VARCHAR,
 recorded_at TIMESTAMPTZ, details VARCHAR);
CREATE TABLE IF NOT EXISTS checkpoints(
 name VARCHAR PRIMARY KEY, value TIMESTAMPTZ);
CREATE TABLE IF NOT EXISTS snapshots(
 snapshot_id VARCHAR PRIMARY KEY, capture_id VARCHAR, kind VARCHAR,
 received_at TIMESTAMPTZ, requested_start TIMESTAMPTZ, requested_end TIMESTAMPTZ,
 sha256 VARCHAR, raw_path VARCHAR, http_date VARCHAR);
CREATE TABLE IF NOT EXISTS intensity_versions(
 snapshot_id VARCHAR, interval_start TIMESTAMPTZ, interval_end TIMESTAMPTZ,
 forecast_gco2_kwh DOUBLE, actual_gco2_kwh DOUBLE, intensity_index VARCHAR,
 PRIMARY KEY(snapshot_id, interval_start));
CREATE TABLE IF NOT EXISTS generation_versions(
 snapshot_id VARCHAR, interval_start TIMESTAMPTZ, interval_end TIMESTAMPTZ,
 fuel VARCHAR, share_pct DOUBLE, PRIMARY KEY(snapshot_id, interval_start, fuel));
CREATE TABLE IF NOT EXISTS quality_checks(
 capture_id VARCHAR, check_name VARCHAR, status VARCHAR, value DOUBLE,
 details VARCHAR, PRIMARY KEY(capture_id,check_name));
CREATE TABLE IF NOT EXISTS decisions(
 decision_id VARCHAR PRIMARY KEY, decided_at TIMESTAMPTZ,
 forecast_snapshot_id VARCHAR, capacity INTEGER, jobs_sha256 VARCHAR,
 scenario VARCHAR, algorithm VARCHAR);
CREATE TABLE IF NOT EXISTS job_requests(
 decision_id VARCHAR, job_id VARCHAR, earliest_start TIMESTAMPTZ,
 deadline TIMESTAMPTZ, duration_minutes INTEGER, site_power_kw DOUBLE,
 PRIMARY KEY(decision_id,job_id));
CREATE TABLE IF NOT EXISTS schedules(
 decision_id VARCHAR, strategy VARCHAR, job_id VARCHAR, status VARCHAR,
 reason VARCHAR, start_at TIMESTAMPTZ, end_at TIMESTAMPTZ,
 energy_kwh DOUBLE, predicted_gco2 DOUBLE,
 PRIMARY KEY(decision_id,strategy,job_id));
CREATE TABLE IF NOT EXISTS candidate_windows(
 decision_id VARCHAR, strategy VARCHAR, job_id VARCHAR,
 start_at TIMESTAMPTZ, end_at TIMESTAMPTZ, predicted_gco2 DOUBLE,
 capacity_available BOOLEAN, selected BOOLEAN,
 PRIMARY KEY(decision_id,strategy,job_id,start_at));
CREATE TABLE IF NOT EXISTS job_events(
 event_id VARCHAR PRIMARY KEY, decision_id VARCHAR, strategy VARCHAR,
 job_id VARCHAR, event_time TIMESTAMPTZ, recorded_at TIMESTAMPTZ,
 event_type VARCHAR, attempt INTEGER, mode VARCHAR, detail VARCHAR);
CREATE TABLE IF NOT EXISTS simulations(
 decision_id VARCHAR PRIMARY KEY, fail_once_job VARCHAR, max_attempts INTEGER,
 recorded_at TIMESTAMPTZ, virtual_clock_end TIMESTAMPTZ);
CREATE TABLE IF NOT EXISTS evaluation_runs(
 evaluation_id VARCHAR PRIMARY KEY, evaluated_at TIMESTAMPTZ, decision_id VARCHAR);
CREATE TABLE IF NOT EXISTS evaluations(
 evaluation_id VARCHAR, decision_id VARCHAR, strategy VARCHAR, job_id VARCHAR,
 status VARCHAR, coverage_fraction DOUBLE, estimated_gco2 DOUBLE,
 PRIMARY KEY(evaluation_id,decision_id,strategy,job_id));
CREATE VIEW IF NOT EXISTS v_intensity_latest AS
 SELECT i.*, s.received_at, s.kind FROM intensity_versions i
 JOIN snapshots s USING(snapshot_id) WHERE s.kind='history_intensity'
 QUALIFY row_number() OVER(PARTITION BY interval_start ORDER BY received_at DESC, snapshot_id DESC)=1;
CREATE VIEW IF NOT EXISTS v_generation_latest AS
 WITH latest AS (
 SELECT g.snapshot_id,g.interval_start,s.received_at FROM generation_versions g JOIN snapshots s USING(snapshot_id)
 QUALIFY row_number() OVER(PARTITION BY interval_start ORDER BY received_at DESC,snapshot_id DESC)=1)
 SELECT g.*,l.received_at FROM generation_versions g JOIN latest l USING(snapshot_id,interval_start);
CREATE VIEW IF NOT EXISTS v_evaluation_latest AS
 SELECT e.*, r.evaluated_at FROM evaluations e JOIN evaluation_runs r USING(evaluation_id,decision_id)
 QUALIFY row_number() OVER(PARTITION BY decision_id,strategy,job_id ORDER BY evaluated_at DESC,evaluation_id DESC)=1;
CREATE VIEW IF NOT EXISTS mart_daily_grid AS
 SELECT date_trunc('day',interval_start) AS day_utc, count(*) AS intervals,
 count(actual_gco2_kwh) AS intervals_with_actual,
 avg(actual_gco2_kwh) AS mean_actual_gco2_kwh,
 min(actual_gco2_kwh) AS min_actual_gco2_kwh,
 max(actual_gco2_kwh) AS max_actual_gco2_kwh
 FROM v_intensity_latest GROUP BY 1;
CREATE VIEW IF NOT EXISTS mart_generation_daily AS
 SELECT date_trunc('day',interval_start) AS day_utc, fuel,
 avg(share_pct) AS mean_share_pct, count(*) AS intervals
 FROM v_generation_latest GROUP BY 1,2;
CREATE VIEW IF NOT EXISTS mart_job_comparison AS
 SELECT b.decision_id,b.job_id,b.status AS baseline_status,c.status AS carbon_status,
 b.start_at AS baseline_start,c.start_at AS carbon_start,
 b.predicted_gco2 AS baseline_predicted_gco2,c.predicted_gco2 AS carbon_predicted_gco2,
 CASE WHEN b.status='scheduled' AND c.status='scheduled'
 THEN b.predicted_gco2-c.predicted_gco2 END AS predicted_difference_gco2,
 be.status AS baseline_evaluation,ce.status AS carbon_evaluation,
 be.estimated_gco2 AS baseline_estimated_gco2,ce.estimated_gco2 AS carbon_estimated_gco2,
 CASE WHEN be.status='complete_estimate' AND ce.status='complete_estimate'
 THEN be.estimated_gco2-ce.estimated_gco2 END AS evaluated_difference_gco2
 FROM schedules b JOIN schedules c USING(decision_id,job_id)
 LEFT JOIN v_evaluation_latest be ON b.decision_id=be.decision_id AND b.job_id=be.job_id AND b.strategy=be.strategy
 LEFT JOIN v_evaluation_latest ce ON c.decision_id=ce.decision_id AND c.job_id=ce.job_id AND c.strategy=ce.strategy
 WHERE b.strategy='earliest' AND c.strategy='carbon';

-- Compare each alternative with the same baseline, retaining unscheduled jobs.
CREATE VIEW IF NOT EXISTS mart_strategy_comparison AS
 SELECT b.decision_id, c.strategy, b.job_id,
 b.status AS baseline_status, c.status AS strategy_status,
 b.predicted_gco2 AS baseline_predicted_gco2,
 c.predicted_gco2 AS strategy_predicted_gco2,
 CASE WHEN b.status='scheduled' AND c.status='scheduled'
      THEN b.predicted_gco2-c.predicted_gco2 END AS predicted_difference_gco2,
 be.status AS baseline_evaluation, ce.status AS strategy_evaluation,
 be.estimated_gco2 AS baseline_estimated_gco2,
 ce.estimated_gco2 AS strategy_estimated_gco2,
 CASE WHEN be.status='complete_estimate' AND ce.status='complete_estimate'
      THEN be.estimated_gco2-ce.estimated_gco2 END AS evaluated_difference_gco2
 FROM schedules b JOIN schedules c USING(decision_id,job_id)
 LEFT JOIN v_evaluation_latest be
   ON b.decision_id=be.decision_id AND b.job_id=be.job_id AND b.strategy=be.strategy
 LEFT JOIN v_evaluation_latest ce
   ON c.decision_id=ce.decision_id AND c.job_id=ce.job_id AND c.strategy=ce.strategy
 WHERE b.strategy='earliest' AND c.strategy IN ('carbon','capacity_greedy');

CREATE VIEW IF NOT EXISTS mart_strategy_summary AS
 WITH completed AS (
   SELECT decision_id,strategy,job_id,max(event_time) AS completed_at
   FROM job_events WHERE event_type='succeeded' GROUP BY 1,2,3
 )
 SELECT s.decision_id,s.strategy,count(*) AS requested_jobs,
 count(*) FILTER(WHERE s.status='scheduled') AS scheduled_jobs,
 count(*) FILTER(WHERE c.completed_at<=j.deadline) AS completed_on_time,
 100.0*count(*) FILTER(WHERE c.completed_at<=j.deadline)/count(*) AS on_time_pct,
 avg(CASE WHEN s.status='scheduled' THEN
   date_diff('second',greatest(j.earliest_start,d.decided_at),s.start_at)/60.0
 END) AS mean_delay_minutes,
 sum(CASE WHEN s.status='scheduled' THEN s.energy_kwh ELSE 0 END) AS scheduled_energy_kwh,
 sum(s.predicted_gco2) AS predicted_gco2
 FROM schedules s JOIN job_requests j USING(decision_id,job_id)
 JOIN decisions d USING(decision_id)
 LEFT JOIN completed c USING(decision_id,strategy,job_id)
 GROUP BY s.decision_id,s.strategy;

-- Evaluate only forecasts for intervals starting after the decision.
-- Both the history capture and interval end must precede evaluation time.
CREATE VIEW IF NOT EXISTS mart_forecast_accuracy AS
 WITH evaluation_time AS (
   SELECT decision_id,max(evaluated_at) AS as_of FROM evaluation_runs GROUP BY 1
 ), available_history AS (
   SELECT e.decision_id,i.interval_start,i.actual_gco2_kwh
   FROM evaluation_time e
   JOIN snapshots s ON s.kind='history_intensity' AND s.received_at<=e.as_of
   JOIN intensity_versions i ON i.snapshot_id=s.snapshot_id AND i.interval_end<=e.as_of
   QUALIFY row_number() OVER(PARTITION BY e.decision_id,i.interval_start
     ORDER BY s.received_at DESC,s.snapshot_id DESC)=1
 ), pairs AS (
   SELECT d.decision_id,f.interval_start,f.forecast_gco2_kwh,h.actual_gco2_kwh
   FROM decisions d JOIN evaluation_time e USING(decision_id)
   JOIN intensity_versions f ON f.snapshot_id=d.forecast_snapshot_id
     AND f.interval_start>=d.decided_at AND f.interval_end<=e.as_of
   LEFT JOIN available_history h USING(decision_id,interval_start)
 )
 SELECT d.decision_id,count(p.interval_start) AS ended_forecast_intervals,
 count(p.forecast_gco2_kwh-p.actual_gco2_kwh) AS matched_intervals,
 avg(abs(p.forecast_gco2_kwh-p.actual_gco2_kwh)) AS mae_gco2_kwh,
 avg(p.forecast_gco2_kwh-p.actual_gco2_kwh) AS bias_gco2_kwh
 FROM decisions d LEFT JOIN pairs p USING(decision_id) GROUP BY 1;
