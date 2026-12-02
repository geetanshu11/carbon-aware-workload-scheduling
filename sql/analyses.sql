-- Use UTC for consistent timestamps.
SET TimeZone='UTC';

-- Show observation coverage for daily averages.
SELECT * FROM mart_daily_grid ORDER BY day_utc DESC LIMIT 14;

-- Completed means virtual simulation, never real compute execution.
SELECT * FROM mart_strategy_summary ORDER BY decision_id,strategy;

-- Each comparison has its own paired-job denominator.
SELECT decision_id,strategy,count(*) AS paired_jobs,
       sum(predicted_difference_gco2) AS predicted_difference_gco2,
       100*sum(predicted_difference_gco2)/nullif(sum(baseline_predicted_gco2),0) AS predicted_difference_pct
FROM mart_strategy_comparison
WHERE baseline_status='scheduled' AND strategy_status='scheduled'
GROUP BY decision_id,strategy;

-- Forecast accuracy is null until later historical estimates are available.
SELECT * FROM mart_forecast_accuracy;

-- Compare jobs scheduled by both strategies.
SELECT decision_id, count(*) AS paired_jobs,
       sum(baseline_predicted_gco2) AS baseline_gco2,
       sum(carbon_predicted_gco2) AS scheduled_gco2,
       sum(predicted_difference_gco2) AS predicted_difference_gco2,
       100*sum(predicted_difference_gco2)/nullif(sum(baseline_predicted_gco2),0) AS predicted_difference_pct
FROM mart_job_comparison
WHERE baseline_status='scheduled' AND carbon_status='scheduled'
GROUP BY decision_id;

-- Show stored reasons for unscheduled jobs.
SELECT decision_id,strategy,job_id,reason FROM schedules WHERE status='unscheduled';

-- Historical evaluation remains separate from the original forecast projection.
SELECT decision_id,job_id,baseline_evaluation,carbon_evaluation,evaluated_difference_gco2
FROM mart_job_comparison ORDER BY decision_id,job_id;

-- Trace each scheduling decision to its archived source response.
SELECT d.decision_id,d.decided_at,s.snapshot_id,s.received_at,s.sha256,s.raw_path
FROM decisions d JOIN snapshots s ON d.forecast_snapshot_id=s.snapshot_id;

-- Different captures of the same interval reveal revisions without overwriting history.
SELECT i.interval_start,s.received_at,s.kind,i.forecast_gco2_kwh,i.actual_gco2_kwh
FROM intensity_versions i JOIN snapshots s USING(snapshot_id)
ORDER BY i.interval_start DESC,s.received_at DESC LIMIT 50;

SELECT run_id,mode,status,started_at,finished_at,intensity_rows,generation_rows,error
FROM pipeline_runs ORDER BY started_at DESC;

-- Show recent workflow events, including report publication failures.
SELECT run_id,task,status,recorded_at,details FROM task_events
WHERE task='workflow' ORDER BY recorded_at DESC LIMIT 20;
