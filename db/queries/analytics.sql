-- Analytic queries for Project 18 (Alaa). All work on the real schema, db/schema.sql.

-- Q1: Worst-MPG vehicles. Stopped windows (mpg NULL) are ignored.
SELECT v.vehicle_id, v.driver_id, v.depot, ROUND(AVG(m.mpg),2) AS avg_mpg
FROM vehicle_mpg_window m
JOIN vehicles v ON v.vehicle_id = m.vehicle_id
WHERE m.mpg IS NOT NULL
GROUP BY v.vehicle_id, v.driver_id, v.depot
ORDER BY avg_mpg ASC
LIMIT 5;

-- Q2a: Total idle time per vehicle (sum of the 1-minute windows).
SELECT v.vehicle_id, v.driver_id,
       SUM(i.idle_seconds) AS idle_seconds,
       ROUND(SUM(i.idle_seconds) / 3600.0, 4) AS idle_hours
FROM vehicle_idle_window i
JOIN vehicles v ON v.vehicle_id = i.vehicle_id
GROUP BY v.vehicle_id, v.driver_id
ORDER BY idle_seconds DESC;

-- Q2b: Total idle time per depot.
SELECT v.depot,
       SUM(i.idle_seconds) AS idle_seconds,
       ROUND(SUM(i.idle_seconds) / 3600.0, 4) AS idle_hours
FROM vehicle_idle_window i
JOIN vehicles v ON v.vehicle_id = i.vehicle_id
GROUP BY v.depot
ORDER BY idle_seconds DESC;

-- Q3: Alerts per driver, split by type.
SELECT driver_id,
       COUNT(*) AS total_alerts,
       COUNT(*) FILTER (WHERE alert_type = 'SPEEDING')       AS speeding,
       COUNT(*) FILTER (WHERE alert_type = 'HARSH_BRAKING')  AS harsh_braking,
       COUNT(*) FILTER (WHERE alert_type = 'EXCESSIVE_IDLE') AS excessive_idle
FROM alerts
GROUP BY driver_id
ORDER BY total_alerts DESC, driver_id;

-- Q4: Alerts per hour, split by type.
SELECT date_trunc('hour', event_time) AS alert_hour,
       COUNT(*) AS total_alerts,
       COUNT(*) FILTER (WHERE alert_type = 'SPEEDING')       AS speeding,
       COUNT(*) FILTER (WHERE alert_type = 'HARSH_BRAKING')  AS harsh_braking,
       COUNT(*) FILTER (WHERE alert_type = 'EXCESSIVE_IDLE') AS excessive_idle
FROM alerts
GROUP BY alert_hour
ORDER BY alert_hour;