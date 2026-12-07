-- 1) MPG window (Abdelrahman). Written twice: second write has updated values.
INSERT INTO vehicle_mpg_window (vehicle_id, window_start, window_end, miles, gallons, mpg)
VALUES ('TRK-001', '2026-12-07 10:00:00+00', '2026-12-07 10:05:00+00', 3.000, 0.5000, 6.00)
ON CONFLICT (vehicle_id, window_start) DO UPDATE SET
    window_end = EXCLUDED.window_end,
    miles      = EXCLUDED.miles,
    gallons    = EXCLUDED.gallons,
    mpg        = EXCLUDED.mpg,
    updated_at = now();

INSERT INTO vehicle_mpg_window (vehicle_id, window_start, window_end, miles, gallons, mpg)
VALUES ('TRK-001', '2026-12-07 10:00:00+00', '2026-12-07 10:05:00+00', 4.500, 0.6000, 7.50)
ON CONFLICT (vehicle_id, window_start) DO UPDATE SET
    window_end = EXCLUDED.window_end,
    miles      = EXCLUDED.miles,
    gallons    = EXCLUDED.gallons,
    mpg        = EXCLUDED.mpg,
    updated_at = now();

-- 2) Idle window (Abdelrahman). Written twice: 30 then 55.
INSERT INTO vehicle_idle_window (vehicle_id, window_start, window_end, idle_seconds)
VALUES ('TRK-002', '2026-12-07 10:00:00+00', '2026-12-07 10:01:00+00', 30)
ON CONFLICT (vehicle_id, window_start) DO UPDATE SET
    window_end   = EXCLUDED.window_end,
    idle_seconds = EXCLUDED.idle_seconds,
    updated_at   = now();

INSERT INTO vehicle_idle_window (vehicle_id, window_start, window_end, idle_seconds)
VALUES ('TRK-002', '2026-12-07 10:00:00+00', '2026-12-07 10:01:00+00', 55)
ON CONFLICT (vehicle_id, window_start) DO UPDATE SET
    window_end   = EXCLUDED.window_end,
    idle_seconds = EXCLUDED.idle_seconds,
    updated_at   = now();

-- 3) Vehicle status (Abdelrahman). Written twice: the newer ping must win.
INSERT INTO vehicle_status (vehicle_id, event_time, lat, lon, speed_mph, ignition, is_idling)
VALUES ('TRK-003', '2026-12-07 10:00:00+00', 30.0444, 31.2357, 40.00, 'ON', false)
ON CONFLICT (vehicle_id) DO UPDATE SET
    event_time = EXCLUDED.event_time,
    lat        = EXCLUDED.lat,
    lon        = EXCLUDED.lon,
    speed_mph  = EXCLUDED.speed_mph,
    ignition   = EXCLUDED.ignition,
    is_idling  = EXCLUDED.is_idling,
    updated_at = now()
WHERE vehicle_status.event_time < EXCLUDED.event_time;   -- only a newer ping may replace the row

INSERT INTO vehicle_status (vehicle_id, event_time, lat, lon, speed_mph, ignition, is_idling)
VALUES ('TRK-003', '2026-12-07 10:00:01+00', 30.0450, 31.2360, 0.00, 'ON', true)
ON CONFLICT (vehicle_id) DO UPDATE SET
    event_time = EXCLUDED.event_time,
    lat        = EXCLUDED.lat,
    lon        = EXCLUDED.lon,
    speed_mph  = EXCLUDED.speed_mph,
    ignition   = EXCLUDED.ignition,
    is_idling  = EXCLUDED.is_idling,
    updated_at = now()
WHERE vehicle_status.event_time < EXCLUDED.event_time;   -- only a newer ping may replace the row

-- 3b) Late/replayed OLD ping arrives after the newer one: must be IGNORED (row keeps 10:00:01).
INSERT INTO vehicle_status (vehicle_id, event_time, lat, lon, speed_mph, ignition, is_idling)
VALUES ('TRK-003', '2026-12-07 09:59:00+00', 29.9000, 31.1000, 55.00, 'ON', false)
ON CONFLICT (vehicle_id) DO UPDATE SET
    event_time = EXCLUDED.event_time,
    lat        = EXCLUDED.lat,
    lon        = EXCLUDED.lon,
    speed_mph  = EXCLUDED.speed_mph,
    ignition   = EXCLUDED.ignition,
    is_idling  = EXCLUDED.is_idling,
    updated_at = now()
WHERE vehicle_status.event_time < EXCLUDED.event_time;

-- 4) Alert (Ram). Same alert_id written twice: must stay ONE row.
INSERT INTO alerts (alert_id, vehicle_id, driver_id, alert_type, value, threshold, unit, event_time, lat, lon)
VALUES ('TRK-001|SPEEDING|2026-12-07T10:02:00.000Z', 'TRK-001', 'DRV-001', 'SPEEDING', 70.0, 65.0, 'mph', '2026-12-07 10:02:00+00', 30.05, 31.24)
ON CONFLICT (alert_id) DO UPDATE SET
    value      = EXCLUDED.value,
    threshold  = EXCLUDED.threshold,
    unit       = EXCLUDED.unit,
    event_time = EXCLUDED.event_time,
    lat        = EXCLUDED.lat,
    lon        = EXCLUDED.lon;

INSERT INTO alerts (alert_id, vehicle_id, driver_id, alert_type, value, threshold, unit, event_time, lat, lon)
VALUES ('TRK-001|SPEEDING|2026-12-07T10:02:00.000Z', 'TRK-001', 'DRV-001', 'SPEEDING', 72.5, 65.0, 'mph', '2026-12-07 10:02:00+00', 30.05, 31.24)
ON CONFLICT (alert_id) DO UPDATE SET
    value      = EXCLUDED.value,
    threshold  = EXCLUDED.threshold,
    unit       = EXCLUDED.unit,
    event_time = EXCLUDED.event_time,
    lat        = EXCLUDED.lat,
    lon        = EXCLUDED.lon;

-- 5) Results
SELECT vehicle_id, window_start, miles, gallons, mpg FROM vehicle_mpg_window;
SELECT vehicle_id, window_start, idle_seconds FROM vehicle_idle_window;
SELECT vehicle_id, event_time, speed_mph, ignition, is_idling FROM vehicle_status;
SELECT alert_id, alert_type, value FROM alerts;