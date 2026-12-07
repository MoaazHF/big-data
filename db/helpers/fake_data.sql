-- Clear test rows (the vehicles table is NOT touched)
TRUNCATE vehicle_mpg_window, vehicle_idle_window, vehicle_status, alerts;

-- MPG windows (NULL mpg = truck was stopped)
INSERT INTO vehicle_mpg_window (vehicle_id, window_start, window_end, miles, gallons, mpg) VALUES
('TRK-001', '2026-12-07 10:00:00+00', '2026-12-07 10:05:00+00', 3.000, 0.5000, 6.00),
('TRK-001', '2026-12-07 10:01:00+00', '2026-12-07 10:06:00+00', 3.500, 0.5000, 7.00),
('TRK-002', '2026-12-07 10:00:00+00', '2026-12-07 10:05:00+00', 4.000, 0.4000, 10.00),
('TRK-002', '2026-12-07 10:01:00+00', '2026-12-07 10:06:00+00', 4.200, 0.4000, 10.50),
('TRK-003', '2026-12-07 10:00:00+00', '2026-12-07 10:05:00+00', 2.000, 0.4000, 5.00),
('TRK-004', '2026-12-07 10:00:00+00', '2026-12-07 10:05:00+00', 0.000, 0.1000, NULL),
('TRK-005', '2026-12-07 10:00:00+00', '2026-12-07 10:05:00+00', 5.000, 0.5000, 10.00);

-- Idle windows (1 minute each, idle_seconds between 0 and 60)
INSERT INTO vehicle_idle_window (vehicle_id, window_start, window_end, idle_seconds) VALUES
('TRK-001', '2026-12-07 10:00:00+00', '2026-12-07 10:01:00+00', 60),
('TRK-001', '2026-12-07 10:01:00+00', '2026-12-07 10:02:00+00', 60),
('TRK-002', '2026-12-07 10:00:00+00', '2026-12-07 10:01:00+00', 20),
('TRK-003', '2026-12-07 10:00:00+00', '2026-12-07 10:01:00+00', 60),
('TRK-003', '2026-12-07 10:01:00+00', '2026-12-07 10:02:00+00', 45),
('TRK-004', '2026-12-07 10:00:00+00', '2026-12-07 10:01:00+00', 60),
('TRK-005', '2026-12-07 10:00:00+00', '2026-12-07 10:01:00+00', 10);

-- Last known position of each vehicle
INSERT INTO vehicle_status (vehicle_id, event_time, lat, lon, speed_mph, ignition, is_idling) VALUES
('TRK-001', '2026-12-07 10:06:00+00', 30.0444, 31.2357, 35.00, 'ON', false),
('TRK-002', '2026-12-07 10:06:00+00', 30.0131, 31.2089, 50.00, 'ON', false),
('TRK-003', '2026-12-07 10:06:00+00', 30.0626, 31.2497, 0.00, 'ON', true),
('TRK-004', '2026-12-07 10:06:00+00', 30.0100, 31.2000, 0.00, 'ON', true),
('TRK-005', '2026-12-07 10:06:00+00', 30.0600, 31.3300, 60.00, 'ON', false);
ON CONFLICT (vehicle_id) DO UPDATE SET ... updated_at = now()
WHERE vehicle_status.event_time < EXCLUDED.event_time;

-- Alerts (note: two of them are in a different hour, 11:xx)
INSERT INTO alerts (alert_id, vehicle_id, driver_id, alert_type, value, threshold, unit, event_time, lat, lon) VALUES
('TRK-001|SPEEDING|2026-12-07T10:02:00.000Z',       'TRK-001', 'DRV-001', 'SPEEDING',       70.0, 65.0, 'mph',     '2026-12-07 10:02:00+00', 30.0510, 31.2440),
('TRK-001|HARSH_BRAKING|2026-12-07T10:03:00.000Z',  'TRK-001', 'DRV-001', 'HARSH_BRAKING',  -4.0, -3.5, 'mps2',    '2026-12-07 10:03:00+00', 30.0520, 31.2450),
('TRK-002|SPEEDING|2026-12-07T10:02:00.000Z',       'TRK-002', 'DRV-002', 'SPEEDING',       68.0, 65.0, 'mph',     '2026-12-07 10:02:00+00', 30.0131, 31.2089),
('TRK-003|EXCESSIVE_IDLE|2026-12-07T10:00:00.000Z', 'TRK-003', 'DRV-003', 'EXCESSIVE_IDLE', 65.0, 60.0, 'seconds', '2026-12-07 10:00:00+00', 30.0626, 31.2497),
('TRK-004|EXCESSIVE_IDLE|2026-12-07T10:00:00.000Z', 'TRK-004', 'DRV-004', 'EXCESSIVE_IDLE', 70.0, 60.0, 'seconds', '2026-12-07 10:00:00+00', 30.0100, 31.2000),
('TRK-005|SPEEDING|2026-12-07T11:15:00.000Z',       'TRK-005', 'DRV-005', 'SPEEDING',       72.0, 65.0, 'mph',     '2026-12-07 11:15:00+00', 30.0600, 31.3300),
('TRK-005|HARSH_BRAKING|2026-12-07T11:20:00.000Z',  'TRK-005', 'DRV-005', 'HARSH_BRAKING',  -3.8, -3.5, 'mps2',    '2026-12-07 11:20:00+00', 30.0610, 31.3310);