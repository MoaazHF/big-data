-- Project 18 schema. Matches docs/contract.md v1.0. All Spark writes are upserts on the PK.

CREATE TABLE IF NOT EXISTS vehicles (
    vehicle_id   VARCHAR(7)  PRIMARY KEY,
    vehicle_type VARCHAR(5)  NOT NULL CHECK (vehicle_type IN ('TRUCK', 'BUS')),
    driver_id    VARCHAR(16) NOT NULL,
    depot        VARCHAR(32) NOT NULL
);

CREATE TABLE IF NOT EXISTS vehicle_mpg_window (
    vehicle_id   VARCHAR(7)    NOT NULL REFERENCES vehicles(vehicle_id),
    window_start TIMESTAMPTZ   NOT NULL,
    window_end   TIMESTAMPTZ   NOT NULL,
    miles        NUMERIC(10,3) NOT NULL,
    gallons      NUMERIC(10,4) NOT NULL,
    mpg          NUMERIC(8,2),              -- NULL when stopped (see contract §7)
    updated_at   TIMESTAMPTZ   NOT NULL DEFAULT now(),
    PRIMARY KEY (vehicle_id, window_start)
);

CREATE TABLE IF NOT EXISTS vehicle_idle_window (
    vehicle_id   VARCHAR(7)  NOT NULL REFERENCES vehicles(vehicle_id),
    window_start TIMESTAMPTZ NOT NULL,
    window_end   TIMESTAMPTZ NOT NULL,
    idle_seconds INT         NOT NULL CHECK (idle_seconds BETWEEN 0 AND 60),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (vehicle_id, window_start)
);

CREATE TABLE IF NOT EXISTS vehicle_status (
    vehicle_id  VARCHAR(7)   PRIMARY KEY REFERENCES vehicles(vehicle_id),
    event_time  TIMESTAMPTZ  NOT NULL,
    lat         DOUBLE PRECISION NOT NULL,
    lon         DOUBLE PRECISION NOT NULL,
    speed_mph   NUMERIC(6,2) NOT NULL,
    ignition    VARCHAR(3)   NOT NULL,
    is_idling   BOOLEAN      NOT NULL,
    updated_at  TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS alerts (
    alert_id    VARCHAR(80)  PRIMARY KEY,
    vehicle_id  VARCHAR(7)   NOT NULL REFERENCES vehicles(vehicle_id),
    driver_id   VARCHAR(16)  NOT NULL,
    alert_type  VARCHAR(16)  NOT NULL CHECK (alert_type IN ('SPEEDING', 'HARSH_BRAKING', 'EXCESSIVE_IDLE')),
    value       DOUBLE PRECISION NOT NULL,
    threshold   DOUBLE PRECISION NOT NULL,
    unit        VARCHAR(8)   NOT NULL,
    event_time  TIMESTAMPTZ  NOT NULL,
    lat         DOUBLE PRECISION NOT NULL,
    lon         DOUBLE PRECISION NOT NULL,
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_mpg_time    ON vehicle_mpg_window (window_start);
CREATE INDEX IF NOT EXISTS idx_idle_time   ON vehicle_idle_window (window_start);
CREATE INDEX IF NOT EXISTS idx_alerts_time ON alerts (event_time);
CREATE INDEX IF NOT EXISTS idx_alerts_veh  ON alerts (vehicle_id, alert_type);
