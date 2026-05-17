-- NYC Taxi trips table (raw ingested data)
CREATE TABLE IF NOT EXISTS taxi_trips (
    id                  SERIAL PRIMARY KEY,
    vendor_id           INTEGER,
    pickup_datetime     TIMESTAMP,
    dropoff_datetime    TIMESTAMP,
    passenger_count     INTEGER,
    trip_distance       FLOAT,
    pickup_location_id  INTEGER,
    dropoff_location_id INTEGER,
    payment_type        INTEGER,
    fare_amount         FLOAT,
    tip_amount          FLOAT,
    total_amount        FLOAT,
    ingested_at         TIMESTAMP DEFAULT NOW()
);

-- Daily summary table (aggregated reporting)
CREATE TABLE IF NOT EXISTS daily_summary (
    id              SERIAL PRIMARY KEY,
    trip_date       DATE UNIQUE,
    total_trips     INTEGER,
    avg_fare        FLOAT,
    avg_distance    FLOAT,
    avg_tip         FLOAT,
    total_revenue   FLOAT,
    created_at      TIMESTAMP DEFAULT NOW()
);

-- Sync status table (CDC pattern — mirrors Finrep)
CREATE TABLE IF NOT EXISTS sync_status (
    id              SERIAL PRIMARY KEY,
    flow_name       VARCHAR(100),
    status          VARCHAR(20),
    rows_processed  INTEGER,
    started_at      TIMESTAMP,
    finished_at     TIMESTAMP
);