
-- =========================================================
-- MoveX - Warehouse Schema
-- PostgreSQL 16
-- =========================================================

CREATE SCHEMA IF NOT EXISTS warehouse;
CREATE SCHEMA IF NOT EXISTS metadata;
CREATE SCHEMA IF NOT EXISTS staging;


-- =========================================================
-- 1. DATE DIMENSION
-- =========================================================

DROP TABLE IF EXISTS warehouse.dim_date CASCADE;

CREATE TABLE warehouse.dim_date (
    date_key INTEGER PRIMARY KEY,

    full_date DATE NOT NULL UNIQUE,

    year SMALLINT GENERATED ALWAYS AS (
        EXTRACT(YEAR FROM full_date)::SMALLINT
    ) STORED,

    quarter SMALLINT GENERATED ALWAYS AS (
        EXTRACT(QUARTER FROM full_date)::SMALLINT
    ) STORED,

    month SMALLINT GENERATED ALWAYS AS (
        EXTRACT(MONTH FROM full_date)::SMALLINT
    ) STORED,

    month_name VARCHAR(10) GENERATED ALWAYS AS (
        CASE EXTRACT(MONTH FROM full_date)
            WHEN 1 THEN 'January'
            WHEN 2 THEN 'February'
            WHEN 3 THEN 'March'
            WHEN 4 THEN 'April'
            WHEN 5 THEN 'May'
            WHEN 6 THEN 'June'
            WHEN 7 THEN 'July'
            WHEN 8 THEN 'August'
            WHEN 9 THEN 'September'
            WHEN 10 THEN 'October'
            WHEN 11 THEN 'November'
            WHEN 12 THEN 'December'
        END
    ) STORED,

    day SMALLINT GENERATED ALWAYS AS (
        EXTRACT(DAY FROM full_date)::SMALLINT
    ) STORED,

    day_of_week SMALLINT GENERATED ALWAYS AS (
        EXTRACT(ISODOW FROM full_date)::SMALLINT
    ) STORED,

    day_name VARCHAR(10) GENERATED ALWAYS AS (
        CASE EXTRACT(ISODOW FROM full_date)
            WHEN 1 THEN 'Monday'
            WHEN 2 THEN 'Tuesday'
            WHEN 3 THEN 'Wednesday'
            WHEN 4 THEN 'Thursday'
            WHEN 5 THEN 'Friday'
            WHEN 6 THEN 'Saturday'
            WHEN 7 THEN 'Sunday'
        END
    ) STORED,

    week_of_year SMALLINT GENERATED ALWAYS AS (
        EXTRACT(WEEK FROM full_date)::SMALLINT
    ) STORED,

    is_weekend BOOLEAN GENERATED ALWAYS AS (
        EXTRACT(ISODOW FROM full_date) IN (6, 7)
    ) STORED,

    CONSTRAINT chk_dim_date_key
        CHECK (
            date_key = 0
            OR date_key = TO_CHAR(full_date, 'YYYYMMDD')::INTEGER
        )
);

-- =========================================================
-- 2. CUSTOMER DIMENSION
-- SCD Type 2
-- =========================================================
DROP TABLE IF EXISTS warehouse.dim_customer CASCADE;

CREATE TABLE warehouse.dim_customer (
    customer_key       BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    customer_id        VARCHAR(30) NOT NULL,
    first_name         VARCHAR(100),
    last_name          VARCHAR(100),
    email              VARCHAR(255),
    phone              VARCHAR(30),

    date_of_birth      DATE,
    membership_type    VARCHAR(30),
    account_status     VARCHAR(30),
    home_city          VARCHAR(100),

    effective_from     TIMESTAMP NOT NULL,
    effective_to       TIMESTAMP NOT NULL,

    is_current         BOOLEAN NOT NULL,

    created_at         TIMESTAMP NOT NULL,
    updated_at         TIMESTAMP NOT NULL,

    CONSTRAINT uq_dim_customer_version
        UNIQUE (customer_id, effective_from),

    CONSTRAINT chk_customer_dates
        CHECK (effective_to > effective_from)
);

CREATE UNIQUE INDEX uq_dim_customer_current
ON warehouse.dim_customer(customer_id)
WHERE is_current = TRUE;


-- =========================================================
-- 3. VEHICLE DIMENSION
-- SCD Type 2
-- =========================================================
DROP TABLE IF EXISTS warehouse.dim_vehicle CASCADE;

CREATE TABLE warehouse.dim_vehicle (
    vehicle_key          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    vehicle_id           VARCHAR(30) NOT NULL,
    registration_number  VARCHAR(50) NOT NULL,

    vehicle_type         VARCHAR(50) NOT NULL,
    manufacturer         VARCHAR(100),
    model                VARCHAR(100),
    manufacture_year     SMALLINT,
    fuel_type            VARCHAR(30),

    vehicle_status       VARCHAR(30),
    deployment_city      VARCHAR(100),

    commissioned_date    DATE,
    retired_date         DATE,

    effective_from       TIMESTAMP NOT NULL,
    effective_to         TIMESTAMP NOT NULL,

    is_current           BOOLEAN NOT NULL,

    created_at           TIMESTAMP NOT NULL,
    updated_at           TIMESTAMP NOT NULL,

    CONSTRAINT uq_dim_vehicle_version
        UNIQUE (vehicle_id, effective_from),

    CONSTRAINT uq_dim_vehicle_registration
        UNIQUE (registration_number, effective_from),

    CONSTRAINT chk_vehicle_dates
        CHECK (effective_to > effective_from),

    CONSTRAINT chk_vehicle_lifecycle
        CHECK (
            retired_date IS NULL
            OR commissioned_date IS NULL
            OR retired_date >= commissioned_date
        )
);

CREATE UNIQUE INDEX uq_dim_vehicle_current
ON warehouse.dim_vehicle(vehicle_id)
WHERE is_current = TRUE;


-- =========================================================
-- 4. LOCATION DIMENSION
-- SCD Type 2
-- =========================================================
DROP TABLE IF EXISTS warehouse.dim_location CASCADE;

CREATE TABLE warehouse.dim_location (
    location_key      BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    station_id        VARCHAR(50) NOT NULL,
    station_name      VARCHAR(255),

    latitude          DECIMAL(23, 20),
    longitude         DECIMAL(23, 20),

    effective_from    TIMESTAMP NOT NULL,
    effective_to      TIMESTAMP NOT NULL,

    is_current        BOOLEAN NOT NULL,

    created_at        TIMESTAMP NOT NULL,
    updated_at        TIMESTAMP NOT NULL,

    CONSTRAINT uq_dim_location_version
        UNIQUE (station_id, effective_from),

    CONSTRAINT chk_location_dates
        CHECK (effective_to > effective_from),

    CONSTRAINT chk_location_latitude
        CHECK (latitude IS NULL OR latitude BETWEEN -90 AND 90),

    CONSTRAINT chk_location_longitude
        CHECK (longitude IS NULL OR longitude BETWEEN -180 AND 180)
);

CREATE UNIQUE INDEX uq_dim_location_current
ON warehouse.dim_location(station_id)
WHERE is_current = TRUE;


-- =========================================================
-- 5. TRIP FACT TABLE
-- Grain: One row per source trip
-- =========================================================
DROP TABLE IF EXISTS warehouse.fact_trip CASCADE;

CREATE TABLE warehouse.fact_trip (
    trip_key             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    source_ride_id       VARCHAR(50) NOT NULL UNIQUE,

    customer_key         BIGINT,
    vehicle_key          BIGINT,

    start_location_key   BIGINT,
    end_location_key     BIGINT,

    date_key             INTEGER NOT NULL,

    started_at           TIMESTAMP NOT NULL,
    ended_at             TIMESTAMP NOT NULL,

    duration_minutes     DECIMAL(12, 3),
    distance_km          DECIMAL(12, 3),
    is_round_trip        SMALLINT,

    pipeline_run_id      VARCHAR(100) NOT NULL,

    CONSTRAINT fk_fact_trip_customer
        FOREIGN KEY (customer_key)
        REFERENCES warehouse.dim_customer(customer_key),

    CONSTRAINT fk_fact_trip_vehicle
        FOREIGN KEY (vehicle_key)
        REFERENCES warehouse.dim_vehicle(vehicle_key),

    CONSTRAINT fk_fact_trip_start_location
        FOREIGN KEY (start_location_key)
        REFERENCES warehouse.dim_location(location_key),

    CONSTRAINT fk_fact_trip_end_location
        FOREIGN KEY (end_location_key)
        REFERENCES warehouse.dim_location(location_key),

    CONSTRAINT fk_fact_trip_date
        FOREIGN KEY (date_key)
        REFERENCES warehouse.dim_date(date_key),

    CONSTRAINT chk_fact_trip_duration
        CHECK (duration_minutes IS NULL OR duration_minutes >= 0),

    CONSTRAINT chk_fact_trip_timestamps
        CHECK (ended_at >= started_at)
);


-- =========================================================
-- 6. INDEXES
-- =========================================================

CREATE INDEX idx_fact_trip_customer
    ON warehouse.fact_trip(customer_key);

CREATE INDEX idx_fact_trip_vehicle
    ON warehouse.fact_trip(vehicle_key);

CREATE INDEX idx_fact_trip_start_location
    ON warehouse.fact_trip(start_location_key);

CREATE INDEX idx_fact_trip_end_location
    ON warehouse.fact_trip(end_location_key);

CREATE INDEX idx_fact_trip_date
    ON warehouse.fact_trip(date_key);

CREATE INDEX idx_dim_customer_business_key
    ON warehouse.dim_customer(customer_id, is_current);

CREATE INDEX idx_dim_vehicle_business_key
    ON warehouse.dim_vehicle(vehicle_id, is_current);

CREATE INDEX idx_dim_location_business_key
    ON warehouse.dim_location(station_id, is_current);


-- =========================================================
-- 7. PIPELINE AUDIT
-- =========================================================
DROP TABLE IF EXISTS metadata.pipeline_audit CASCADE;

CREATE TABLE metadata.pipeline_audit (

    -- Generated by PostgreSQL
    pipeline_run_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    -- Pipeline identification
    pipeline_name VARCHAR(100) NOT NULL,

    -- Airflow execution reference
    airflow_run_id VARCHAR(250) UNIQUE NOT NULL,

    -- Execution timestamps
    run_started_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    run_completed_at TIMESTAMPTZ,

    -- Aggregated pipeline-level metrics
    input_record_count BIGINT,
    valid_record_count BIGINT,
    warning_record_count BIGINT,
    rejected_record_count BIGINT,

    -- Execution status
    status VARCHAR(30) NOT NULL DEFAULT 'RUNNING',

    -- Data quality information
    highest_dq_severity VARCHAR(30),

    -- Failure information
    error_message TEXT,

    CONSTRAINT chk_pipeline_run_status
        CHECK (status IN ('RUNNING', 'SUCCESS', 'FAILED')),

    CONSTRAINT chk_pipeline_run_counts
        CHECK (
            COALESCE(input_record_count, 0) >= 0
            AND COALESCE(valid_record_count, 0) >= 0
            AND COALESCE(warning_record_count, 0) >= 0
            AND COALESCE(rejected_record_count, 0) >= 0
        ),

    CONSTRAINT chk_pipeline_run_dates
        CHECK (
            run_completed_at IS NULL
            OR run_completed_at >= run_started_at
        )
);


CREATE TABLE IF NOT EXISTS staging.stg_customer_scd2 (
    pipeline_run_id VARCHAR(100) NOT NULL,
    action_type VARCHAR(10) NOT NULL,
    customer_id VARCHAR(30) NOT NULL,
    first_name VARCHAR(100),
    last_name VARCHAR(100),
    email VARCHAR(255),
    phone VARCHAR(30),
    date_of_birth DATE,
    membership_type VARCHAR(30),
    account_status VARCHAR(30),
    home_city VARCHAR(100),
    effective_from TIMESTAMP,
    CONSTRAINT chk_customer_scd2_action
        CHECK (action_type IN ('INSERT', 'EXPIRE'))
);

CREATE TABLE IF NOT EXISTS staging.stg_customer_incoming (
    pipeline_run_id VARCHAR(100) NOT NULL,
    customer_id VARCHAR(30) NOT NULL
);

CREATE TABLE IF NOT EXISTS staging.stg_vehicle_scd2 (
    pipeline_run_id VARCHAR(100) NOT NULL,
    action_type VARCHAR(10) NOT NULL,
    vehicle_id VARCHAR(30) NOT NULL,
    registration_number VARCHAR(50),
    vehicle_type VARCHAR(50),
    manufacturer VARCHAR(100),
    model VARCHAR(100),
    manufacture_year SMALLINT,
    fuel_type VARCHAR(30),
    vehicle_status VARCHAR(30),
    deployment_city VARCHAR(100),
    commissioned_date    DATE,
    retired_date         DATE,
    effective_from TIMESTAMP,
    CONSTRAINT chk_customer_scd2_action
        CHECK (action_type IN ('INSERT', 'EXPIRE'))
);

CREATE TABLE IF NOT EXISTS staging.stg_vehicle_incoming (
    pipeline_run_id VARCHAR(100) NOT NULL,
    vehicle_id VARCHAR(30) NOT NULL
);

CREATE TABLE IF NOT EXISTS staging.stg_location_scd2 (
    pipeline_run_id VARCHAR(100) NOT NULL,
    action_type VARCHAR(10) NOT NULL,
    station_id VARCHAR(50) NOT NULL,
    station_name VARCHAR(255),
    latitude DECIMAL(23, 20),
    longitude DECIMAL(23, 20),
    effective_from TIMESTAMP,
    CONSTRAINT chk_location_scd2_action
        CHECK (action_type IN ('INSERT', 'EXPIRE'))
);

CREATE TABLE IF NOT EXISTS staging.stg_location_incoming (
    pipeline_run_id VARCHAR(100) NOT NULL,
    station_id VARCHAR(30) NOT NULL
);

CREATE TABLE IF NOT EXISTS staging.stg_date_incoming (
    pipeline_run_id VARCHAR(100) NOT NULL,
    date_key INTEGER NOT NULL,
    full_date DATE NOT NULL
);

CREATE TABLE IF NOT EXISTS staging.stg_context_incoming (
    pipeline_run_id VARCHAR(100) NOT NULL,
    ride_id VARCHAR(50) NOT NULL,
    customer_id VARCHAR(30),
    vehicle_id VARCHAR(30),
    start_station_id VARCHAR(50),
    end_station_id VARCHAR(50),
    start_effective_date timestamp,
    end_effective_date timestamp,
    is_new BOOLEAN
);