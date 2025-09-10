{{ config(
    materialized='table',
    alias='SAMPLE_ADDRESSES_123',
    unique_key = 'full_address'
)}}
-- SELECT
--     a.full_address,
--     a.COUNTRY,
--     a.gsl,
--     flattened_data.value:location:feature:geometry:coordinates[0]::FLOAT AS longitude,
--     flattened_data.value:location:feature:geometry:coordinates[1]::FLOAT AS latitude,
-- FROM (SELECT full_address, COUNTRY, GEO_ADDRESSING.V1.GEOCODE_SINGLE_LINE(full_address, COUNTRY) AS GSL 
--         FROM (select concat(address,' ',apt_unit, ' ', mail_stop, ' ', city,' ',state,' ',zip) as full_address, country from HELIX_DB_RAW_DEV.RAW_EPIC_CLARITY_BKP.sample_addresses)) a,
-- lateral flatten(input => a.gsl:response.results) as flattened_data
WITH base AS (
    SELECT
        name,
        address,
        apt_unit,
        mail_stop,
        city,
        state,
        zip,
        country,
        latitude,
        longitude,
        TRIM(CONCAT(address, ' ', apt_unit, ' ', mail_stop, ' ', city, ' ', state, ' ', zip)) AS full_address
    FROM HELIX_DB_RAW_DEV.RAW_EPIC_CLARITY_BKP.sample_addresses
),

needs_geocode AS (
    SELECT *
    FROM base
    WHERE latitude IS NULL OR longitude IS NULL
),
 
already_geocoded AS (
    SELECT
        name,
        address,
        apt_unit,
        mail_stop,
        city,
        state,
        zip,
        country,
        latitude,
        longitude,
        full_address
    FROM base
    WHERE latitude IS NOT NULL AND longitude IS NOT NULL
),

update_lat_long AS (
    SELECT
        b.name,
        b.address,
        b.apt_unit,
        b.mail_stop,
        b.city,
        b.state,
        b.zip,
        b.country,
        b.full_address,
        a.latitude,
        a.longitude
    FROM already_geocoded a
    JOIN needs_geocode b
        ON a.full_address = b.full_address
),


fetch_lat_long AS (
    SELECT
        b.*
    FROM needs_geocode b
    WHERE NOT EXISTS (
        SELECT 1
        FROM already_geocoded a
        WHERE a.full_address = b.full_address
    )
),


geocoded AS (
    SELECT
        a.name,
        a.address,
        a.apt_unit,
        a.mail_stop,
        a.city,
        a.state,
        a.zip,
        a.country,
        a.full_address,
        flattened_data.value:location:feature:geometry:coordinates[0]::FLOAT AS longitude,
        flattened_data.value:location:feature:geometry:coordinates[1]::FLOAT AS latitude
    FROM (
        SELECT
            name,
            address,
            apt_unit,
            mail_stop,
            city,
            state,
            zip,
            country,
            concat(address,' ',apt_unit, ' ', mail_stop, ' ', city,' ',state,' ',zip) as full_address,
            GEO_ADDRESSING.V1.GEOCODE_SINGLE_LINE(
                concat(address,' ',apt_unit, ' ', mail_stop, ' ', city,' ',state,' ',zip),
                country
            ) AS gsl
        FROM fetch_lat_long
    ) a,
    lateral flatten(input => a.gsl:response.results) as flattened_data
)

SELECT
    name,
    address,
    apt_unit,
    mail_stop,
    city,
    state,
    zip,
    country,
    latitude,
    longitude
FROM update_lat_long

UNION ALL

SELECT
    name,
    address,
    apt_unit,
    mail_stop,
    city,
    state,
    zip,
    country,
    latitude,
    longitude
FROM geocoded