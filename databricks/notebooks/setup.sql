CREATE SCHEMA IF NOT EXISTS workspace.ztm_raw;
CREATE VOLUME IF NOT EXISTS workspace.ztm_raw.landing;
GRANT USE CATALOG ON CATALOG workspace TO `{group}`;
GRANT USE SCHEMA ON SCHEMA workspace.ztm_raw TO `{group}`;
GRANT READ VOLUME ON VOLUME workspace.ztm_raw.landing TO `{group}`;
CREATE OR REPLACE TABLE workspace.ztm_raw.bronze_gps AS
SELECT lastUpdate, explode(vehicles) AS vehicle
FROM read_files('/Volumes/workspace/ztm_raw/landing/endpoint=gps_positions/',
                format => 'json', multiLine => true, recursiveFileLookup => true);
CREATE OR REPLACE TABLE workspace.ztm_raw.silver_gps AS
SELECT vehicle.vehicleId AS vehicle_id, try_cast(vehicle.generated AS TIMESTAMP) AS generated
FROM workspace.ztm_raw.bronze_gps WHERE vehicle.vehicleId IS NOT NULL;
GRANT SELECT ON TABLE workspace.ztm_raw.silver_gps TO `{group}`;
