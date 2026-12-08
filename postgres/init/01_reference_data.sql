BEGIN;
CREATE TABLE IF NOT EXISTS stations (
    station_id text PRIMARY KEY,
    name text NOT NULL,
    latitude numeric(7,4) NOT NULL CHECK (latitude BETWEEN -90 AND 90),
    longitude numeric(7,4) NOT NULL CHECK (longitude BETWEEN -180 AND 180),
    network text NOT NULL
);

-- NOAA station metadata: https://www.ncei.noaa.gov/cdo-web/datasets/LCD/stations/WBAN:54808/detail
INSERT INTO stations (station_id, name, latitude, longitude, network)
VALUES ('54808', 'Champaign 9 SW', 40.0528, -88.3729, 'USCRN')
ON CONFLICT (station_id) DO UPDATE SET
    name = EXCLUDED.name, latitude = EXCLUDED.latitude,
    longitude = EXCLUDED.longitude, network = EXCLUDED.network;
COMMIT;
