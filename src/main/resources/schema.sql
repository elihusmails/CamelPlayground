CREATE TABLE IF NOT EXISTS quotes (
    id         BIGSERIAL PRIMARY KEY,
    text       TEXT         NOT NULL,
    author     VARCHAR(255) NOT NULL,
    tags       VARCHAR(1024) NOT NULL DEFAULT '',
    scraped_at TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_quotes_text_author UNIQUE (text, author)
);

-- Camel's JdbcMessageIdRepository: the keys of quotes the scrape route has
-- already published (see QuotesConfiguration). Same layout Camel would create.
CREATE TABLE IF NOT EXISTS CAMEL_MESSAGEPROCESSED (
    processorName VARCHAR(255) NOT NULL,
    messageId     VARCHAR(100) NOT NULL,
    createdAt     TIMESTAMP,
    PRIMARY KEY (processorName, messageId)
);

-- Earthquakes from the USGS feed: the latest revision of each event (see
-- PersistEarthquakeRoute). Plain longitude/latitude columns, so the map's
-- bounding-box filter is simple SQL that runs on H2 in the unit tests too.
CREATE TABLE IF NOT EXISTS earthquakes (
    id             VARCHAR(32)              PRIMARY KEY,
    magnitude      DOUBLE PRECISION,
    magnitude_type VARCHAR(16),
    place          VARCHAR(255),
    occurred_at    TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at     TIMESTAMP WITH TIME ZONE NOT NULL,
    longitude      DOUBLE PRECISION         NOT NULL,
    latitude       DOUBLE PRECISION         NOT NULL,
    depth_km       DOUBLE PRECISION,
    status         VARCHAR(16),
    event_type     VARCHAR(32),
    url            VARCHAR(255),
    alert          VARCHAR(8),
    tsunami        BOOLEAN                  NOT NULL DEFAULT FALSE
);
CREATE INDEX IF NOT EXISTS ix_earthquakes_occurred_at ON earthquakes (occurred_at);
CREATE INDEX IF NOT EXISTS ix_earthquakes_position ON earthquakes (latitude, longitude);

-- Active weather alerts from the NWS (see PersistWeatherAlertRoute): a row per
-- alert, deleted when its tombstone arrives from the compacted weather-alerts
-- topic. geometry is GeoJSON text; west/south/east/north box it, for the map's
-- bounding-box filter. VARCHAR with no length is unlimited text on both Postgres and H2.
CREATE TABLE IF NOT EXISTS weather_alerts (
    id              VARCHAR(255)             PRIMARY KEY,
    event_name      VARCHAR(128)             NOT NULL,
    headline        VARCHAR(512),
    severity        VARCHAR(16)              NOT NULL,
    certainty       VARCHAR(16),
    urgency         VARCHAR(16),
    area_desc       VARCHAR,
    sender_name     VARCHAR(128),
    sent            TIMESTAMP WITH TIME ZONE NOT NULL,
    effective       TIMESTAMP WITH TIME ZONE,
    onset           TIMESTAMP WITH TIME ZONE,
    expires         TIMESTAMP WITH TIME ZONE NOT NULL,
    ends            TIMESTAMP WITH TIME ZONE,
    message_type    VARCHAR(16),
    description     VARCHAR,
    instruction     VARCHAR,
    zones           VARCHAR,
    geometry        VARCHAR,
    geometry_source VARCHAR(8),
    west            DOUBLE PRECISION,
    south           DOUBLE PRECISION,
    east            DOUBLE PRECISION,
    north           DOUBLE PRECISION
);

-- The outlines of NWS zones, simplified, fetched once each (see WeatherZones).
-- geometry is null for a zone the NWS gave no outline for.
CREATE TABLE IF NOT EXISTS weather_zones (
    id         VARCHAR(255)             PRIMARY KEY,
    name       VARCHAR(255),
    geometry   VARCHAR,
    fetched_at TIMESTAMP WITH TIME ZONE NOT NULL
);

-- Fire detections from NASA FIRMS (see PersistFireRoute), kept for fires.keep-hours
-- (see FirePurgeRoute). id is made from the satellite, time and position.
CREATE TABLE IF NOT EXISTS fires (
    id           VARCHAR(64)              PRIMARY KEY,
    latitude     DOUBLE PRECISION         NOT NULL,
    longitude    DOUBLE PRECISION         NOT NULL,
    acquired_at  TIMESTAMP WITH TIME ZONE NOT NULL,
    satellite    VARCHAR(8)               NOT NULL,
    instrument   VARCHAR(8)               NOT NULL,
    confidence   VARCHAR(8),
    brightness_k DOUBLE PRECISION,
    frp_mw       DOUBLE PRECISION,
    day_night    VARCHAR(1)
);
CREATE INDEX IF NOT EXISTS ix_fires_acquired_at ON fires (acquired_at);
CREATE INDEX IF NOT EXISTS ix_fires_position ON fires (latitude, longitude);
