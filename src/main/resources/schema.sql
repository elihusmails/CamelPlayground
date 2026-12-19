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
