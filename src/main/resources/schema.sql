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
