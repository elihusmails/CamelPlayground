CREATE TABLE IF NOT EXISTS quotes (
    id         BIGSERIAL PRIMARY KEY,
    text       TEXT         NOT NULL,
    author     VARCHAR(255) NOT NULL,
    tags       VARCHAR(1024) NOT NULL DEFAULT '',
    scraped_at TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_quotes_text_author UNIQUE (text, author)
);
