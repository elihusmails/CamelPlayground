package com.elihusmails.camelplayground.quotes;

import javax.sql.DataSource;

import org.apache.camel.processor.idempotent.jdbc.JdbcMessageIdRepository;
import org.apache.camel.spi.IdempotentRepository;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class QuotesConfiguration {

    /** Name the scrape route's entries are stored under in the repository table. */
    public static final String PUBLISHED_QUOTES = "published-quotes";

    /**
     * Remembers which quotes the scrape route has already published, so a later
     * scrape of the same page sends only new ones. Kept in Postgres (the
     * CAMEL_MESSAGEPROCESSED table in schema.sql), so it survives restarts.
     */
    @Bean
    public IdempotentRepository publishedQuotes(DataSource dataSource) {
        JdbcMessageIdRepository repository = new JdbcMessageIdRepository(dataSource, PUBLISHED_QUOTES);
        // schema.sql creates the table, so the repository need not try to
        repository.setCreateTableIfNotExists(false);
        return repository;
    }
}
