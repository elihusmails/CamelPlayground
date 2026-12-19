package com.elihusmails.camelplayground.quotes;

import java.util.List;

import javax.sql.DataSource;

import io.micrometer.core.instrument.MeterRegistry;
import org.apache.camel.CamelContext;

import org.apache.camel.processor.idempotent.jdbc.JdbcMessageIdRepository;
import org.apache.camel.spi.IdempotentRepository;
import org.springframework.boot.ApplicationRunner;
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
    /** The counters the routes increment with the micrometer: component. */
    public static final List<String> COUNTERS = List.of(
        "quotes.published", "quotes.duplicates", "quotes.pages.scraped",
        "quotes.saved", "quotes.dead.lettered");

    /**
     * Registers the routes' counters at 0 on startup. Otherwise each one appears only
     * when first incremented, and Prometheus, which has never seen it at 0, takes
     * that first value as where it started: increase() over the first scrape is 0.
     * The tag matches the one camel-micrometer gives its counters, so these are the
     * same meters the routes increment, not a second set.
     */
    @Bean
    public ApplicationRunner registerQuoteCounters(MeterRegistry meters, CamelContext camelContext) {
        return args -> COUNTERS.forEach(name ->
            meters.counter(name, "camelContext", camelContext.getName()));
    }

    @Bean
    public IdempotentRepository publishedQuotes(DataSource dataSource) {
        JdbcMessageIdRepository repository = new JdbcMessageIdRepository(dataSource, PUBLISHED_QUOTES);
        // schema.sql creates the table, so the repository need not try to
        repository.setCreateTableIfNotExists(false);
        return repository;
    }
}
