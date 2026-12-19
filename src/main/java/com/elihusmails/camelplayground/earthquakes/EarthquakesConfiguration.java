package com.elihusmails.camelplayground.earthquakes;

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
public class EarthquakesConfiguration {

    /** Name the feed route's entries are stored under in the repository table. */
    public static final String PUBLISHED_EARTHQUAKES = "published-earthquakes";

    /** The counters the earthquake routes increment. */
    public static final List<String> COUNTERS = List.of(
        "earthquakes.published", "earthquakes.duplicates", "earthquakes.saved",
        "earthquakes.dead.lettered");

    /**
     * Remembers which revisions of which events the feed route has published (keys
     * are "id@updated"), so each fetch of the feed sends only new events and new
     * revisions. Same table as the quotes' repository, under a name of its own.
     */
    @Bean
    public IdempotentRepository publishedEarthquakes(DataSource dataSource) {
        JdbcMessageIdRepository repository = new JdbcMessageIdRepository(dataSource, PUBLISHED_EARTHQUAKES);
        repository.setCreateTableIfNotExists(false);
        return repository;
    }

    /** Registers the counters at 0 on startup, for the reason given in QuotesConfiguration. */
    @Bean
    public ApplicationRunner registerEarthquakeCounters(MeterRegistry meters, CamelContext camelContext) {
        return args -> COUNTERS.forEach(name ->
            meters.counter(name, "camelContext", camelContext.getName()));
    }
}
