package com.elihusmails.camelplayground.fires;

import java.util.List;

import io.micrometer.core.instrument.MeterRegistry;
import org.apache.camel.CamelContext;
import org.apache.camel.spi.IdempotentRepository;
import org.apache.camel.support.processor.idempotent.MemoryIdempotentRepository;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class FiresConfiguration {

    /** The counters the fire routes increment. */
    public static final List<String> COUNTERS = List.of(
        "fires.published", "fires.duplicates", "fires.batches", "fires.saved", "fires.purged",
        "fires.dead.lettered");

    /**
     * Remembers which detections the feed route has published, so each fetch of the
     * 24-hour file sends only the new ones. Unlike the quotes' and earthquakes'
     * repositories this one is in memory, a least-recently-used cache: a day's MODIS
     * file has about 10,000 detections, and keeping every key ever seen in Postgres
     * would grow without end. The cost: after a restart the whole file is published
     * once more, and the persist route's MERGE ignores what it already has.
     */
    @Bean
    public IdempotentRepository publishedFires(@Value("${fires.remembered:250000}") int remembered) {
        return MemoryIdempotentRepository.memoryIdempotentRepository(remembered);
    }

    /** Registers the counters at 0 on startup, for the reason given in QuotesConfiguration. */
    @Bean
    public ApplicationRunner registerFireCounters(MeterRegistry meters, CamelContext camelContext) {
        return args -> COUNTERS.forEach(name ->
            meters.counter(name, "camelContext", camelContext.getName()));
    }
}
