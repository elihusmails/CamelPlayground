package com.elihusmails.camelplayground.iss;

import java.util.List;

import io.micrometer.core.instrument.MeterRegistry;
import org.apache.camel.CamelContext;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class IssConfiguration {

    /** The counters the ISS routes increment. */
    public static final List<String> COUNTERS = List.of(
        "iss.positions.published", "iss.positions.tracked", "iss.positions.duplicates", "iss.fetch.failures");

    /** Registers the counters at 0 on startup, for the reason given in QuotesConfiguration. */
    @Bean
    public ApplicationRunner registerIssCounters(MeterRegistry meters, CamelContext camelContext) {
        return args -> COUNTERS.forEach(name ->
            meters.counter(name, "camelContext", camelContext.getName()));
    }
}
