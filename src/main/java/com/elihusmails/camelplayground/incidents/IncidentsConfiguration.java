package com.elihusmails.camelplayground.incidents;

import java.util.List;

import io.micrometer.core.instrument.MeterRegistry;
import org.apache.camel.CamelContext;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class IncidentsConfiguration {

    /** The counters the incident and incident alert routes increment. */
    public static final List<String> COUNTERS = List.of(
        "incidents.published", "incidents.ended", "incidents.skipped", "incidents.saved", "incidents.deleted",
        "incidents.dead.lettered", "incident.alerts.raised", "incident.alerts.ended",
        "incident.alerts.dead.lettered");

    /** Registers the counters at 0 on startup, for the reason given in QuotesConfiguration. */
    @Bean
    public ApplicationRunner registerIncidentCounters(MeterRegistry meters, CamelContext camelContext) {
        return args -> COUNTERS.forEach(name ->
            meters.counter(name, "camelContext", camelContext.getName()));
    }
}
