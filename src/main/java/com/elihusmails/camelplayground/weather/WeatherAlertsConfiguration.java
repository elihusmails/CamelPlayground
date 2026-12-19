package com.elihusmails.camelplayground.weather;

import java.util.List;

import io.micrometer.core.instrument.MeterRegistry;
import org.apache.camel.CamelContext;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class WeatherAlertsConfiguration {

    /** The counters the weather alert routes increment. */
    public static final List<String> COUNTERS = List.of(
        "weather.alerts.published", "weather.alerts.ended", "weather.alerts.saved", "weather.alerts.deleted",
        "weather.alerts.dead.lettered", "weather.zones.fetched", "weather.zones.failed");

    /** Registers the counters at 0 on startup, for the reason given in QuotesConfiguration. */
    @Bean
    public ApplicationRunner registerWeatherAlertCounters(MeterRegistry meters, CamelContext camelContext) {
        return args -> COUNTERS.forEach(name ->
            meters.counter(name, "camelContext", camelContext.getName()));
    }
}
