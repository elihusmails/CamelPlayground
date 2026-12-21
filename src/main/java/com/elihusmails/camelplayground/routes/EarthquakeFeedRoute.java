package com.elihusmails.camelplayground.routes;

import org.apache.camel.Exchange;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.camel.spi.IdempotentRepository;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;

/**
 * Producer side of the earthquakes pipeline: on a timer, GET the USGS GeoJSON feed,
 * parse it into Earthquake objects, and publish each new event, and each new
 * revision of an event, to Kafka as Avro (see EarthquakeAvro).
 *
 * The feed lists every event of the past day each time, so most of each fetch has
 * been seen before. An idempotent consumer keyed by {@code id@updated} lets through
 * only what has not: a new event, or a revision of a known one (USGS revises events,
 * for example once a seismologist has reviewed the magnitude). The keys live in
 * Postgres, like the quotes' ones.
 *
 * Messages are keyed by event id, so every revision of one event goes to the same
 * partition and is consumed in order.
 *
 * The first message written registers the Avro schema in Schema Registry, under the
 * subject earthquakes-value, if it isn't there already; if the registry refuses it
 * as incompatible with the versions before, nothing is published.
 */
@Component
public class EarthquakeFeedRoute extends RouteBuilder {

    public static final String ROUTE_ID = "earthquake-feed";

    private final IdempotentRepository publishedEarthquakes;

    public EarthquakeFeedRoute(@Qualifier("publishedEarthquakes") IdempotentRepository publishedEarthquakes) {
        this.publishedEarthquakes = publishedEarthquakes;
    }

    @Override
    public void configure() {
        from("timer:earthquakeFeed?period={{earthquakes.period:60000}}&delay={{earthquakes.delay:5000}}")
            .routeId(ROUTE_ID)
            .autoStartup("{{earthquakes.enabled:true}}")
            .setHeader(Exchange.HTTP_METHOD, constant("GET"))
            .to("{{earthquakes.feed-url}}").id("fetch-feed")
            .convertBodyTo(String.class)
            .bean("earthquakeFeedParser", "parse")
            .log("Feed lists ${body.size()} earthquakes")
            .split(body())
                .idempotentConsumer(simple("${body.revisionKey()}"), publishedEarthquakes)
                        .skipDuplicate(false)
                        .id("skip-published-earthquakes")
                    .filter(exchangeProperty(Exchange.DUPLICATE_MESSAGE).isEqualTo(true))
                        .to("micrometer:counter:earthquakes.duplicates")
                        .stop()
                    .end()
                    .log("New earthquake or revision: M ${body.magnitude()} ${body.place()} (${body.id()})")
                    .setHeader(KafkaConstants.KEY, simple("${body.id()}"))
                    .bean("earthquakeAvro", "serialize").id("serialize-earthquake")
                    .to("{{earthquakes.publish-uri}}").id("publish-earthquake")
                    .to("micrometer:counter:earthquakes.published")
                .end() // idempotent consumer
            .end(); // split
    }
}
