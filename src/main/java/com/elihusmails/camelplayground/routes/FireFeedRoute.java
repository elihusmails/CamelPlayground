package com.elihusmails.camelplayground.routes;

import java.util.List;

import com.elihusmails.camelplayground.fires.FireDetection;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.camel.Exchange;
import org.apache.camel.Message;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.camel.component.micrometer.MicrometerConstants;
import org.apache.camel.spi.IdempotentRepository;
import org.apache.camel.support.DefaultMessage;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/**
 * Producer side of the fires pipeline: every 15 minutes, GET NASA FIRMS's file of
 * the past 24 hours' fire detections and publish the new ones to the fires topic.
 *
 * This is the busy pipeline: a fetch can hold 10,000 new detections (100,000 with
 * VIIRS). Sent one exchange at a time, each send would wait for the broker's
 * acknowledgement before the next began. Instead the new detections go to the Kafka
 * endpoint as one exchange whose body is a list of messages: Camel hands every
 * record to the Kafka producer at once, and the producer groups them into batches
 * per partition (up to producerBatchSize bytes, waiting up to lingerMs for a batch
 * to fill) and compresses each batch (compressionCodec) before sending it.
 *
 * Each record is still keyed by its detection id, which spreads them evenly over
 * the topic's partitions. Fires need no ordering, so nothing is lost by that, and
 * PersistFireRoute reads the partitions with three consumers in parallel.
 */
@Component
public class FireFeedRoute extends RouteBuilder {

    public static final String ROUTE_ID = "fire-feed";

    private static final JsonMapper JSON = JsonMapper.builder().build();

    private final IdempotentRepository publishedFires;
    private final MeterRegistry meters;

    public FireFeedRoute(@Qualifier("publishedFires") IdempotentRepository publishedFires, MeterRegistry meters) {
        this.publishedFires = publishedFires;
        this.meters = meters;
    }

    @Override
    public void configure() {
        from("timer:fires?period={{fires.period:900000}}&delay={{fires.delay:5000}}")
            .routeId(ROUTE_ID)
            .autoStartup("{{fires.enabled:true}}")
            .setHeader(Exchange.HTTP_METHOD, constant("GET"))
            .to("{{fires.feed-url}}").id("fetch-fires")
            .convertBodyTo(String.class)
            .removeHeaders("*")
            .bean("fireFeedParser", "parse")
            .process(this::keepNew)
            .log("FIRMS file lists ${variable.listed} detections, ${body.size()} new")
            .filter(simple("${body.size()} > 0"))
                .setVariable("fires", body())
                .process(FireFeedRoute::toRecords)
                .to("{{fires.publish-uri}}").id("publish-fires")
                // Only now, with every record acknowledged, remember them as published
                .process(this::rememberPublished)
                .setHeader(MicrometerConstants.HEADER_COUNTER_INCREMENT, simple("${variable.fires.size()}"))
                .to("micrometer:counter:fires.published")
                .removeHeader(MicrometerConstants.HEADER_COUNTER_INCREMENT)
                .to("micrometer:counter:fires.batches")
            .end();
    }

    /** Keeps the detections not published before; counts the rest as duplicates. */
    @SuppressWarnings("unchecked")
    private void keepNew(Exchange exchange) {
        List<FireDetection> listed = exchange.getIn().getBody(List.class);
        List<FireDetection> fresh = listed.stream().filter(f -> !publishedFires.contains(f.id())).toList();
        exchange.setVariable("listed", listed.size());
        meters.counter("fires.duplicates", "camelContext", exchange.getContext().getName())
            .increment(listed.size() - fresh.size());
        exchange.getIn().setBody(fresh);
    }

    /** The body becomes one Message per detection: its JSON, keyed by its id. */
    @SuppressWarnings("unchecked")
    static void toRecords(Exchange exchange) {
        List<FireDetection> fires = exchange.getIn().getBody(List.class);
        List<Message> records = fires.stream().map(fire -> {
            Message record = new DefaultMessage(exchange.getContext());
            record.setHeader(KafkaConstants.KEY, fire.id());
            record.setBody(JSON.writeValueAsString(fire));
            return record;
        }).toList();
        exchange.getIn().setBody(records);
    }

    @SuppressWarnings("unchecked")
    private void rememberPublished(Exchange exchange) {
        exchange.getVariable("fires", List.class).forEach(f -> publishedFires.add(((FireDetection) f).id()));
    }
}
