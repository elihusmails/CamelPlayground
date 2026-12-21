package com.elihusmails.camelplayground.routes;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.concurrent.atomic.AtomicReference;

import com.elihusmails.camelplayground.quotes.Fixtures;
import com.elihusmails.camelplayground.earthquakes.Earthquake;
import com.elihusmails.camelplayground.earthquakes.EarthquakeAvro;
import org.apache.camel.CamelContext;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.builder.AdviceWith;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.camel.component.mock.MockEndpoint;
import org.apache.camel.spi.IdempotentRepository;
import org.apache.camel.test.spring.junit6.CamelSpringBootTest;
import org.apache.camel.test.spring.junit6.UseAdviceWith;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;

/**
 * The feed route on its own: the timer, the HTTP call and the publish step are
 * swapped out with AdviceWith. The idempotent repository is the real JDBC one, on H2.
 */
@CamelSpringBootTest
@SpringBootTest(properties = "earthquakes.period=55555")
@UseAdviceWith
class EarthquakeFeedRouteTest {

    /** What the fake fetch returns: the saved feed, unless a test changes it. */
    private static final AtomicReference<String> feed = new AtomicReference<>();

    @Autowired
    private CamelContext camelContext;

    @Autowired
    private ProducerTemplate producer;

    @Autowired
    private EarthquakeAvro avro;

    @Autowired
    @Qualifier("publishedEarthquakes")
    private IdempotentRepository publishedEarthquakes;

    private MockEndpoint publish;

    @BeforeEach
    void setUp() throws Exception {
        if (!camelContext.getStatus().isStarted()) {
            AdviceWith.adviceWith(camelContext, EarthquakeFeedRoute.ROUTE_ID, route -> {
                route.replaceFromWith("direct:fetch-earthquakes");
                route.weaveById("fetch-feed").replace()
                    .process(exchange -> exchange.getMessage().setBody(feed.get()));
                route.weaveById("publish-earthquake").replace().to("mock:publish-earthquake");
            });
            camelContext.start();
            // earthquakes.enabled=false in tests, so start this route explicitly
            camelContext.getRouteController().startRoute(EarthquakeFeedRoute.ROUTE_ID);
        }
        publishedEarthquakes.clear();
        feed.set(Fixtures.read(Fixtures.EARTHQUAKES_FEED));
        MockEndpoint.resetMocks(camelContext);
        publish = camelContext.getEndpoint("mock:publish-earthquake", MockEndpoint.class);
    }

    @Test
    void publishesEachEarthquakeAsAvroKeyedByEventId() {
        producer.sendBody("direct:fetch-earthquakes", null);

        assertThat(publish.getExchanges()).extracting(e -> e.getIn().getHeader(KafkaConstants.KEY))
            .containsExactly("us7000u78j", "pr71541838", "ci41592288");
        byte[] message = publish.getExchanges().getFirst().getIn().getBody(byte[].class);
        // Schema Registry's format: a 0 byte, then the schema's id
        assertThat(message[0]).isZero();
        Earthquake first = avro.deserialize(message);
        assertThat(first.id()).isEqualTo("us7000u78j");
        assertThat(first.magnitude()).isEqualTo(5.7);
        assertThat(first.longitude()).isEqualTo(130.4188);
        assertThat(first.time()).isEqualTo("2026-12-19T06:03:01.622Z");
    }

    @Test
    void anUnchangedFeedPublishesNothingTheSecondTime() {
        producer.sendBody("direct:fetch-earthquakes", null);
        producer.sendBody("direct:fetch-earthquakes", null);

        assertThat(publish.getExchanges()).hasSize(3);
    }

    @Test
    void aRevisedEventIsPublishedAgain() {
        producer.sendBody("direct:fetch-earthquakes", null);
        publish.reset();

        // USGS reviews the California event: new magnitude, new updated time
        feed.set(feed.get()
            .replace("\"mag\": 1.09", "\"mag\": 1.2")
            .replace("\"updated\": 1797687059086", "\"updated\": 1797690000000"));
        producer.sendBody("direct:fetch-earthquakes", null);

        assertThat(publish.getExchanges()).hasSize(1);
        Earthquake revised = avro.deserialize(publish.getExchanges().getFirst().getIn().getBody(byte[].class));
        assertThat(revised.id()).isEqualTo("ci41592288");
        assertThat(revised.magnitude()).isEqualTo(1.2);
    }
}
