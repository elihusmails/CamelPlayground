package com.elihusmails.camelplayground.routes;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import com.elihusmails.camelplayground.quotes.Fixtures;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.camel.CamelContext;
import org.apache.camel.Message;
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
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * The fire routes on their own. The feed route's timer and HTTP call are swapped
 * out, and in unit tests it publishes to mock:publish-fires, where a fetch arrives
 * as one exchange holding a list of records. The persist route consumes single
 * records from direct:fires, as it would from Kafka.
 */
@CamelSpringBootTest
@SpringBootTest(properties = "fires.period=77771")
@UseAdviceWith
class FireRoutesTest {

    private static final AtomicReference<String> file = new AtomicReference<>();

    @Autowired
    private CamelContext camelContext;

    @Autowired
    private ProducerTemplate producer;

    @Autowired
    @Qualifier("publishedFires")
    private IdempotentRepository publishedFires;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private MeterRegistry meters;

    private MockEndpoint publish;
    private MockEndpoint deadLetters;

    @BeforeEach
    void setUp() throws Exception {
        if (!camelContext.getStatus().isStarted()) {
            AdviceWith.adviceWith(camelContext, FireFeedRoute.ROUTE_ID, route -> {
                route.replaceFromWith("direct:fetch-fires");
                route.weaveById("fetch-fires").replace().process(e -> e.getMessage().setBody(file.get()));
            });
            AdviceWith.adviceWith(camelContext, FirePurgeRoute.ROUTE_ID, route ->
                route.replaceFromWith("direct:purge-fires"));
            camelContext.start();
            camelContext.getRouteController().startRoute(FireFeedRoute.ROUTE_ID);
            camelContext.getRouteController().startRoute(FirePurgeRoute.ROUTE_ID);
        }
        publishedFires.clear();
        jdbc.update("DELETE FROM fires");
        file.set(Fixtures.read(Fixtures.FIRES_MODIS));
        MockEndpoint.resetMocks(camelContext);
        publish = camelContext.getEndpoint("mock:publish-fires", MockEndpoint.class);
        deadLetters = camelContext.getEndpoint("mock:fire-dead-letter", MockEndpoint.class);
    }

    @Test
    void publishesAFetchAsOneBatchOfRecordsKeyedByDetection() {
        producer.sendBody("direct:fetch-fires", null);

        assertThat(publish.getExchanges()).hasSize(1);
        List<Message> records = records(0);
        assertThat(records).extracting(m -> m.getHeader(KafkaConstants.KEY)).containsExactly(
            "A 2026-12-18T00:26Z -13.80311,49.28132", "A 2026-12-18T00:26Z -13.81927,49.26951",
            "A 2026-12-18T07:39Z -21.01662,129.96426", "A 2026-12-18T00:15Z 31.27599,48.14037",
            "A 2026-12-18T00:17Z 25.17113,52.88216");
        assertThat(records.get(2).getBody(String.class))
            .contains("\"frpMw\":1087.61").contains("\"acquiredAt\":\"2026-12-18T07:39:00Z\"");
    }

    @Test
    void publishesOnlyNewDetectionsOnTheNextFetch() {
        producer.sendBody("direct:fetch-fires", null);
        double duplicates = count("fires.duplicates");

        // The next file has the same detections, and one more
        file.set(Fixtures.read(Fixtures.FIRES_MODIS)
            + "-33.86,151.21,320.5,1,1,2026-12-18,0300,T,80,6.1NRT,295.1,25.4,D\n");
        producer.sendBody("direct:fetch-fires", null);

        assertThat(publish.getExchanges()).hasSize(2);
        assertThat(records(1)).extracting(m -> m.getHeader(KafkaConstants.KEY))
            .containsExactly("T 2026-12-18T03:00Z -33.86,151.21");
        assertThat(count("fires.duplicates")).isEqualTo(duplicates + 5);

        // An unchanged file publishes nothing at all
        producer.sendBody("direct:fetch-fires", null);
        assertThat(publish.getExchanges()).hasSize(2);
    }

    @Test
    void savesEachDetectionOnce() {
        producer.sendBody("direct:fetch-fires", null);
        records(0).forEach(record -> producer.sendBody("direct:fires", record.getBody()));
        double saved = count("fires.saved");

        // Delivered again, as after a restart: nothing changes
        records(0).forEach(record -> producer.sendBody("direct:fires", record.getBody()));

        assertThat(jdbc.queryForObject("SELECT count(*) FROM fires", Integer.class)).isEqualTo(5);
        assertThat(jdbc.queryForObject("SELECT frp_mw FROM fires WHERE id = ?", Double.class,
            "A 2026-12-18T07:39Z -21.01662,129.96426")).isEqualTo(1087.61);
        assertThat(count("fires.saved")).isEqualTo(saved);
        assertThat(deadLetters.getExchanges()).isEmpty();
    }

    @Test
    void deadLettersADetectionThatCanNeverBeSaved() {
        producer.sendBody("direct:fires", "not JSON");
        producer.sendBody("direct:fires", """
            {"id":"x","latitude":95,"longitude":0,"acquiredAt":"2026-12-18T00:00:00Z","satellite":"A",\
            "instrument":"MODIS"}""");

        assertThat(deadLetters.getExchanges()).hasSize(2);
    }

    @Test
    void purgesDetectionsOlderThanTheirKeep() {
        save("old", Instant.now().minus(Duration.ofHours(73)));
        save("new", Instant.now().minus(Duration.ofHours(71)));

        producer.sendBody("direct:purge-fires", null);

        assertThat(jdbc.queryForList("SELECT id FROM fires", String.class)).containsExactly("new");
    }

    private void save(String id, Instant acquiredAt) {
        producer.sendBody("direct:fires", """
            {"id":"%s","latitude":1,"longitude":2,"acquiredAt":"%s","satellite":"A","instrument":"MODIS",\
            "confidence":"50","brightnessK":300,"frpMw":10,"dayNight":"D"}""".formatted(id, acquiredAt));
    }

    @SuppressWarnings("unchecked")
    private List<Message> records(int exchange) {
        return publish.getExchanges().get(exchange).getIn().getBody(List.class);
    }

    private double count(String counter) {
        return meters.get(counter).counter().count();
    }
}
