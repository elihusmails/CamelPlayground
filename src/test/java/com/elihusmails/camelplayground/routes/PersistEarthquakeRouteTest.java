package com.elihusmails.camelplayground.routes;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.Map;

import com.elihusmails.camelplayground.earthquakes.Earthquake;
import com.elihusmails.camelplayground.earthquakes.EarthquakeAvro;
import org.apache.camel.CamelContext;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.component.mock.MockEndpoint;
import org.apache.camel.test.spring.junit6.CamelSpringBootTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * The persist route with its real MERGE, on H2 (which has MERGE, unlike INSERT ...
 * ON CONFLICT): messages go straight to direct:earthquakes, dead letters to a mock.
 * The messages are real Avro, their schema in an in-memory Schema Registry.
 * EarthquakesStreamingIT runs the same against Kafka and Postgres.
 */
@CamelSpringBootTest
@SpringBootTest(properties = "earthquakes.period=66666")
class PersistEarthquakeRouteTest {

    @Autowired
    private CamelContext camelContext;

    @Autowired
    private ProducerTemplate producer;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private EarthquakeAvro avro;

    private MockEndpoint deadLetter;

    @BeforeEach
    void setUp() {
        jdbc.update("DELETE FROM earthquakes");
        MockEndpoint.resetMocks(camelContext);
        deadLetter = camelContext.getEndpoint("mock:earthquake-dead-letter", MockEndpoint.class);
    }

    @Test
    void savesANewEarthquake() {
        producer.sendBody("direct:earthquakes", avro.serialize(quake("e1", 4.2, "2026-12-19T10:00:00Z")));

        Map<String, Object> row = jdbc.queryForMap("SELECT * FROM earthquakes WHERE id = 'e1'");
        assertThat(row)
            .containsEntry("magnitude", 4.2)
            .containsEntry("longitude", -117.25)
            .containsEntry("latitude", 34.0)
            .containsEntry("status", "automatic")
            .containsEntry("tsunami", false)
            .containsEntry("felt", 12);
        assertThat(deadLetter.getExchanges()).isEmpty();
    }

    @Test
    void aLaterRevisionReplacesTheSavedOneAndAnEarlierOneChangesNothing() {
        producer.sendBody("direct:earthquakes", avro.serialize(quake("e2", 4.2, "2026-12-19T10:00:00Z")));
        producer.sendBody("direct:earthquakes", avro.serialize(quake("e2", 4.5, "2026-12-19T11:00:00Z")));
        // Out of date: delivered late, or again
        producer.sendBody("direct:earthquakes", avro.serialize(quake("e2", 3.9, "2026-12-19T10:30:00Z")));

        assertThat(jdbc.queryForObject("SELECT count(*) FROM earthquakes", Integer.class)).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT magnitude FROM earthquakes WHERE id = 'e2'", Double.class))
            .isEqualTo(4.5);
    }

    @Test
    void anEarthquakeWithNoPositionIsDeadLettered() {
        Earthquake e3 = quake("e3", 2.0, "2026-12-19T10:00:00Z");
        byte[] noPosition = avro.serialize(new Earthquake(e3.id(), e3.magnitude(), e3.magnitudeType(), e3.place(),
            e3.time(), e3.updated(), e3.longitude(), null, e3.depthKm(), e3.status(), e3.type(), e3.url(),
            e3.alert(), e3.tsunami(), e3.felt()));
        producer.sendBody("direct:earthquakes", noPosition);

        assertThat(jdbc.queryForObject("SELECT count(*) FROM earthquakes", Integer.class)).isZero();
        assertThat(deadLetter.getExchanges()).hasSize(1);
        // The message as it came, bytes and all
        assertThat(deadLetter.getExchanges().getFirst().getIn().getBody(byte[].class)).isEqualTo(noPosition);
        assertThat(deadLetter.getExchanges().getFirst().getIn().getHeader(DeadLetterRoute.ERROR_HEADER, String.class))
            .contains("InvalidEarthquakeException").contains("no valid position");
    }

    @Test
    void aMessageThatIsNotAvroIsDeadLettered() {
        // Such as a JSON earthquake from before the topic moved to Avro
        String json = "{\"id\":\"e4\",\"magnitude\":4.2}";
        producer.sendBody("direct:earthquakes", json);

        assertThat(deadLetter.getExchanges()).extracting(e -> e.getIn().getBody(String.class)).containsExactly(json);
        assertThat(deadLetter.getExchanges().getFirst().getIn().getHeader(DeadLetterRoute.ERROR_HEADER, String.class))
            .contains("UnreadableMessageException").contains("Not an Avro message");
    }

    @Test
    void aMessageWrittenWithASchemaTheRegistryDoesNotHaveIsDeadLettered() {
        // The magic byte, then schema id 32767, which nothing registered
        producer.sendBody("direct:earthquakes", new byte[] {0, 0, 0, 0x7f, (byte) 0xff, 2, 4, 6});

        assertThat(deadLetter.getExchanges()).hasSize(1);
        assertThat(deadLetter.getExchanges().getFirst().getIn().getHeader(DeadLetterRoute.ERROR_HEADER, String.class))
            .contains("schema 32767, which Schema Registry doesn't have");
    }

    /** An earthquake as the feed route would publish it. */
    static Earthquake quake(String id, double magnitude, String updated) {
        return new Earthquake(id, magnitude, "ml", "Near Loma Linda, CA", Instant.parse("2026-12-19T09:59:00Z"),
            Instant.parse(updated), -117.25, 34.0, 11.6, "automatic", "earthquake", null, null, false, 12);
    }
}
