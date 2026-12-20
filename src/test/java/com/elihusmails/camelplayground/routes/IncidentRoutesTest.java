package com.elihusmails.camelplayground.routes;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import com.elihusmails.camelplayground.quotes.Fixtures;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.camel.CamelContext;
import org.apache.camel.Exchange;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.builder.AdviceWith;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.camel.component.mock.MockEndpoint;
import org.apache.camel.test.spring.junit6.CamelSpringBootTest;
import org.apache.camel.test.spring.junit6.UseAdviceWith;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * The incident routes together, with the 911 Center's page faked by the fixture
 * (made-up incidents in the real page's markup). The feed route publishes to
 * mock:publish-incidents in unit tests; each test hands what it published to both
 * consumers, as Kafka would to two consumer groups: the persist route on
 * direct:incidents and the alert route on direct:incident-alerts.
 *
 * Of the fixture's eight rows, six are open incidents; one has no position and
 * one is broken. Two are serious: a cardiac arrest (Priority Dispatch level E)
 * and a structure fire.
 */
@CamelSpringBootTest
@SpringBootTest
@UseAdviceWith
class IncidentRoutesTest {

    private static final String CARDIAC_ARREST = "2026-00041001@2026-12-20T21:35:00Z";
    private static final String STRUCTURE_FIRE = "2026-00024010@2026-12-20T21:22:00Z";
    private static final String NOISE = "2026-00041000@2026-12-20T21:31:00Z";

    /** What the fake fetch returns. */
    private static final AtomicReference<String> page = new AtomicReference<>();

    @Autowired
    private CamelContext camelContext;

    @Autowired
    private ProducerTemplate producer;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private MeterRegistry meters;

    private MockEndpoint published;
    private MockEndpoint deadLetters;
    private MockEndpoint alertDeadLetters;

    @BeforeEach
    void setUp() throws Exception {
        if (!camelContext.getStatus().isStarted()) {
            AdviceWith.adviceWith(camelContext, IncidentFeedRoute.ROUTE_ID, route -> {
                route.replaceFromWith("direct:fetch-incidents");
                route.weaveById("fetch-incidents").replace()
                    .process(exchange -> exchange.getMessage().setBody(page.get()));
            });
            camelContext.start();
            camelContext.getRouteController().startRoute(IncidentFeedRoute.ROUTE_ID);
        }
        jdbc.update("DELETE FROM incidents");
        jdbc.update("DELETE FROM incident_alerts");
        page.set(Fixtures.read(Fixtures.INCIDENTS_PAGE));
        MockEndpoint.resetMocks(camelContext);
        published = camelContext.getEndpoint("mock:publish-incidents", MockEndpoint.class);
        deadLetters = camelContext.getEndpoint("mock:incident-dead-letter", MockEndpoint.class);
        alertDeadLetters = camelContext.getEndpoint("mock:incident-alert-dead-letter", MockEndpoint.class);
    }

    @Test
    void publishesEachOpenIncidentOldestFirst() {
        double skipped = count("incidents.skipped");

        fetch();

        assertThat(keys()).containsExactly(
            "2026-00041002@2026-12-20T20:05:00Z", "2026-00016900@2026-12-20T20:58:00Z",
            "2026-00000530@2026-12-20T21:10:00Z",
            STRUCTURE_FIRE, NOISE, CARDIAC_ARREST);
        assertThat(count("incidents.skipped")).isEqualTo(skipped + 2);
        String json = published.getExchanges().getLast().getIn().getBody(String.class);
        assertThat(json).contains("\"type\":\"09E01-CARDIAC ARREST\"", "\"town\":\"UTICA\"",
            "\"category\":\"MEDICAL\"");
    }

    @Test
    void savesWhatItPublishesAndPublishesNothingAgainUntilItChanges() {
        fetch();
        deliver();
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM incidents", Integer.class)).isEqualTo(6);
        Map<String, Object> fire = jdbc.queryForMap("SELECT * FROM incidents WHERE id = ?", STRUCTURE_FIRE);
        assertThat(fire.get("town")).isEqualTo("ROME INSIDE");
        assertThat(fire.get("category")).isEqualTo("FIRE");

        published.reset();
        fetch();
        assertThat(published.getExchanges()).isEmpty();

        // Another agency sent to the noise complaint: published again, and saved as it is now
        String html = page.get();
        int row = html.indexOf("2026-00041000");
        int agencies = html.indexOf("Utica Police Department", row);
        page.set(html.substring(0, agencies) + "Utica Police Department, Oneida County Sheriff"
            + html.substring(agencies + "Utica Police Department".length()));
        fetch();
        assertThat(keys()).contains(NOISE);
        deliver();
        assertThat(jdbc.queryForObject("SELECT agencies FROM incidents WHERE id = ?", String.class, NOISE))
            .isEqualTo("Utica Police Department, Oneida County Sheriff");
    }

    @Test
    void anIncidentNoLongerListedIsTombstonedAndDeleted() {
        fetch();
        deliver();
        double ended = count("incidents.ended");

        published.reset();
        page.set(withoutRow(page.get(), "2026-00041000"));
        fetch();

        assertThat(keys()).containsExactly(NOISE);
        assertThat(published.getExchanges().getFirst().getIn().getBody()).isNull();
        assertThat(count("incidents.ended")).isEqualTo(ended + 1);
        deliver();
        assertThat(jdbc.queryForList("SELECT id FROM incidents", String.class)).hasSize(5).doesNotContain(NOISE);
    }

    @Test
    void raisesAnAlertForEachSeriousIncidentOnce() {
        double raised = count("incident.alerts.raised");

        fetch();
        deliver();
        deliver(); // a redelivery, as at-least-once allows

        List<Map<String, Object>> alerts = jdbc.queryForList("SELECT * FROM incident_alerts ORDER BY id");
        assertThat(alerts).extracting(a -> a.get("id")).containsExactly(STRUCTURE_FIRE, CARDIAC_ARREST);
        assertThat(alerts).extracting(a -> a.get("reason"))
            .containsExactly("Serious call type", "Priority Dispatch level E");
        assertThat(alerts).allSatisfy(a -> assertThat(a.get("ended_at")).isNull());
        assertThat(count("incident.alerts.raised")).isEqualTo(raised + 2);
    }

    @Test
    void anAlertIsMarkedEndedWhenItsIncidentCloses() {
        fetch();
        deliver();
        double ended = count("incident.alerts.ended");

        // The fire closes, and so does the noise complaint, which had no alert
        long closedAt = 1_766_268_000_000L;
        for (String id : List.of(STRUCTURE_FIRE, NOISE)) {
            producer.sendBodyAndHeaders("direct:incident-alerts", null,
                Map.of(KafkaConstants.KEY, id, KafkaConstants.TIMESTAMP, closedAt));
        }

        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM incident_alerts WHERE ended_at IS NOT NULL",
            Integer.class)).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT ended_at IS NULL FROM incident_alerts WHERE id = ?",
            Boolean.class, CARDIAC_ARREST)).isTrue();
        assertThat(count("incident.alerts.ended")).isEqualTo(ended + 1);
        assertThat(alertDeadLetters.getExchanges()).isEmpty();
    }

    @Test
    void deadLettersAnIncidentThatCanNeverBeSaved() {
        for (String endpoint : List.of("direct:incidents", "direct:incident-alerts")) {
            producer.sendBodyAndHeader(endpoint, "not JSON", KafkaConstants.KEY, "x");
            producer.sendBodyAndHeader(endpoint, "{\"id\":\"no-time\",\"type\":\"09E01-CARDIAC ARREST\"}",
                KafkaConstants.KEY, "no-time");
        }

        assertThat(deadLetters.getExchanges()).hasSize(2);
        assertThat(alertDeadLetters.getExchanges()).hasSize(2);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM incidents", Integer.class)).isZero();
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM incident_alerts", Integer.class)).isZero();
    }

    @Test
    void aPageWithNoTableIsAnErrorAndPublishesNothing() {
        fetch();
        deliver();
        published.reset();

        page.set(Fixtures.read(Fixtures.INCIDENTS_PAGE_NO_TABLE));
        Exchange result = producer.send("direct:fetch-incidents", exchange -> { });

        // Not read as "every incident closed": that would tombstone them all
        assertThat(result.getException()).hasMessageStartingWith("No incident table on the page");
        assertThat(published.getExchanges()).isEmpty();
    }

    private void fetch() {
        producer.sendBody("direct:fetch-incidents", null);
    }

    /** Hands each message published since the last reset to both consumer groups' routes. */
    private void deliver() {
        for (Exchange message : published.getExchanges()) {
            Object key = message.getIn().getHeader(KafkaConstants.KEY);
            Object body = message.getIn().getBody();
            producer.sendBodyAndHeader("direct:incidents", body, KafkaConstants.KEY, key);
            producer.sendBodyAndHeader("direct:incident-alerts", body, KafkaConstants.KEY, key);
        }
    }

    private List<Object> keys() {
        return published.getExchanges().stream().map(e -> e.getIn().getHeader(KafkaConstants.KEY)).toList();
    }

    private double count(String counter) {
        return meters.get(counter).counter().count();
    }

    /** The page with the row of one sequence number taken out. */
    private static String withoutRow(String html, String sequenceNo) {
        var document = org.jsoup.Jsoup.parse(html);
        document.select("tbody > tr").stream()
            .filter(row -> row.text().contains(sequenceNo))
            .findFirst().orElseThrow().remove();
        return document.outerHtml();
    }
}
