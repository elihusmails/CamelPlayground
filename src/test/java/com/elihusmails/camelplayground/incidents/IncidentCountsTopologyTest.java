package com.elihusmails.camelplayground.incidents;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Properties;

import com.elihusmails.camelplayground.quotes.Fixtures;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The Kafka Streams topology on TopologyTestDriver, which runs it in the test
 * thread with no broker: records piped in come out at once, and the state stores
 * can be read. The incidents are the fixture page's, made up, on 2026-12-20:
 * in Utica at 3:05, 4:31 and 4:35 pm Eastern, in Rome at 4:22, Yorkville at 4:10
 * and Floyd at 3:58.
 */
class IncidentCountsTopologyTest {

    private static final Instant NOW = Instant.parse("2026-12-20T21:50:00Z");
    private static final Instant FOUR_PM = Instant.parse("2026-12-20T21:00:00Z");
    private static final Instant THREE_PM = Instant.parse("2026-12-20T20:00:00Z");

    private TopologyTestDriver driver;
    private TestInputTopic<String, Incident> incidents;
    private TestOutputTopic<String, IncidentCount> counts;
    private List<Incident> page;

    @BeforeEach
    void startTopology() {
        Properties config = new Properties();
        config.put(StreamsConfig.APPLICATION_ID_CONFIG, "test-incident-counts");
        config.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "unused:9092");
        config.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0);
        driver = new TopologyTestDriver(IncidentCountsTopology.build(new IncidentCountsTopology.Settings(
            "incidents", "incident-counts", Duration.ofHours(1), Duration.ofHours(2), Duration.ofHours(48))), config);
        JsonSerde<Incident> incidentSerde = new JsonSerde<>(Incident.class);
        incidents = driver.createInputTopic("incidents", new StringSerializer(), incidentSerde.serializer());
        counts = driver.createOutputTopic("incident-counts", new StringDeserializer(),
            new JsonSerde<>(IncidentCount.class).deserializer());
        // Oldest first, as the feed route publishes them
        page = new IncidentPageParser().parse(Fixtures.read(Fixtures.INCIDENTS_PAGE)).incidents().stream()
            .sorted(Comparator.comparing(Incident::createdAt)).toList();
    }

    @AfterEach
    void stopTopology() {
        driver.close();
    }

    @Test
    void countsIncidentsPerTownPerHourByWhenTheyWereCreated() {
        page.forEach(this::publish);

        assertThat(stored()).extracting(c -> c.town() + " " + c.windowStart() + " " + c.count()).containsExactly(
            // Newest hour first, busiest town first
            "UTICA " + FOUR_PM + " 2",
            "ROME INSIDE " + FOUR_PM + " 1",
            "YORKVILLE VILLAGE " + FOUR_PM + " 1",
            "FLOYD " + THREE_PM + " 1",
            "UTICA " + THREE_PM + " 1");
    }

    @Test
    void putsEachCountAtTheMeanPositionOfItsIncidents() {
        page.forEach(this::publish);

        IncidentCount utica = stored().getFirst();
        assertThat(utica.latitude()).isCloseTo((43.0841 + 43.0952) / 2, org.assertj.core.data.Offset.offset(1e-9));
        assertThat(utica.windowEnd()).isEqualTo(FOUR_PM.plus(Duration.ofHours(1)));
    }

    @Test
    void anIncidentPublishedAgainIsCountedOnce() {
        page.forEach(this::publish);
        Incident first = page.getLast();

        // More agencies sent: the feed publishes it again, and a repeat delivery comes too
        Incident changed = new Incident(first.id(), first.sequenceNo(), first.createdAt(), first.status(), first.type(),
            first.agencies() + ", Utica Fire Department", first.location(), first.town(), first.category(),
            first.latitude(), first.longitude());
        publish(changed);
        publish(changed);

        assertThat(stored()).filteredOn(c -> c.town().equals("UTICA")).extracting(IncidentCount::count)
            .containsExactly(2L, 1L);
    }

    @Test
    void aClosedIncidentStaysCounted() {
        page.forEach(this::publish);

        incidents.pipeInput(page.getFirst().id(), null, NOW);

        assertThat(stored()).extracting(IncidentCount::count).containsExactly(2L, 1L, 1L, 1L, 1L);
    }

    @Test
    void anIncidentLaterThanTheGraceIsDropped() {
        page.forEach(this::publish);
        // Stream time is now 4:35 pm. Grace is 2 hours, so the 2 pm window closed at 5 pm:
        // still open. The 1 pm window closed at 4 pm: an incident from then is too late
        publish(incident("2026-1", "2026-12-20T19:30:00Z", "UTICA"));
        publish(incident("2026-2", "2026-12-20T18:30:00Z", "UTICA"));

        assertThat(stored()).extracting(c -> c.town() + " " + c.windowStart())
            .contains("UTICA 2026-12-20T19:00:00Z")
            .doesNotContain("UTICA 2026-12-20T18:00:00Z");
    }

    @Test
    void publishesEveryChangeToATallyToTheOutputTopic() {
        page.forEach(this::publish);

        List<KeyValue<String, IncidentCount>> updates = counts.readKeyValuesToList();
        assertThat(updates).extracting(kv -> kv.key).containsExactly(
            "UTICA@" + THREE_PM, "FLOYD@" + THREE_PM, "YORKVILLE VILLAGE@" + FOUR_PM, "ROME INSIDE@" + FOUR_PM,
            "UTICA@" + FOUR_PM, "UTICA@" + FOUR_PM);
        // The last one: Utica's 4 pm tally, after its second incident
        assertThat(updates.getLast().value.count()).isEqualTo(2);
    }

    @Test
    void queriesCanAskForFewerHoursOrOneTown() {
        page.forEach(this::publish);

        assertThat(read(IncidentCountQuery.parse("1", null))).extracting(IncidentCount::town)
            .containsExactly("UTICA", "ROME INSIDE", "YORKVILLE VILLAGE");
        assertThat(read(IncidentCountQuery.parse(null, "utica"))).extracting(IncidentCount::count)
            .containsExactly(2L, 1L);
    }

    private void publish(Incident incident) {
        incidents.pipeInput(incident.id(), incident, NOW);
    }

    private List<IncidentCount> stored() {
        return read(IncidentCountQuery.parse(null, null));
    }

    private List<IncidentCount> read(IncidentCountQuery query) {
        return IncidentCounts.read(driver.getWindowStore(IncidentCountsTopology.STORE), query, NOW);
    }

    private static Incident incident(String sequenceNo, String created, String town) {
        Instant at = Instant.parse(created);
        return new Incident(Incident.idOf(sequenceNo, at), sequenceNo, at, "In Progress", "ALARM POLICE",
            "Utica Police Department", "GENESEE ST, " + town, town, IncidentCategory.POLICE, 43.1, -75.2);
    }
}
