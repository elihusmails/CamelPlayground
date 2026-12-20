package com.elihusmails.camelplayground.incidents;

import java.time.Duration;
import java.time.Instant;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.processor.TimestampExtractor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.Stores;

/**
 * The Kafka Streams topology behind /api/incident-counts: how many incidents were
 * created in each town in each hour. It reads the incidents topic and, step by step:
 * <ol>
 *   <li><b>Event time.</b> Each record's time is when the incident was created, not
 *       when it was published (CreatedAt), so an incident first seen after a restart
 *       still lands in the hour it happened in.</li>
 *   <li><b>First sightings only.</b> The feed publishes an incident again when its
 *       details change, and at-least-once delivery can repeat a message. A processor
 *       with its own state store (incidents-counted) remembers which incidents it has
 *       counted, and lets only the first of each through. A tombstone (the incident
 *       closed) removes it from the store.</li>
 *   <li><b>Repartition by town.</b> The topic is keyed by incident; grouping by town
 *       changes the key, so Kafka Streams writes the records to an internal
 *       repartition topic (...-by-town-repartition), keyed by town, and reads them
 *       back. All of one town's incidents then reach the same task.</li>
 *   <li><b>Tumbling windows.</b> Hour-long windows that don't overlap, aligned to the
 *       hour. A record up to {@code grace} late (by event time) still counts; a later
 *       one is dropped, since its window has closed.</li>
 *   <li><b>A windowed state store.</b> Each town's tally for each hour (the count, and
 *       the incidents' mean position, to put it on the map) is kept in
 *       incident-counts-store, and every change to it is written to a changelog topic
 *       (...-incident-counts-store-changelog). The store is in memory: after a restart
 *       Kafka Streams rebuilds it by reading the changelog. The REST API reads it
 *       directly (an interactive query; see IncidentCounts).</li>
 *   <li><b>An output topic.</b> Every change to a tally is also published to
 *       incident-counts, keyed by town and hour, to watch in Kafka UI.</li>
 * </ol>
 */
public final class IncidentCountsTopology {

    /** The windowed store of tallies the REST API queries. */
    public static final String STORE = "incident-counts-store";

    /** The store of incidents already counted. */
    public static final String COUNTED_STORE = "incidents-counted";

    /**
     * @param window    how long each window is: an hour
     * @param grace     how late a record may be and still count
     * @param retention how long windows are kept in the store; at least window + grace
     */
    public record Settings(String incidentsTopic, String countsTopic, Duration window, Duration grace,
                           Duration retention) {
    }

    private IncidentCountsTopology() {
    }

    public static Topology build(Settings settings) {
        JsonSerde<Incident> incidents = new JsonSerde<>(Incident.class);
        StreamsBuilder builder = new StreamsBuilder();
        builder.addStateStore(Stores.keyValueStoreBuilder(
            Stores.inMemoryKeyValueStore(COUNTED_STORE), Serdes.String(), Serdes.Long()));

        builder.stream(settings.incidentsTopic(), Consumed.with(Serdes.String(), incidents)
                .withTimestampExtractor(new CreatedAt()).withName("incidents"))
            .processValues(FirstSightings::new, Named.as("first-sightings"), COUNTED_STORE)
            .groupBy((id, incident) -> incident.town(), Grouped.with("by-town", Serdes.String(), incidents))
            .windowedBy(TimeWindows.ofSizeAndGrace(settings.window(), settings.grace()))
            .aggregate(TownTally::none, (town, incident, tally) -> tally.add(incident), Named.as("tally"),
                Materialized.<String, TownTally>as(
                        Stores.inMemoryWindowStore(STORE, settings.retention(), settings.window(), false))
                    .withKeySerde(Serdes.String())
                    .withValueSerde(new JsonSerde<>(TownTally.class)))
            .toStream(Named.as("tallies"))
            .map((window, tally) -> {
                IncidentCount count = IncidentCount.of(window.key(), window.window().startTime(),
                    window.window().endTime(), tally);
                return KeyValue.pair(key(count.town(), count.windowStart()), count);
            }, Named.as("to-counts"))
            .to(settings.countsTopic(), Produced.with(Serdes.String(), new JsonSerde<>(IncidentCount.class))
                .withName("incident-counts"));
        return builder.build();
    }

    /**
     * One town's tally for one window: how many incidents, and the sum of their
     * positions, from which their mean position is worked out.
     */
    public record TownTally(long count, double latitudeSum, double longitudeSum) {

        static TownTally none() {
            return new TownTally(0, 0, 0);
        }

        TownTally add(Incident incident) {
            return new TownTally(count + 1, latitudeSum + incident.latitude(), longitudeSum + incident.longitude());
        }
    }

    /** An incident's time is when it was created; a tombstone's, when it was published. */
    static final class CreatedAt implements TimestampExtractor {

        @Override
        public long extract(ConsumerRecord<Object, Object> record, long partitionTime) {
            if (record.value() instanceof Incident incident && incident.createdAt() != null) {
                return incident.createdAt().toEpochMilli();
            }
            return record.timestamp();
        }
    }

    /** Lets each incident through once: the first time it is seen with a town. */
    static final class FirstSightings implements FixedKeyProcessor<String, Incident, Incident> {

        private FixedKeyProcessorContext<String, Incident> context;
        private KeyValueStore<String, Long> counted;

        @Override
        public void init(FixedKeyProcessorContext<String, Incident> context) {
            this.context = context;
            this.counted = context.getStateStore(COUNTED_STORE);
        }

        @Override
        public void process(FixedKeyRecord<String, Incident> record) {
            Incident incident = record.value();
            if (incident == null) {
                // A tombstone: the incident closed, so it won't come again
                counted.delete(record.key());
                return;
            }
            if (counted.get(record.key()) != null || incident.town() == null || incident.town().isBlank()) {
                return;
            }
            counted.put(record.key(), incident.createdAt() == null ? 0L : incident.createdAt().toEpochMilli());
            context.forward(record);
        }
    }

    /** For the record's key on the output topic: a town and the start of its hour. */
    static String key(String town, Instant windowStart) {
        return town + "@" + windowStart;
    }
}
