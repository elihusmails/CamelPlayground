package com.elihusmails.camelplayground.incidents;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Properties;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.kafka.KafkaStreamsMetrics;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.errors.InvalidStateStoreException;
import org.apache.kafka.streams.errors.LogAndContinueExceptionHandler;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyWindowStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

/**
 * Runs the IncidentCountsTopology as a Kafka Streams application inside this app,
 * and answers queries for its counts.
 *
 * Kafka Streams is a library, not a server: it is a consumer and a producer with
 * state. Its application.id is its consumer group, and the prefix of its internal
 * topics. It starts after Spring has created every bean, so after KafkaTopicDeclarer
 * has created the topics it reads and writes (it creates its own internal ones).
 *
 * The counts are read from the state store directly, an <em>interactive query</em>.
 * Each instance of the app holds the windows of the partitions it was assigned, so
 * with two instances each sees about half the towns: a real deployment would ask
 * the other instances for theirs (KafkaStreams.queryMetadataForKey) or publish the
 * counts somewhere shared. One instance holds them all.
 */
@Component("incidentCounts")
public class IncidentCounts implements SmartLifecycle {

    private static final Logger LOG = LoggerFactory.getLogger(IncidentCounts.class);

    private final boolean enabled;
    private final Properties config = new Properties();
    private final IncidentCountsTopology.Settings settings;
    private final MeterRegistry meters;
    private KafkaStreams streams;
    private KafkaStreamsMetrics metrics;

    public IncidentCounts(@Value("${incident-counts.enabled:true}") boolean enabled,
                          @Value("${camel.component.kafka.brokers}") String brokers,
                          @Value("${incident-counts.application-id}") String applicationId,
                          @Value("${incident-counts.state-dir}") String stateDir,
                          @Value("${kafka-topics.replication-factor:1}") int replicationFactor,
                          @Value("${incidents.topic}") String incidentsTopic,
                          @Value("${incident-counts.topic}") String countsTopic,
                          @Value("${incident-counts.grace}") Duration grace,
                          @Value("${incident-counts.retention}") Duration retention,
                          MeterRegistry meters) {
        this.enabled = enabled;
        this.meters = meters;
        this.settings = new IncidentCountsTopology.Settings(incidentsTopic, countsTopic, Duration.ofHours(1),
            grace, retention);
        config.put(StreamsConfig.APPLICATION_ID_CONFIG, applicationId);
        config.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        config.put(StreamsConfig.STATE_DIR_CONFIG, stateDir);
        config.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, replicationFactor);
        // No record cache: every change to a tally goes to the store, the changelog and
        // the output topic at once, which is easier to watch than batched updates
        config.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0);
        config.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 1000);
        // A record that can't be read (not JSON) is logged and skipped. The default
        // stops the whole application on it: a "poison pill"
        config.put(StreamsConfig.DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG,
            LogAndContinueExceptionHandler.class);
    }

    @Override
    public void start() {
        if (!enabled) {
            return;
        }
        streams = new KafkaStreams(IncidentCountsTopology.build(settings), config);
        streams.setUncaughtExceptionHandler(e -> {
            LOG.error("Incident counts stream thread failed; replacing it", e);
            return StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.REPLACE_THREAD;
        });
        streams.setStateListener((now, before) -> LOG.info("Incident counts: {} -> {}", before, now));
        // Kafka Streams' own metrics (records processed, lag, store sizes) in /actuator/prometheus
        metrics = new KafkaStreamsMetrics(streams);
        metrics.bindTo(meters);
        streams.start();
    }

    @Override
    public void stop() {
        if (streams != null) {
            streams.close(Duration.ofSeconds(10));
            metrics.close();
            streams = null;
        }
    }

    @Override
    public boolean isRunning() {
        return streams != null;
    }

    /** Kafka Streams' state, such as REBALANCING or RUNNING; NOT_RUNNING when it is off. */
    public KafkaStreams.State state() {
        KafkaStreams current = streams;
        return current == null ? KafkaStreams.State.NOT_RUNNING : current.state();
    }

    /**
     * The counts asked for, newest hour first and the busiest town first within it.
     * None when the counts are turned off, as in the unit tests.
     *
     * @throws IncidentCountsNotReadyException while Kafka Streams is starting or rebalancing
     */
    public List<IncidentCount> find(IncidentCountQuery query, Instant now) {
        if (!enabled || streams == null) {
            return List.of();
        }
        try {
            ReadOnlyWindowStore<String, IncidentCountsTopology.TownTally> store = streams.store(
                StoreQueryParameters.fromNameAndType(IncidentCountsTopology.STORE, QueryableStoreTypes.windowStore()));
            return read(store, query, now);
        } catch (InvalidStateStoreException e) {
            throw new IncidentCountsNotReadyException("The incident counts aren't ready yet (Kafka Streams is "
                + streams.state() + "); try again in a few seconds", e);
        }
    }

    /** Reads the windows that start in the hours asked for. Also used by the topology's test. */
    static List<IncidentCount> read(ReadOnlyWindowStore<String, IncidentCountsTopology.TownTally> store,
                                    IncidentCountQuery query, Instant now) {
        List<IncidentCount> counts = new ArrayList<>();
        try (KeyValueIterator<Windowed<String>, IncidentCountsTopology.TownTally> windows =
                 store.fetchAll(query.from(now), now)) {
            while (windows.hasNext()) {
                KeyValue<Windowed<String>, IncidentCountsTopology.TownTally> next = windows.next();
                if (query.includes(next.key.key())) {
                    counts.add(IncidentCount.of(next.key.key(), next.key.window().startTime(),
                        next.key.window().endTime(), next.value));
                }
            }
        }
        counts.sort(Comparator.comparing(IncidentCount::windowStart).reversed()
            .thenComparing(Comparator.comparingLong(IncidentCount::count).reversed())
            .thenComparing(IncidentCount::town));
        return counts;
    }
}
