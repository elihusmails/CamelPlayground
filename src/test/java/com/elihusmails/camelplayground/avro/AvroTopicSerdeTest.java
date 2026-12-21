package com.elihusmails.camelplayground.avro;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.ByteBuffer;
import java.time.Instant;

import com.elihusmails.camelplayground.earthquakes.avro.EarthquakeEvent;
import org.junit.jupiter.api.Test;

/**
 * The serde on its own, with an in-memory registry ({@code mock://}, a scope of this
 * test's own), or none at all.
 */
class AvroTopicSerdeTest {

    private static final EarthquakeEvent QUAKE = EarthquakeEvent.newBuilder()
        .setId("e1").setMagnitude(4.2).setTime(Instant.parse("2026-12-19T09:59:00Z")).setTsunami(false).build();

    @Test
    void writesSchemaRegistrysFormatAndReadsItBack() throws Exception {
        try (AvroTopicSerde serde = new AvroTopicSerde("mock://serde-test", "quakes", EarthquakeEvent.class)) {
            byte[] message = serde.serialize(QUAKE);

            // A 0 byte, the schema's id, then the record: no field names, so smaller than JSON
            assertThat(message[0]).isZero();
            int schemaId = ByteBuffer.wrap(message, 1, 4).getInt();
            assertThat(serde.registry().getSchemaById(schemaId).name()).isEqualTo(EarthquakeEvent.class.getName());
            assertThat(serde.registry().getAllVersions(serde.subject())).containsExactly(1);
            assertThat(serde.subject()).isEqualTo("quakes-value");
            assertThat(message.length).isLessThan(40);

            assertThat(serde.deserialize(message)).isEqualTo(QUAKE);
        }
    }

    @Test
    void aMessageNotInSchemaRegistrysFormatCanNeverBeRead() {
        try (AvroTopicSerde serde = new AvroTopicSerde("mock://serde-test", "quakes", EarthquakeEvent.class)) {
            assertThatThrownBy(() -> serde.deserialize("{\"id\":\"e1\"}".getBytes()))
                .isInstanceOf(UnreadableMessageException.class)
                .hasMessageContaining("Not an Avro message").hasMessageContaining("{\"id\":\"e1\"}");
            assertThatThrownBy(() -> serde.deserialize(new byte[] {0, 1}))
                .isInstanceOf(UnreadableMessageException.class);
            assertThatThrownBy(() -> serde.deserialize(null)).isInstanceOf(UnreadableMessageException.class);
        }
    }

    @Test
    void aMessageThatDoesNotMatchItsSchemaCanNeverBeRead() {
        try (AvroTopicSerde serde = new AvroTopicSerde("mock://serde-test", "quakes", EarthquakeEvent.class)) {
            byte[] message = serde.serialize(QUAKE);
            // The right header, then too few bytes for the record
            byte[] cut = java.util.Arrays.copyOf(message, 7);

            assertThatThrownBy(() -> serde.deserialize(cut))
                .isInstanceOf(UnreadableMessageException.class)
                .hasMessageContaining("doesn't match schema");
        }
    }

    @Test
    void aRegistryThatCannotBeReachedIsNotTheMessagesFault() {
        // Nothing listens on port 1
        try (AvroTopicSerde serde = new AvroTopicSerde("http://localhost:1", "quakes", EarthquakeEvent.class)) {
            assertThatThrownBy(() -> serde.deserialize(new byte[] {0, 0, 0, 0, 1, 2, 4}))
                .isInstanceOf(SchemaRegistryUnavailableException.class)
                .hasMessageContaining("Couldn't fetch schema 1");
        }
    }
}
