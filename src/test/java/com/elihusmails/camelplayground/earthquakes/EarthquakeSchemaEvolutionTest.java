package com.elihusmails.camelplayground.earthquakes;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.Arrays;
import java.util.Map;

import com.elihusmails.camelplayground.earthquakes.avro.EarthquakeEvent;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.DecoderFactory;
import org.junit.jupiter.api.Test;

/**
 * Version 2 of the earthquake schema added {@code felt}, with a default of null.
 * Messages written with version 1 are still on the topic after the change, and a
 * consumer not yet upgraded may still be reading: both directions work, so the
 * change is FULL compatible. Version 1 is kept in src/test/resources/avro.
 *
 * Uses an in-memory Schema Registry ({@code mock://}) of this test's own.
 */
class EarthquakeSchemaEvolutionTest {

    private static final String REGISTRY = "mock://schema-evolution-test";
    private static final String TOPIC = "earthquakes";
    private static final Instant TIME = Instant.parse("2026-12-19T09:59:00Z");

    private final EarthquakeAvro avro = new EarthquakeAvro(REGISTRY, TOPIC);

    @Test
    void aMessageWrittenWithVersion1ReadsWithFeltNull() throws IOException {
        Schema v1 = version1();
        assertThat(v1.getField("felt")).isNull();
        GenericRecord old = new GenericData.Record(v1);
        old.put("id", "old1");
        old.put("magnitude", 4.2);
        old.put("time", TIME.toEpochMilli());
        old.put("updated", TIME.toEpochMilli());
        old.put("longitude", -117.25);
        old.put("latitude", 34.0);
        old.put("tsunami", false);

        // Written as a producer built before version 2 would: registers version 1
        byte[] message;
        try (KafkaAvroSerializer producerOnVersion1 = new KafkaAvroSerializer()) {
            producerOnVersion1.configure(Map.of(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, REGISTRY),
                false);
            message = producerOnVersion1.serialize(TOPIC, old);
        }

        // Read by this app, on version 2: the writer's schema (version 1, fetched by the
        // id in the message) is resolved against the reader's, and felt takes its default
        Earthquake quake = avro.deserialize(message);
        assertThat(quake.id()).isEqualTo("old1");
        assertThat(quake.magnitude()).isEqualTo(4.2);
        assertThat(quake.time()).isEqualTo(TIME);
        assertThat(quake.felt()).isNull();
    }

    @Test
    void aConsumerStillOnVersion1ReadsAVersion2MessageAndSkipsFelt() throws IOException {
        byte[] message = avro.serialize(new Earthquake("new1", 5.1, "mww", "Somewhere", TIME, TIME, 130.4, -5.0,
            10.0, "reviewed", "earthquake", null, null, false, 250));

        // The message names its writer's schema, version 2; a reader with version 1
        // resolves against it and drops the field it doesn't know
        Schema writer = EarthquakeEvent.getClassSchema();
        byte[] body = Arrays.copyOfRange(message, 5, message.length);
        GenericRecord read = new GenericDatumReader<GenericRecord>(writer, version1())
            .read(null, DecoderFactory.get().binaryDecoder(body, null));

        assertThat(read.get("id")).hasToString("new1");
        assertThat(read.get("magnitude")).isEqualTo(5.1);
        assertThat(read.getSchema().getField("felt")).isNull();
    }

    @Test
    void feltTravelsWhenItIsThere() {
        Earthquake quake = new Earthquake("new2", 3.3, "ml", "Near Loma Linda, CA", TIME, TIME, -117.25, 34.0,
            11.6, "automatic", "earthquake", null, null, false, 42);

        assertThat(avro.deserialize(avro.serialize(quake))).isEqualTo(quake);
    }

    private static Schema version1() throws IOException {
        try (InputStream in = EarthquakeSchemaEvolutionTest.class.getResourceAsStream("/avro/earthquake-v1.avsc")) {
            return new Schema.Parser().parse(in);
        }
    }
}
