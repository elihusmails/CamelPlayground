package com.elihusmails.camelplayground.avro;

import java.io.IOException;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import io.confluent.kafka.schemaregistry.avro.AvroSchemaProvider;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClientFactory;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.avro.specific.SpecificRecord;
import org.apache.avro.util.ClassSecurityValidator;
import org.apache.kafka.common.errors.SerializationException;

/**
 * Writes and reads the Avro values of one Kafka topic in Schema Registry's wire
 * format, with Confluent's serializer and deserializer:
 * <pre>
 *   byte 0     magic byte, always 0
 *   bytes 1-4  the writer's schema id in Schema Registry (big-endian int)
 *   the rest   the record in Avro's binary encoding, which has no field names
 * </pre>
 * Writing registers the record's schema under the subject {@code <topic>-value}
 * (the default TopicNameStrategy) the first time, if it isn't there yet, and the
 * registry refuses one that breaks the subject's compatibility rule. Reading looks
 * up the writer's schema by the id in the message and resolves it against the
 * reader's (the generated class's), so a message written with an older or newer
 * schema still reads, as long as the two are compatible.
 *
 * The routes call this rather than the Kafka endpoints doing it, so that:
 * <ul>
 *   <li>a message that isn't Avro, or names a schema the registry doesn't have,
 *       reaches the route's error handling and is dead-lettered, instead of failing
 *       inside the Kafka consumer's poll ({@link UnreadableMessageException});</li>
 *   <li>the registry being down is told apart from that, and retried like a
 *       database outage ({@link SchemaRegistryUnavailableException});</li>
 *   <li>unit tests, which use direct: endpoints instead of Kafka, still carry real
 *       Avro bytes, with an in-memory registry ({@code mock://} URL).</li>
 * </ul>
 * The Kafka endpoints then carry plain bytes (ByteArraySerializer and
 * ByteArrayDeserializer). The bytes are the same as with the serializer configured
 * on the endpoint, so any Schema Registry aware tool, such as Kafka UI, reads them.
 */
public final class AvroTopicSerde implements AutoCloseable {

    private static final byte MAGIC_BYTE = 0;
    private static final int HEADER_LENGTH = 5;
    /** Schemas the client caches, per subject. */
    private static final int CACHE_CAPACITY = 100;

    /** Packages of generated classes Avro has been told it may load. */
    private static final Set<String> TRUSTED_PACKAGES = new HashSet<>();

    private final String topic;
    private final SchemaRegistryClient registry;
    private final KafkaAvroSerializer serializer;
    private final KafkaAvroDeserializer deserializer;

    /**
     * @param registryUrl Schema Registry's URL, or {@code mock://<scope>} for an
     *                    in-memory registry shared by everything using that scope
     * @param topic       the topic whose values this writes and reads
     * @param recordClass the generated class of its records
     */
    public AvroTopicSerde(String registryUrl, String topic, Class<? extends SpecificRecord> recordClass) {
        trust(recordClass.getPackageName());
        this.topic = topic;
        Map<String, Object> config = Map.of(
            AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, registryUrl,
            // Read into the generated classes, not GenericRecord
            KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, true);
        this.registry = SchemaRegistryClientFactory.newClient(List.of(registryUrl), CACHE_CAPACITY,
            List.of(new AvroSchemaProvider()), config, Map.of());
        this.serializer = new KafkaAvroSerializer(registry, config);
        this.deserializer = new KafkaAvroDeserializer(registry, config);
    }

    /** The subject this topic's value schemas are registered under. */
    public String subject() {
        return topic + "-value";
    }

    /** The registry client, for looking at the subject's versions and compatibility. */
    public SchemaRegistryClient registry() {
        return registry;
    }

    /**
     * The record in Schema Registry's wire format, registering its schema first if need be.
     *
     * @throws SerializationException if the registry can't be reached, or refuses the
     *                                schema as incompatible with the subject's others
     */
    public byte[] serialize(SpecificRecord record) {
        return serializer.serialize(topic, record);
    }

    /**
     * The record a message holds, as its generated class.
     *
     * @throws UnreadableMessageException         if the message can never be read
     * @throws SchemaRegistryUnavailableException if its schema can't be fetched now
     */
    public Object deserialize(byte[] message) {
        int schemaId = schemaIdOf(message);
        // Fetch the writer's schema first (the client caches it, and the deserializer
        // then finds it there), so a registry that can't be reached is told apart
        // from a message that can't be read
        try {
            registry.getSchemaById(schemaId);
        } catch (IOException e) {
            throw new SchemaRegistryUnavailableException("Couldn't fetch schema " + schemaId
                + " from Schema Registry: " + e.getMessage(), e);
        } catch (RestClientException e) {
            if (e.getStatus() == 404) {
                throw new UnreadableMessageException("The message was written with schema " + schemaId
                    + ", which Schema Registry doesn't have", e);
            }
            throw new SchemaRegistryUnavailableException("Couldn't fetch schema " + schemaId
                + " from Schema Registry: " + e.getMessage(), e);
        }
        try {
            return deserializer.deserialize(topic, message);
        } catch (SerializationException e) {
            throw new UnreadableMessageException("The message doesn't match schema " + schemaId + ": "
                + e.getMessage(), e);
        }
    }

    /**
     * Lets Avro load the generated classes in this package. Since 1.12.1 Avro loads
     * only the classes it is told to trust (java.lang and the like by default), so
     * that a schema naming some other class can't make it create one: reading
     * untrusted input must not run arbitrary constructors. The alternative is the
     * system property org.apache.avro.SERIALIZABLE_PACKAGES.
     */
    private static synchronized void trust(String packageName) {
        if (TRUSTED_PACKAGES.add(packageName)) {
            ClassSecurityValidator.setGlobal(ClassSecurityValidator.composite(ClassSecurityValidator.getGlobal(),
                type -> type.getPackageName().equals(packageName)));
        }
    }

    /** The schema id in a message's header. */
    static int schemaIdOf(byte[] message) {
        if (message == null || message.length < HEADER_LENGTH || message[0] != MAGIC_BYTE) {
            throw new UnreadableMessageException("Not an Avro message in Schema Registry's format "
                + "(it starts with a 0 byte and a schema id), so perhaps JSON or text: " + preview(message));
        }
        return ((message[1] & 0xff) << 24) | ((message[2] & 0xff) << 16) | ((message[3] & 0xff) << 8)
            | (message[4] & 0xff);
    }

    /** The start of a message that isn't Avro, as text, for the error. */
    private static String preview(byte[] message) {
        if (message == null) {
            return "null";
        }
        String text = new String(message, 0, Math.min(message.length, 40), java.nio.charset.StandardCharsets.UTF_8);
        return "\"" + text + (message.length > 40 ? "...\"" : "\"");
    }

    @Override
    public void close() {
        serializer.close();
        deserializer.close();
    }
}
