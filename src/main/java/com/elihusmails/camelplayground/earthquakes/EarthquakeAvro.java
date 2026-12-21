package com.elihusmails.camelplayground.earthquakes;

import com.elihusmails.camelplayground.avro.AvroTopicSerde;
import com.elihusmails.camelplayground.avro.UnreadableMessageException;
import com.elihusmails.camelplayground.earthquakes.avro.EarthquakeEvent;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Earthquakes on the earthquakes topic, as Avro: the feed route calls
 * {@link #serialize} before publishing, the persist route {@link #deserialize}
 * after consuming. The message is an {@link EarthquakeEvent}, the class
 * avro-maven-plugin generates from {@code src/main/avro/earthquake.avsc}; the rest
 * of the app goes on using the {@link Earthquake} record, which the REST API
 * returns as JSON.
 *
 * Keeping the two apart is usual: the generated class belongs to the topic's
 * contract, which changes only in ways the registry accepts, while the app's own
 * types are free to change.
 */
@Component("earthquakeAvro")
public class EarthquakeAvro implements DisposableBean {

    private final AvroTopicSerde serde;

    public EarthquakeAvro(@Value("${schema-registry.url}") String registryUrl,
                          @Value("${earthquakes.topic}") String topic) {
        this.serde = new AvroTopicSerde(registryUrl, topic, EarthquakeEvent.class);
    }

    /** The earthquake as an Avro message, its schema registered in Schema Registry the first time. */
    public byte[] serialize(Earthquake quake) {
        return serde.serialize(toAvro(quake));
    }

    /** The earthquake in an Avro message, whichever compatible version of the schema wrote it. */
    public Earthquake deserialize(byte[] message) {
        Object record = serde.deserialize(message);
        if (record instanceof EarthquakeEvent event) {
            return fromAvro(event);
        }
        throw new UnreadableMessageException("Expected an EarthquakeEvent, but the message holds a "
            + (record == null ? "null" : record.getClass().getName()));
    }

    /** The serde, for looking at the registry. */
    public AvroTopicSerde serde() {
        return serde;
    }

    static EarthquakeEvent toAvro(Earthquake quake) {
        return EarthquakeEvent.newBuilder()
            .setId(quake.id())
            .setMagnitude(quake.magnitude())
            .setMagnitudeType(quake.magnitudeType())
            .setPlace(quake.place())
            .setTime(quake.time())
            .setUpdated(quake.updated())
            .setLongitude(quake.longitude())
            .setLatitude(quake.latitude())
            .setDepthKm(quake.depthKm())
            .setStatus(quake.status())
            .setType(quake.type())
            .setUrl(quake.url())
            .setAlert(quake.alert())
            .setTsunami(quake.tsunami())
            .setFelt(quake.felt())
            .build();
    }

    static Earthquake fromAvro(EarthquakeEvent event) {
        return new Earthquake(event.getId(), event.getMagnitude(), event.getMagnitudeType(), event.getPlace(),
            event.getTime(), event.getUpdated(), event.getLongitude(), event.getLatitude(), event.getDepthKm(),
            event.getStatus(), event.getType(), event.getUrl(), event.getAlert(), event.getTsunami(),
            event.getFelt());
    }

    @Override
    public void destroy() {
        serde.close();
    }
}
