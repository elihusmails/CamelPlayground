package com.elihusmails.camelplayground.iss;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Optional;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * The ISS's recent positions, in memory: the last {@code iss.track-minutes} (95 by
 * default, about one orbit) before the newest position.
 *
 * Nothing is saved to a database. The iss-positions topic keeps six hours of
 * positions, and IssTrackRoute reads it from the beginning whenever the app starts,
 * so the track is rebuilt from Kafka. A replay delivers positions seen before, so
 * {@link #add} ignores any that is not newer than the newest.
 */
@Component
public class IssTrack {

    private final Duration length;
    private final Deque<IssPosition> positions = new ArrayDeque<>();

    public IssTrack(@Value("${iss.track-minutes:95}") long minutes) {
        this.length = Duration.ofMinutes(minutes);
    }

    /** @return true if the position was added, false if it was not newer than the newest */
    public synchronized boolean add(IssPosition position) {
        IssPosition newest = positions.peekLast();
        if (newest != null && !position.timestamp().isAfter(newest.timestamp())) {
            return false;
        }
        positions.addLast(position);
        while (positions.peekFirst().timestamp().isBefore(position.timestamp().minus(length))) {
            positions.removeFirst();
        }
        return true;
    }

    /** The newest position, if there is one. */
    public synchronized Optional<IssPosition> current() {
        return Optional.ofNullable(positions.peekLast());
    }

    /** The positions, oldest first. */
    public synchronized List<IssPosition> positions() {
        return List.copyOf(positions);
    }

    /** Forgets every position; for tests. */
    public synchronized void clear() {
        positions.clear();
    }
}
