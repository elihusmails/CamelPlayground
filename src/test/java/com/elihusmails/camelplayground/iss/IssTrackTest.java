package com.elihusmails.camelplayground.iss;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;

import org.junit.jupiter.api.Test;

class IssTrackTest {

    private static final Instant T0 = Instant.parse("2026-12-19T22:00:00Z");

    private final IssTrack track = new IssTrack(10);

    @Test
    void keepsPositionsInOrderWithTheNewestAsCurrent() {
        assertThat(track.current()).isEmpty();

        assertThat(track.add(at(0))).isTrue();
        assertThat(track.add(at(5))).isTrue();

        assertThat(track.positions()).containsExactly(at(0), at(5));
        assertThat(track.current()).contains(at(5));
    }

    @Test
    void ignoresAPositionItAlreadyHasOrAnOlderOne() {
        track.add(at(0));
        track.add(at(5));

        // As when a rebalance seeks the consumer back to the start of the topic
        assertThat(track.add(at(5))).isFalse();
        assertThat(track.add(at(0))).isFalse();

        assertThat(track.positions()).containsExactly(at(0), at(5));
    }

    @Test
    void dropsPositionsOlderThanItsLengthBeforeTheNewest() {
        track.add(at(0));
        track.add(at(300));
        track.add(at(600)); // exactly 10 minutes after the first: still kept
        track.add(at(605));

        assertThat(track.positions()).containsExactly(at(300), at(600), at(605));
    }

    private static IssPosition at(long seconds) {
        return new IssPosition(T0.plusSeconds(seconds), 10, seconds / 10.0, 420, 27600, "daylight");
    }
}
