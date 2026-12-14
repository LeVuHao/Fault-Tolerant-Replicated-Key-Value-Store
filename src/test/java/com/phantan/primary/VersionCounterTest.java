package com.phantan.primary;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class VersionCounterTest {

    @Test
    void nextVersionIncreasesByOne() {
        VersionCounter counter = new VersionCounter();

        assertEquals(1, counter.nextVersion());
        assertEquals(2, counter.nextVersion());
        assertEquals(3, counter.nextVersion());
        assertEquals(3, counter.getCurrentVersion());
    }

    @Test
    void advanceToMovesCounterForwardWithoutLoweringIt() {
        VersionCounter counter = new VersionCounter();

        counter.advanceTo(5);
        assertEquals(5, counter.getCurrentVersion());
        assertEquals(6, counter.nextVersion());

        counter.advanceTo(3);
        assertEquals(6, counter.getCurrentVersion());
    }
}
