package dev.jobengine.core;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JobEngineUnitTest {
    private final JobEngine engine = new JobEngine();

    @AfterEach
    void closeEngine() throws InterruptedException {
        engine.shutdown();
        assertTrue(engine.awaitTermination(3, SECONDS));
    }

    @Test
    void unknownIdHasNoSnapshot() {
        assertTrue(engine.status(-1).isEmpty());
    }

    @Test
    void unknownIdCannotBeCancelled() {
        assertFalse(engine.cancel(-1));
    }

    @Test
    void zeroTimeoutChecksWhetherAnIdleEngineIsClosed() throws InterruptedException {
        assertFalse(engine.awaitTermination(0, NANOSECONDS));

        engine.shutdown();

        assertTrue(engine.awaitTermination(0, NANOSECONDS));
    }
}