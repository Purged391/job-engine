package dev.jobengine.core;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import dev.jobengine.model.JobSnapshot;
import dev.jobengine.model.JobState;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeout;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(20)
class JobEngineScenarioTest {
    private static final long WAIT_SECONDS = 8;
    private final JobEngine engine = new JobEngine();

    @AfterEach
    void stopEngine() throws InterruptedException {
        engine.shutdown();
        assertTrue(engine.awaitTermination(WAIT_SECONDS, SECONDS), "Engine did not terminate");
    }

    @Test
    void acceptedJobPublishesItsResult() throws InterruptedException {
        long id = engine.submit(() -> "Report ready");

        JobSnapshot snapshot = awaitState(id, JobState.SUCCEEDED);

        assertEquals("Report ready", snapshot.result());
        assertEquals(1, snapshot.retry());
        assertFalse(engine.cancel(id));
    }

    @Test
    void rejectsOverflowAndDrainsTheAcceptedQueueDuringShutdown() throws InterruptedException {
        var started = new CountDownLatch(2);
        var release = new CountDownLatch(1);
        long first;
        long second;
        long queued;
        long failed;
        try {
            first = submitBlocked(started, release);
            second = submitBlocked(started, release);
            await(started);
            queued = engine.submit(() -> "Queued report ready");
            failed = engine.submit(() -> { throw new IllegalStateException("Data is invalid"); });

            assertEquals(JobState.RUNNING, snapshot(first).state());
            assertEquals(JobState.RUNNING, snapshot(second).state());
            assertEquals(JobState.QUEUED, snapshot(queued).state());
            assertEquals(JobState.QUEUED, snapshot(failed).state());
            assertThrows(RejectedExecutionException.class, () -> engine.submit(() -> "Overflow"));
        } finally {
            engine.shutdown();
            release.countDown();
        }

        assertTrue(engine.awaitTermination(WAIT_SECONDS, SECONDS));
        assertEquals(JobState.SUCCEEDED, snapshot(first).state());
        assertEquals(JobState.SUCCEEDED, snapshot(second).state());
        assertEquals("Queued report ready", snapshot(queued).result());
        assertEquals(JobState.FAILED, snapshot(failed).state());
        assertEquals("Data is invalid", snapshot(failed).error());
    }

    @Test
    void rejectsNewWorkAfterShutdownEvenWithFreeCapacity() throws InterruptedException {
        var started = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        long active;
        try {
            active = submitBlocked(started, release);
            await(started);

            engine.shutdown();

            assertThrows(RejectedExecutionException.class, () -> engine.submit(() -> "Too late"));
        } finally {
            release.countDown();
        }

        assertTrue(engine.awaitTermination(WAIT_SECONDS, SECONDS));
        assertEquals(JobState.SUCCEEDED, snapshot(active).state());
    }

    @Test
    void cancellingAQueuedJobPreventsItsCallableFromStarting() throws InterruptedException {
        var started = new CountDownLatch(2);
        var release = new CountDownLatch(1);
        var invoked = new CountDownLatch(1);
        long id;
        try {
            submitBlocked(started, release);
            submitBlocked(started, release);
            await(started);
            id = engine.submit(() -> {
                invoked.countDown();
                return "Discarded";
            });

            assertTrue(engine.cancel(id));
            assertFalse(engine.cancel(id));
        } finally {
            engine.shutdown();
            release.countDown();
        }

        assertTrue(engine.awaitTermination(WAIT_SECONDS, SECONDS));
        assertEquals(1, invoked.getCount());
        assertEquals(JobState.CANCELLED, snapshot(id).state());
        assertEquals(0, snapshot(id).retry());
    }

    @Test
    void exactlyOneOfTwoConcurrentCancellationsWins() throws Exception {
        var started = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var begin = new CountDownLatch(1);
        try (var callers = Executors.newVirtualThreadPerTaskExecutor()) {
            long id = submitBlocked(started, release);
            await(started);
            var first = callers.submit(() -> {
                await(begin);
                return engine.cancel(id);
            });
            var second = callers.submit(() -> {
                await(begin);
                return engine.cancel(id);
            });

            begin.countDown();
            boolean firstWon = first.get(WAIT_SECONDS, SECONDS);
            boolean secondWon = second.get(WAIT_SECONDS, SECONDS);

            assertTrue(firstWon ^ secondWon);
            assertEquals(JobState.CANCELLED, snapshot(id).state());
        } finally {
            release.countDown();
        }
    }

    @Test
    void interruptedCallableCanReturnWithoutOverwritingCancellation() throws InterruptedException {
        var started = new CountDownLatch(1);
        var interrupted = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        long id;
        try {
            id = engine.submit(() -> {
                started.countDown();
                try {
                    await(release);
                } catch (InterruptedException received) {
                    interrupted.countDown();
                    await(release);
                }
                return "Discarded";
            });
            await(started);
            assertTrue(engine.cancel(id));

            await(interrupted);
        } finally {
            engine.shutdown();
            release.countDown();
        }

        assertTrue(engine.awaitTermination(WAIT_SECONDS, SECONDS));
        assertEquals(JobState.CANCELLED, snapshot(id).state());
        assertNull(snapshot(id).result());
        assertEquals(1, snapshot(id).retry());
    }

    @Test
    void transientFailureCanRecoverOnTheSecondAttempt() throws InterruptedException {
        var calls = new AtomicInteger();
        long id = engine.submit(() -> {
            if (calls.incrementAndGet() == 1) {
                throw new RetryableJobException();
            }
            return "Recovered";
        });

        JobSnapshot waiting = awaitState(id, JobState.RETRY_SCHEDULED);
        JobSnapshot completed = awaitState(id, JobState.SUCCEEDED);

        assertEquals(1, waiting.retry());
        assertEquals(2, calls.get());
        assertEquals(2, completed.retry());
        assertEquals("Recovered", completed.result());
    }

    @Test
    void scheduledRetryWaitsForAWorkerWhenThePoolIsBusy() throws InterruptedException {
        var occupiedWorkers = new CountDownLatch(2);
        var releaseWorkers = new CountDownLatch(1);
        var firstAttemptStarted = new CountDownLatch(1);
        var failFirstAttempt = new CountDownLatch(1);
        var secondAttemptStarted = new CountDownLatch(1);
        var calls = new AtomicInteger();
        long retried;
        try {
            submitBlocked(occupiedWorkers, releaseWorkers);
            retried = engine.submit(() -> {
                if (calls.incrementAndGet() == 1) {
                    firstAttemptStarted.countDown();
                    await(failFirstAttempt);
                    throw new RetryableJobException();
                }
                secondAttemptStarted.countDown();
                return "Recovered";
            });

            await(firstAttemptStarted);
            submitBlocked(occupiedWorkers, releaseWorkers);
            failFirstAttempt.countDown();
            await(occupiedWorkers);
            JobSnapshot queued = awaitState(retried, JobState.QUEUED);
            assertEquals(1, queued.retry());
            assertEquals(1, secondAttemptStarted.getCount());
        } finally {
            failFirstAttempt.countDown();
            releaseWorkers.countDown();
        }

        await(secondAttemptStarted);
        assertEquals(2, awaitState(retried, JobState.SUCCEEDED).retry());
    }

    @Test
    void repeatedTransientFailuresStopAtThreeAttempts() throws InterruptedException {
        var calls = new AtomicInteger();
        long id = engine.submit(() -> {
            calls.incrementAndGet();
            throw new RetryableJobException();
        });

        JobSnapshot failed = awaitState(id, JobState.FAILED);

        assertEquals(3, calls.get());
        assertEquals(3, failed.retry());
    }

    @Test
    void permanentFailureOnARetryStopsBeforeTheLimit() throws InterruptedException {
        var calls = new AtomicInteger();
        long id = engine.submit(() -> {
            if (calls.incrementAndGet() == 1) {
                throw new RetryableJobException();
            }
            throw new IllegalStateException("Data is invalid");
        });

        JobSnapshot failed = awaitState(id, JobState.FAILED);

        assertEquals(2, calls.get());
        assertEquals(2, failed.retry());
        assertEquals("Data is invalid", failed.error());
    }

    @Test
    void permanentFailureDoesNotRetry() throws InterruptedException {
        var calls = new AtomicInteger();
        long id = engine.submit(() -> {
            calls.incrementAndGet();
            throw new IllegalArgumentException("Invalid report");
        });

        JobSnapshot failed = awaitState(id, JobState.FAILED);

        assertEquals(1, calls.get());
        assertEquals(1, failed.retry());
        assertEquals("Invalid report", failed.error());
    }

    @Test
    void cancellationDuringRetryDelayPreventsTheSecondAttempt() throws InterruptedException {
        var calls = new AtomicInteger();
        var retried = new CountDownLatch(1);
        long id = engine.submit(() -> {
            if (calls.incrementAndGet() == 1) {
                throw new RetryableJobException();
            }
            retried.countDown();
            return "Discarded";
        });
        awaitState(id, JobState.RETRY_SCHEDULED);

        assertTrue(engine.cancel(id));

        assertFalse(retried.await(3, SECONDS), "The timer must not restart a cancelled job");
        assertEquals(JobState.CANCELLED, snapshot(id).state());
        assertEquals(1, snapshot(id).retry());
    }

    @Test
    void transientFailureAfterCancellationCannotRestartTheJob() throws InterruptedException {
        var started = new CountDownLatch(1);
        var fail = new CountDownLatch(1);
        var throwing = new CountDownLatch(1);
        var retried = new CountDownLatch(1);
        var calls = new AtomicInteger();
        long id;
        try {
            id = engine.submit(() -> {
                if (calls.incrementAndGet() > 1) {
                    retried.countDown();
                    return "Discarded";
                }
                started.countDown();
                try {
                    await(fail);
                } catch (InterruptedException received) {
                    await(fail);
                }
                throwing.countDown();
                throw new RetryableJobException();
            });
            await(started);
            assertTrue(engine.cancel(id));
        } finally {
            fail.countDown();
        }

        await(throwing);
        assertFalse(retried.await(3, SECONDS), "A late failure must not restart a cancelled job");
        assertEquals(JobState.CANCELLED, snapshot(id).state());
        assertEquals(1, calls.get());
    }

    @Test
    void shutdownFinishesPendingRetryAndSharesOneWaitingBudget() throws InterruptedException {
        var activeStarted = new CountDownLatch(1);
        var releaseActive = new CountDownLatch(1);
        var failingStarted = new CountDownLatch(1);
        var releaseFailure = new CountDownLatch(1);
        var firstAttemptHandled = new CountDownLatch(1);
        try {
            long active = submitBlocked(activeStarted, releaseActive);
            await(activeStarted);
            long pending = engine.submit(() -> {
                failingStarted.countDown();
                await(releaseFailure);
                throw new RetryableJobException();
            });
            await(failingStarted);
            // Both workers are occupied. This task can run only after the retry has been scheduled.
            engine.submit(() -> {
                firstAttemptHandled.countDown();
                return "Marker";
            });
            releaseFailure.countDown();
            await(firstAttemptHandled);
            assertEquals(JobState.RETRY_SCHEDULED, snapshot(pending).state());

            engine.shutdown();

            assertTimeout(Duration.ofMillis(3800),
                    () -> assertFalse(engine.awaitTermination(2800, MILLISECONDS)));
            assertEquals(JobState.FAILED, snapshot(pending).state());
            assertEquals(1, snapshot(pending).retry());

            releaseActive.countDown();
            assertTrue(engine.awaitTermination(WAIT_SECONDS, SECONDS));
            assertEquals(JobState.SUCCEEDED, snapshot(active).state());
        } finally {
            releaseFailure.countDown();
            releaseActive.countDown();
        }
    }

    private long submitBlocked(CountDownLatch started, CountDownLatch release) {
        return engine.submit(() -> {
            started.countDown();
            await(release);
            return "Report ready";
        });
    }

    private JobSnapshot snapshot(long id) {
        return engine.status(id).orElseThrow();
    }

    private JobSnapshot awaitState(long id, JobState expected) throws InterruptedException {
        long start = System.nanoTime();
        long timeoutNanos = SECONDS.toNanos(WAIT_SECONDS);
        JobSnapshot latest = snapshot(id);
        while (latest.state() != expected && System.nanoTime() - start < timeoutNanos) {
            MILLISECONDS.sleep(5);
            latest = snapshot(id);
        }
        assertEquals(expected, latest.state(), () -> "Unexpected snapshot for job " + id);
        return latest;
    }

    private static void await(CountDownLatch latch) throws InterruptedException {
        assertTrue(latch.await(WAIT_SECONDS, SECONDS), "Timed out waiting for a test signal");
    }
}