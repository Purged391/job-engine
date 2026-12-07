package dev.jobengine.core;

import dev.jobengine.model.JobSnapshot;
import dev.jobengine.model.JobState;
import org.junit.jupiter.api.Test;

import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JobEntryTest {
    @Test
    void cancellationWinsEvenIfTheFutureCompletesBeforeItCanBeInterrupted() {
        var job = new JobEntry(new JobSnapshot(1, JobState.RUNNING, null, null, 1));
        var task = new FutureTask<Void>(() -> null) {
            @Override
            public boolean cancel(boolean interrupt) {
                assertTrue(interrupt);
                assertEquals(JobState.CANCELLED, job.snapshot().state());
                run();
                return super.cancel(interrupt);
            }
        };
        job.setCurrentTask(task);

        assertTrue(job.cancel());
        assertEquals(Future.State.SUCCESS, task.state());
        assertEquals(JobState.CANCELLED, job.snapshot().state());
        assertEquals(1, job.snapshot().retry());
    }

    @Test
    void cancellationPreventsPublishingAResultFromAnOutdatedSnapshot() {
        var running = new JobSnapshot(1, JobState.RUNNING, null, null, 2);
        var job = new JobEntry(running);
        var task = new FutureTask<Void>(() -> null);
        job.setCurrentTask(task);

        assertTrue(job.cancel());
        assertFalse(job.changeState(running, new JobSnapshot(1, JobState.SUCCEEDED, "Report ready", null, 2)));

        assertTrue(task.isCancelled());
        assertEquals(JobState.CANCELLED, job.snapshot().state());
        assertNull(job.snapshot().result());
        assertEquals(2, job.snapshot().retry());
    }

    @Test
    void cancellationCannotChangeATerminalSnapshot() {
        var completed = new JobSnapshot(1, JobState.SUCCEEDED, "Report ready", null, 1);
        var job = new JobEntry(completed);
        var task = new FutureTask<Void>(() -> null);
        job.setCurrentTask(task);
        task.run();

        assertFalse(job.cancel());
        assertEquals(completed, job.snapshot());
        assertEquals(Future.State.SUCCESS, task.state());
    }
}