package dev.jobengine.core;

import dev.jobengine.model.JobSnapshot;
import dev.jobengine.model.JobState;

import java.util.concurrent.FutureTask;
import java.util.concurrent.atomic.AtomicReference;

/** Coordinates the state and the current attempt of one job. */
final class JobEntry {
    private final AtomicReference<JobSnapshot> state;
    private final AtomicReference<FutureTask<Void>> currentTask = new AtomicReference<>();

    JobEntry(JobSnapshot initialState) {
        state = new AtomicReference<>(initialState);
    }

    JobSnapshot snapshot() {
        return state.get();
    }

    boolean changeState(JobSnapshot expected, JobSnapshot updated) {
        return state.compareAndSet(expected, updated);
    }

    void setCurrentTask(FutureTask<Void> task) {
        currentTask.set(task);
    }

    boolean cancel() {
        JobSnapshot previous = state.getAndUpdate(snapshot -> {
            if (!canCancel(snapshot.state())) {
                return snapshot;
            }
            return new JobSnapshot(snapshot.id(), JobState.CANCELLED, null, null, snapshot.retry());
        });

        if (!canCancel(previous.state())) {
            return false;
        }
        currentTask.get().cancel(true);
        return true;
    }

    private static boolean canCancel(JobState state) {
        return switch (state) {
            case QUEUED, RUNNING, RETRY_SCHEDULED -> true;
            case SUCCEEDED, FAILED, CANCELLED -> false;
        };
    }
}