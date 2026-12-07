package dev.jobengine.core;

import dev.jobengine.model.JobSnapshot;
import dev.jobengine.model.JobState;

import java.util.Optional;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Runs reports on a bounded worker pool and schedules retries for transient failures.
 * Clients can submit, query, and cancel jobs concurrently.
 */
public class JobEngine {
    private static final int WORKER_COUNT = 2;
    private static final int QUEUE_CAPACITY = 2;
    private static final int MAX_ATTEMPTS = 3;
    private static final long RETRY_DELAY_SECONDS = 2;

    private final AtomicLong nextId = new AtomicLong();
    private final ConcurrentMap<Long, JobEntry> jobs = new ConcurrentHashMap<>();
    private final ExecutorService workers;
    private final ScheduledExecutorService scheduler;

    /**
     * Creates an engine with two workers, two queue slots, and a single retry scheduler.
     */
    public JobEngine() {
        workers = new ThreadPoolExecutor(
                WORKER_COUNT, WORKER_COUNT, 0L, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(QUEUE_CAPACITY), new ThreadPoolExecutor.AbortPolicy());
        scheduler = new ScheduledThreadPoolExecutor(1);
    }

    /**
     * Submits a report for execution and assigns it a job ID.
     *
     * @param work the operation to execute for each attempt
     * @return the ID of the accepted job
     * @throws RejectedExecutionException if the worker pool is full or shutting down
     */
    public long submit(Callable<String> work) {
        long id = nextId.getAndIncrement();
        var job = new JobEntry(new JobSnapshot(id, JobState.QUEUED, null, null, 0));
        FutureTask<Void> task = prepareAttempt(job, work);
        jobs.put(id, job);
        try {
            workers.execute(task);
            return id;
        } catch (RejectedExecutionException failure) {
            jobs.remove(id, job);
            task.cancel(false);
            throw failure;
        }
    }

    /**
     * Reads an immutable snapshot of the job's current state.
     *
     * @param id the job ID
     * @return the snapshot, or an empty optional if the ID is unknown
     */
    public Optional<JobSnapshot> status(long id) {
        return Optional.ofNullable(jobs.get(id)).map(JobEntry::snapshot);
    }

    /**
     * Cancels a job that is queued, running, or waiting for a retry.
     * An active attempt receives an interruption request and its late result is discarded.
     * Side effects already performed by the operation may remain visible.
     *
     * @param id the job ID
     * @return whether this call changed the job state to cancelled
     */
    public boolean cancel(long id) {
        JobEntry job = jobs.get(id);
        return job != null && job.cancel();
    }

    /**
     * Starts orderly shutdown of the scheduler and the worker pool.
     * Workers can complete tasks already accepted by their executor.
     * A pending retry whose submission is rejected during shutdown becomes failed.
     */
    public void shutdown() {
        scheduler.shutdown();
        workers.shutdown();
    }

    /**
     * Waits for both executors to terminate within a single time budget.
     *
     * @param timeout the maximum time to wait
     * @param unit the unit of the timeout
     * @return whether both executors terminated
     * @throws InterruptedException if the calling thread is interrupted while waiting
     */
    public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
        long timeoutNanos = Math.max(0L, unit.toNanos(timeout));
        long start = System.nanoTime();
        if (!scheduler.awaitTermination(timeoutNanos, TimeUnit.NANOSECONDS)) {
            return false;
        }
        long elapsedNanos = System.nanoTime() - start;
        long remainingNanos = Math.max(0L, timeoutNanos - elapsedNanos);
        return workers.awaitTermination(remainingNanos, TimeUnit.NANOSECONDS);
    }

    private FutureTask<Void> prepareAttempt(JobEntry job, Callable<String> work) {
        var task = new FutureTask<Void>(() -> runAttempt(job, work), null);
        job.setCurrentTask(task);
        return task;
    }

    private void runAttempt(JobEntry job, Callable<String> work) {
        JobSnapshot queued = job.snapshot();
        if (queued.state() != JobState.QUEUED) {
            return;
        }

        var running = new JobSnapshot(queued.id(), JobState.RUNNING, null, null, queued.retry() + 1);
        if (!job.changeState(queued, running)) {
            return;
        }

        String result;
        try {
            result = work.call();
        } catch (Exception failure) {
            handleAttemptFailure(job, work, running, failure);
            return;
        }
        job.changeState(running, new JobSnapshot(running.id(), JobState.SUCCEEDED, result, null, running.retry()));
    }

    private void handleAttemptFailure(JobEntry job, Callable<String> work, JobSnapshot running, Exception failure) {
        if (!(failure instanceof RetryableJobException) || running.retry() >= MAX_ATTEMPTS) {
            fail(job, running, failure);
            return;
        }

        var waiting = new JobSnapshot(running.id(), JobState.RETRY_SCHEDULED, null, failure.getMessage(), running.retry());
        if (job.changeState(running, waiting)) {
            scheduleRetry(job, work, waiting);
        }
    }

    private void scheduleRetry(JobEntry job, Callable<String> work, JobSnapshot waiting) {
        try {
            scheduler.schedule(() -> enqueueRetry(job, work, waiting), RETRY_DELAY_SECONDS, TimeUnit.SECONDS);
        } catch (RejectedExecutionException failure) {
            fail(job, waiting, failure);
        }
    }

    private void enqueueRetry(JobEntry job, Callable<String> work, JobSnapshot waiting) {
        var queued = new JobSnapshot(waiting.id(), JobState.QUEUED, null, waiting.error(), waiting.retry());
        // Make the new future visible before publishing QUEUED for this attempt.
        FutureTask<Void> task = prepareAttempt(job, work);
        if (!job.changeState(waiting, queued)) {
            task.cancel(false);
            return;
        }
        try {
            workers.execute(task);
        } catch (RejectedExecutionException failure) {
            task.cancel(false);
            fail(job, queued, failure);
        }
    }

    private void fail(JobEntry job, JobSnapshot expected, Exception failure) {
        job.changeState(expected,
                new JobSnapshot(expected.id(), JobState.FAILED, null, failure.getMessage(), expected.retry()));
    }
}