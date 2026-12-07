package dev.jobengine.model;

/** Lifecycle state of a report job. */
public enum JobState {
    /** An attempt is waiting for a worker. */
    QUEUED,
    /** A worker has started an attempt. */
    RUNNING,
    /** The report completed successfully. */
    SUCCEEDED,
    /** The job reached a terminal failure. */
    FAILED,
    /** The engine accepted cancellation of the job. */
    CANCELLED,
    /** A retry is waiting for its delay to elapse. */
    RETRY_SCHEDULED
}
