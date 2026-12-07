package dev.jobengine.model;

/**
 * Immutable view of a job at the time its state was read.
 *
 * @param id the job ID shared by all attempts
 * @param state the job lifecycle state
 * @param result the completed report, when available
 * @param error the failure message, when available
 * @param retry the number of attempts started, including the initial attempt
 */
public record JobSnapshot(long id, JobState state, String result, String error, long retry) {}