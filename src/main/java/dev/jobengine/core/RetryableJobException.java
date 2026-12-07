package dev.jobengine.core;

/** Signals a transient report failure that is eligible for another attempt. */
public class RetryableJobException extends Exception {
    /** Creates a transient failure without a detail message. */
    public RetryableJobException() {
        super();
    }
}