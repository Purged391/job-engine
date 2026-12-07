# Concurrent Job Engine

A Java 25 engine for running report jobs in the background. Each accepted job has an ID and an immutable status snapshot. Reports run on a bounded worker pool, with cooperative cancellation and delayed retries for transient failures.

## Build and run

Requires JDK 25 or later and Maven 3.9 or later.

```sh
mvn clean verify
java -jar target/job-engine-1.0.0-SNAPSHOT.jar
```

The console demo reports successful submission, rejection under saturation, and orderly shutdown. The automated test suite covers the remaining lifecycle scenarios as well.

## Job lifecycle

| State | Meaning |
| --- | --- |
| `QUEUED` | An attempt is waiting for a worker. |
| `RUNNING` | A worker has started an attempt. |
| `RETRY_SCHEDULED` | The job is waiting for a retry delay to elapse. |
| `SUCCEEDED` | The result is available through the job snapshot. |
| `FAILED` | The job ended in a terminal failure. |
| `CANCELLED` | The engine accepted a cancellation request. |

- A `ThreadPoolExecutor` runs up to two reports concurrently and holds two more in its queue. A submission beyond that capacity throws `RejectedExecutionException`.
- A separate scheduler waits two seconds after a `RetryableJobException`, then sends the next attempt to the worker pool. A job keeps its ID and can start up to three attempts in total. Other exceptions fail the job immediately.
- State transitions are atomic. If cancellation wins, a late result or exception cannot change the job back from `CANCELLED`. An active task receives a request to interrupt. Side effects already performed by the task may remain visible.
- `shutdown()` starts closing both executors. The worker pool drains accepted tasks. If a scheduled retry is rejected during shutdown, the job reaches `FAILED`. `awaitTermination()` uses a single time budget for both executors.

## Project structure

| Package | Responsibility |
| --- | --- |
| `dev.jobengine.core` | The public engine, transient-failure exception, and internal state transitions. |
| `dev.jobengine.model` | Immutable job snapshots and lifecycle states. |
| `dev.jobengine.demo` | Console scenarios that use the public API. |

The engine separates executing an attempt, handling its failure, and scheduling a retry. The scheduler hands off eligible attempts to the worker pool. The internal job entry coordinates the current task with atomic snapshot updates.

## Public API

| Method | Contract |
| --- | --- |
| `submit(Callable<String>)` | Returns the ID of the accepted job or throws on rejection. |
| `status(long)` | Returns the current snapshot or `Optional.empty()` for an unknown ID. |
| `cancel(long)` | Returns whether this call won the transition to `CANCELLED`. |
| `shutdown()` | Initiates the engine's orderly shutdown. |
| `awaitTermination(long, TimeUnit)` | Waits for both executors and returns whether they terminated within the time budget. |

Snapshots are held in memory for the lifetime of the engine. A retry executes the same operation again, so callers should use work that can safely be retried.

## Tests and JavaDoc

```sh
mvn test
javadoc --release 25 -encoding UTF-8 -d target/javadoc -sourcepath src/main/java -subpackages dev.jobengine
```

`JobEngineUnitTest` covers direct API behavior. `JobEntryTest` checks atomic cancellation and stale snapshots. `JobEngineScenarioTest` uses real executors and latches to exercise saturation, cancellation races, retry limits, worker capacity, and shutdown with one shared timeout.