package dev.jobengine.demo;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import dev.jobengine.core.JobEngine;
import dev.jobengine.model.JobSnapshot;
import dev.jobengine.model.JobState;

/** Console demonstration of submission, saturation, and orderly shutdown. */
public final class Main {
    private Main() {}

    private static final long TIMEOUT_SECONDS = 3;

    /**
     * Runs the console scenarios and reports the verified outcomes.
     *
     * @param args command-line arguments
     * @throws InterruptedException if the main thread is interrupted while waiting
     */
    public static void main(String[] args) throws InterruptedException {
        checkSingleJob();
        checkSaturation();
        checkShutdownRejection();
    }

    private static void checkSingleJob() throws InterruptedException {
        var engine = new JobEngine();
        long id;

        try {
            id = engine.submit(() -> "Informe listo");
            if (engine.status(id).isEmpty()) {
                throw new AssertionError("El ID no se puede consultar tras el envío: " + id);
            }
        } finally {
            engine.shutdown();
        }

        awaitStop(engine);
        expectSuccess(engine, id, "Informe listo");
        System.out.printf("Hito 1 OK | ID %d | SUCCEEDED | Informe listo%n", id);
    }

    private static void checkSaturation() throws InterruptedException {
        var engine = new JobEngine();
        var started = new CountDownLatch(2);
        var release = new CountDownLatch(1);
        var eRan = new AtomicBoolean();
        long a;
        long b;
        long c;
        long d;
        Long returnedIdForE = null;

        try {
            a = engine.submit(() -> waitForRelease(started, release, "Resultado A"));
            b = engine.submit(() -> waitForRelease(started, release, "Resultado B"));
            if (!started.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                throw new AssertionError("A y B no empezaron dentro del plazo");
            }

            c = engine.submit(() -> "Resultado C");
            d = engine.submit(() -> {
                throw new IllegalStateException("Fallo de D");
            });

            expectState(engine, a, JobState.RUNNING);
            expectState(engine, b, JobState.RUNNING);
            expectState(engine, c, JobState.QUEUED);
            expectState(engine, d, JobState.QUEUED);
            System.out.println("Saturación reproducida | A y B en RUNNING | C y D en QUEUED");

            try {
                returnedIdForE = engine.submit(() -> {
                    eRan.set(true);
                    return "Resultado E";
                });
            } catch (RejectedExecutionException expected) {
                System.out.println("E rechazado por saturación");
            }
        } finally {
            engine.shutdown();
            release.countDown();
        }

        awaitStop(engine);
        expectSuccess(engine, a, "Resultado A");
        expectSuccess(engine, b, "Resultado B");
        expectSuccess(engine, c, "Resultado C");
        JobSnapshot failed = expectState(engine, d, JobState.FAILED);
        if (!"Fallo de D".equals(failed.error())) {
            throw new AssertionError("Mensaje inesperado para D: " + failed);
        }
        System.out.println("Estados finales comprobados | A, B y C en SUCCEEDED | D en FAILED");

        if (eRan.get()) {
            throw new AssertionError("El Callable rechazado de E llegó a ejecutarse");
        }
        if (returnedIdForE != null) {
            throw new AssertionError("E debía lanzar RejectedExecutionException, pero submit devolvió el ID "
                    + returnedIdForE + ". Estado registrado: " + engine.status(returnedIdForE));
        }

        // Con el generador secuencial del motor y estos envíos, E usa el ID siguiente al de D.
        long rejectedId = d + 1;
        try {
            if (engine.status(rejectedId).isPresent()) {
                throw new AssertionError("El envío rechazado dejó un registro para el ID " + rejectedId);
            }
        } catch (NullPointerException e) {
            throw new AssertionError("status debe devolver Optional.empty() para el ID rechazado " + rejectedId, e);
        }

        System.out.println("Hito 2 OK | El envío rechazado no se ejecutó ni dejó un registro");
    }

    private static void checkShutdownRejection() throws InterruptedException {
        var engine = new JobEngine();
        var started = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var rejectedJobRan = new AtomicBoolean();
        String acceptedResult = "Trabajo aceptado antes del cierre";
        long acceptedId;
        boolean rejected = false;

        try {
            acceptedId = engine.submit(() -> waitForRelease(started, release, acceptedResult));
            if (!started.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                throw new AssertionError("El primer trabajo no empezó dentro del plazo");
            }

            engine.shutdown();
            try {
                engine.submit(() -> {
                    rejectedJobRan.set(true);
                    return "Trabajo enviado tras el cierre";
                });
            } catch (RejectedExecutionException expected) {
                rejected = true;
            }
        } finally {
            engine.shutdown();
            release.countDown();
        }

        awaitStop(engine);
        expectSuccess(engine, acceptedId, acceptedResult);
        if (!rejected) {
            throw new AssertionError("submit debe lanzar RejectedExecutionException tras shutdown()");
        }
        if (rejectedJobRan.get()) {
            throw new AssertionError("El trabajo enviado tras shutdown() llegó a ejecutarse");
        }
        System.out.println("Hito 3 OK | Trabajo previo completado | Envío tras shutdown rechazado");
    }

    private static String waitForRelease(CountDownLatch started, CountDownLatch release, String result)
            throws InterruptedException {
        started.countDown();
        release.await();
        return result;
    }

    private static void awaitStop(JobEngine engine) throws InterruptedException {
        if (!engine.awaitTermination(TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
            throw new AssertionError("El motor no terminó dentro del plazo");
        }
    }

    private static JobSnapshot expectState(JobEngine engine, long id, JobState expected) {
        JobSnapshot snapshot = engine.status(id)
                .orElseThrow(() -> new AssertionError("El ID no se puede consultar: " + id));
        if (snapshot.state() != expected) {
            throw new AssertionError("Se esperaba " + expected + " para el ID " + id + ". Estado: " + snapshot);
        }
        return snapshot;
    }

    private static void expectSuccess(JobEngine engine, long id, String expected) {
        JobSnapshot snapshot = expectState(engine, id, JobState.SUCCEEDED);
        if (!expected.equals(snapshot.result())) {
            throw new AssertionError("Resultado inesperado: " + snapshot);
        }
    }
}
