package adb_homework_4;

import java.util.Arrays;
import java.util.concurrent.*;

public class Task3 {
    enum Backoff { FIXED, RANDOM, EXPONENTIAL }

    static final int WRITERS = 10;
    static final int[] WORKLOADS = {10, 100};

    static class Manager {
        final LockingTable table;
        final AtomicWriter[] owners;

        int readCount, pending;
        long lastWriterDone;

        Manager(LockingTable table) {
            this.table = table;
            owners = new AtomicWriter[table.numTuples];
        }

        synchronized void enterGrowingPhase() {
            pending++;
        }

        synchronized void leaveGrowingPhase() {
            pending--;
            notifyAll();
        }

        // All-or-nothing growing phase under one monitor.
        synchronized boolean tryAll(AtomicWriter w) {

            for (int tid : w.ids_to_update) {

                if (owners[tid] != null || tid < readCount) {

                    releaseWrites(w);
                    return false;
                }

                owners[tid] = w;
                w.writeLockGranted(tid);
            }

            return true;
        }

        synchronized void releaseWrites(AtomicWriter w) {

            for (int tid : w.myWriteLocks) {

                if (owners[tid] != w) {
                    throw new IllegalStateException("Wrong owner");
                }

                owners[tid] = null;
            }

            w.myWriteLocks.clear();
            notifyAll();
        }

        synchronized void commit(AtomicWriter w) {

            w.comitted.set(true);

            releaseWrites(w);
            w.beforeImages.clear();

            table.tasksFinished.incrementAndGet();
            lastWriterDone = System.nanoTime();
        }

        synchronized void rollback(AtomicWriter w) {

            for (int i = w.beforeImages.size() - 1; i >= 0; i--) {

                table.restoreOldTupleValues(
                        w.beforeImages.get(i),
                        w.myWriteLocks.get(i));
            }

            w.beforeImages.clear();
            releaseWrites(w);
        }

        // One sequential reader: [0, readCount) is its set of locks.
        synchronized void readLock(int tid)
                throws InterruptedException {

            while (owners[tid] != null) {
                wait();
            }

            if (tid != readCount) {
                throw new IllegalStateException("Invalid scan order");
            }

            readCount++;
        }

        synchronized void releaseReads() {
            readCount = 0;
            notifyAll();
        }

        // Give waiting writers a chance at a reader transaction boundary.
        synchronized void awaitGrowingPhase()
                throws InterruptedException {

            while (pending > 0) {
                wait();
            }
        }
    }

    static class AtomicWriter extends Writer {

        final Manager manager;
        final Backoff policy;

        long retries;
        long requestedSleepMs;

        AtomicWriter(int id, Manager manager, Backoff policy) {

            super(id, manager.table);

            this.manager = manager;
            this.policy = policy;
        }

        @Override
        public boolean rollback() {

            manager.rollback(this);
            return true;
        }

        long delay(int failures) {

            return switch (policy) {

                case FIXED -> 5;

                case RANDOM ->
                        ThreadLocalRandom.current()
                                .nextLong(1, 11);

                case EXPONENTIAL ->
                        ThreadLocalRandom.current().nextLong(
                                1,
                                Math.min(
                                        100L,
                                        1L << Math.min(failures, 7)
                                ) + 1);
            };
        }

        @Override
        public void run() {

            try {

                begin_of_transaction();
                manager.enterGrowingPhase();

                try {

                    int failures = 0;

                    while (!manager.tryAll(this)) {

                        retries++;

                        long ms = delay(++failures);

                        requestedSleepMs += ms;

                        // No locks held during backoff.
                        Thread.sleep(ms);
                    }

                } finally {

                    manager.leaveGrowingPhase();
                }

                // No further lock acquisition after the first update.
                for (int tid : ids_to_update) {

                    beforeImages.add(
                            table.getTuple(tid).clone());

                    table.update(
                            tid,
                            task,
                            table.rand.nextDouble() * table.maxValue);
                }

                manager.commit(this);

            } catch (InterruptedException e) {

                rollback();

                Thread.currentThread().interrupt();

                throw new IllegalStateException(
                        "Writer interrupted", e);

            } catch (RuntimeException e) {

                rollback();
                throw e;
            }
        }
    }

    static class AtomicReader extends Reader {

        final Manager manager;

        long elapsedNanos;
        long dirtyReads;
        long changedReads;

        AtomicReader(Manager manager) {

            super(manager.table);
            this.manager = manager;
        }

        @Override
        public boolean rollback() {

            manager.releaseReads();
            return true;
        }

        @Override
        public void run() {

            try {

                while (table.tasksFinished.get()
                        < table.myWriter.length) {

                    long start = System.nanoTime();

                    un_commited.clear();

                    try {

                        // First scan: acquire read locks and record values.
                        for (int tid = 0;
                             tid < table.numTuples;
                             tid++) {

                            manager.readLock(tid);
                            check_query_1(tid);
                        }

                        // Second scan: keep all read locks until completion.
                        for (int tid = 0;
                             tid < table.numTuples;
                             tid++) {

                            double[] row = table.getTuple(tid);

                            if (row[LockingTable.DATA_VALUE]
                                    != repeatbale_read_checking[tid]) {

                                changedReads++;
                            }

                            int writer =
                                    (int) row[LockingTable.MODIFIED_BY];

                            if (writer != LockingTable.NOT_MODIFIED &&
                                    !table.myWriter[writer]
                                            .comitted.get()) {

                                dirtyReads++;
                            }
                        }

                        dirtyReads += un_commited.size();

                    } finally {

                        manager.releaseReads();
                    }

                    numExecutions++;

                    elapsedNanos += System.nanoTime() - start;

                    manager.awaitGrowingPhase();
                }

            } catch (InterruptedException e) {

                Thread.currentThread().interrupt();

                throw new IllegalStateException(
                        "Reader interrupted", e);
            }
        }
    }

    static void selfTest() {

        LockingTable.numTasks = 2;
        LockingTable.numQueriesPerTask = 2;

        LockingTable table =
                new LockingTable(LockingTable.REPEATABLE_READ);

        Manager m = new Manager(table);

        AtomicWriter a =
                new AtomicWriter(0, m, Backoff.FIXED);

        AtomicWriter b =
                new AtomicWriter(1, m, Backoff.FIXED);

        a.ids_to_update[0] = 2;
        a.ids_to_update[1] = 3;

        b.ids_to_update[0] = 1;
        b.ids_to_update[1] = 2;

        double[] before = table.getTuple(1).clone();

        if (!m.tryAll(a) ||
                m.tryAll(b) ||
                m.owners[1] != null ||
                !b.myWriteLocks.isEmpty() ||
                m.owners[2] != a ||
                !Arrays.equals(before, table.getTuple(1))) {

            throw new AssertionError(
                    "Partial acquisition was not released");
        }

        m.releaseWrites(a);

        if (!m.tryAll(b)) {

            throw new AssertionError("Retry failed");
        }

        m.releaseWrites(b);

        System.out.println(
                "SELF TEST ATOMIC ACQUISITION: PASS");
    }

    static void benchmark(Backoff policy, int updates)
            throws Exception {

        LockingTable.numTasks = WRITERS;
        LockingTable.numQueriesPerTask = updates;

        LockingTable table =
                new LockingTable(LockingTable.REPEATABLE_READ);

        Manager m = new Manager(table);

        AtomicReader reader = new AtomicReader(m);

        for (int i = 0; i < WRITERS; i++) {

            table.myWriter[i] =
                    new AtomicWriter(i, m, policy);
        }

        ExecutorService pool =
                Executors.newFixedThreadPool(WRITERS + 1);

        CompletionService<Void> completion =
                new ExecutorCompletionService<>(pool);

        long start = System.nanoTime();

        try {

            completion.submit(reader, null);

            for (Writer w : table.myWriter) {
                completion.submit(w, null);
            }

            for (int i = 0; i <= WRITERS; i++) {
                completion.take().get();
            }

        } finally {

            pool.shutdownNow();
        }

        long totalMs =
                (System.nanoTime() - start) / 1_000_000;

        long retries = 0;
        long sleepMs = 0;

        for (Writer w : table.myWriter) {

            AtomicWriter a = (AtomicWriter) w;

            retries += a.retries;
            sleepMs += a.requestedSleepMs;
        }

        for (AtomicWriter owner : m.owners) {

            if (owner != null) {
                throw new AssertionError("Leaked lock");
            }
        }

        if (m.readCount != 0 ||
                m.pending != 0 ||
                reader.dirtyReads != 0 ||
                reader.changedReads != 0) {

            throw new AssertionError(
                    "Invalid final state or isolation anomaly");
        }

        System.out.println("\n=== TASK 3: " + policy + " ===");

        System.out.println(
                "Writers: " + table.tasksFinished +
                        "/" + WRITERS);

        System.out.println(
                "Updates per writer: " + updates);

        System.out.println(
                "Writer time (ms): " +
                        (m.lastWriterDone - start) / 1_000_000);

        System.out.println(
                "Total time (ms): " + totalMs);

        System.out.println(
                "Reader executions: " + reader.numExecutions);

        System.out.println(
                "Average reader time (ms): " +
                        (reader.numExecutions == 0
                                ? 0
                                : reader.elapsedNanos
                                / reader.numExecutions
                                / 1_000_000));

        System.out.println(
                "Failed acquisition attempts: " + retries);

        System.out.println(
                "Total requested backoff (ms): " + sleepMs);

        System.out.println(
                "Dirty reads: " + reader.dirtyReads);

        System.out.println(
                "Non-repeatable reads: " + reader.changedReads);
    }

    public static void main(String[] args) throws Exception {

        selfTest();

        for (int updates : WORKLOADS) {

            for (Backoff policy : Backoff.values()) {

                benchmark(policy, updates);
            }
        }
    }
}
