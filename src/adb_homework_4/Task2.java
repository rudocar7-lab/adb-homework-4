package adb_homework_4;

import java.util.IdentityHashMap;
import java.util.concurrent.*;

public class Task2 {

    enum Policy {
        OLDER_FIRST,
        YOUNGER_FIRST
    }

    static final Policy POLICY = Policy.YOUNGER_FIRST;
    static final int WRITERS = 10;
    static final int UPDATES = 100;
    static final boolean SELF_TEST = false;

    static class Abort extends RuntimeException {
        Abort() {
            super(null, null, false, false);
        }
    }

    record Wound(Transaction attacker, long timestamp) {}

    // All lock ownership, timestamps and abort decisions share one monitor.
    // There is one sequential full-table reader in the supplied workload.
    static class Manager {

        final LockingTable table;
        final Policy policy;
        final TimestampWriter[] owners;

        final IdentityHashMap<Transaction, Long> timestamps =
                new IdentityHashMap<>();

        final IdentityHashMap<Transaction, Wound> woundedBy =
                new IdentityHashMap<>();

        TimestampReader reader;
        int readCount;

        long clock;
        long writerAborts;
        long readerAborts;
        long restoredRows;
        long lastWriterDone;

        Manager(LockingTable table, Policy policy) {
            this.table = table;
            this.policy = policy;
            owners = new TimestampWriter[table.numTuples];
        }

        synchronized void begin(Transaction t, boolean fresh)
                throws InterruptedException {

            if (fresh) {
                timestamps.put(t, ++clock);

                if (t instanceof TimestampReader r) {
                    r.woundedWriter = false;
                }

            } else {

                // Retry only after the aggressor's logical transaction finishes.
                Wound w = woundedBy.remove(t);

                while (w != null &&
                        Long.valueOf(w.timestamp()).equals(
                                timestamps.get(w.attacker()))) {
                    wait();
                }
            }

            t.begin_of_transaction();
            t.isRolledBack.set(false);

            if (t instanceof TimestampReader r) {
                reader = r;
                readCount = 0;
            }
        }

        void check(Transaction t) {
            if (t.isRolledBack()) {
                throw new Abort();
            }
        }

        private void conflict(Transaction requester, Transaction holder) {

            long a = timestamps.get(requester);
            long b = timestamps.get(holder);

            boolean wins = policy == Policy.OLDER_FIRST
                    ? a < b
                    : a > b;

            if (wins && !holder.isRolledBack()) {

                // Immediately mark the victim.
                // Its own thread performs rollback at a safe point.
                holder.isRolledBack.set(true);

                woundedBy.put(holder, new Wound(requester, a));

                if (requester instanceof TimestampReader r) {
                    r.woundedWriter = true;
                }

                notifyAll();
            }
        }

        synchronized void readLock(TimestampReader t, int tid)
                throws InterruptedException {

            for (;;) {

                check(t);

                TimestampWriter holder = owners[tid];

                if (holder == null) {

                    if (reader != t || tid != readCount) {
                        throw new IllegalStateException(
                                "Invalid reader lock order");
                    }

                    readCount++;
                    return;
                }

                conflict(t, holder);
                wait();
            }
        }

        synchronized void writeLock(TimestampWriter t, int tid)
                throws InterruptedException {

            for (;;) {

                check(t);

                Transaction holder = owners[tid];

                if (holder == null &&
                        reader != null &&
                        tid < readCount) {
                    holder = reader;
                }

                if (holder == null) {
                    owners[tid] = t;
                    t.writeLockGranted(tid);
                    return;
                }

                if (holder == t) {
                    throw new IllegalStateException(
                            "Duplicate write lock");
                }

                conflict(t, holder);
                wait();
            }
        }

        private void releaseWrites(TimestampWriter t) {

            for (int tid : t.myWriteLocks) {

                if (owners[tid] != t) {
                    throw new IllegalStateException(
                            "Wrong lock owner");
                }

                owners[tid] = null;
            }

            t.myWriteLocks.clear();
            t.beforeImages.clear();
        }

        synchronized void rollbackWriter(TimestampWriter t) {

            // Restore every changed tuple before releasing ANY write lock.
            for (int i = t.beforeImages.size() - 1; i >= 0; i--) {

                table.restoreOldTupleValues(
                        t.beforeImages.get(i),
                        t.myWriteLocks.get(i));

                restoredRows++;
            }

            releaseWrites(t);
            writerAborts++;

            notifyAll();
        }

        synchronized void commitWriter(TimestampWriter t) {

            check(t);

            // Publish the commit before releasing write locks.
            t.comitted.set(true);

            releaseWrites(t);
            timestamps.remove(t);

            int done = table.tasksFinished.incrementAndGet();

            lastWriterDone = System.nanoTime();

            System.out.println(
                    "Done task " + t.task +
                            " (" + done + "/" +
                            table.myWriter.length + ")");

            notifyAll();
        }

        private void releaseReads(TimestampReader t) {

            if (reader != t) {
                throw new IllegalStateException(
                        "Wrong reader owner");
            }

            // The prefix [0, readCount) represents all held read locks.
            reader = null;
            readCount = 0;
        }

        synchronized void rollbackReader(TimestampReader t) {

            releaseReads(t);
            readerAborts++;

            notifyAll();
        }

        synchronized void commitReader(TimestampReader t) {

            check(t);

            releaseReads(t);
            timestamps.remove(t);

            notifyAll();
        }

        synchronized void awaitWriterProgress()
                throws InterruptedException {

            int done = table.tasksFinished.get();

            while (table.tasksFinished.get() == done &&
                    done < table.myWriter.length) {
                wait();
            }
        }
    }

    static class TimestampWriter extends Writer {

        final Manager manager;

        TimestampWriter(int id, Manager manager) {

            super(id, manager.table);
            this.manager = manager;
        }

        @Override
        public boolean rollback() {

            manager.rollbackWriter(this);
            return true;
        }

        @Override
        public void run() {

            try {

                manager.begin(this, true);

                for (;;) {

                    try {

                        for (int tid : ids_to_update) {

                            manager.writeLock(this, tid);

                            // Save the before image before modifying the tuple.
                            beforeImages.add(
                                    table.getTuple(tid).clone());

                            table.update(
                                    tid,
                                    task,
                                    table.rand.nextDouble()
                                            * table.maxValue);
                        }

                        manager.commitWriter(this);
                        return;

                    } catch (Abort e) {

                        rollback();

                        // Preserve the original timestamp when retrying.
                        manager.begin(this, false);
                    }
                }

            } catch (InterruptedException e) {

                rollback();

                Thread.currentThread().interrupt();

                throw new IllegalStateException(
                        "Writer interrupted", e);
            }
        }
    }

    static class TimestampReader extends Reader {

        final Manager manager;

        boolean woundedWriter;

        long elapsedNanos;
        long dirtyReads;
        long changedReads;

        TimestampReader(Manager manager) {

            super(manager.table);
            this.manager = manager;
        }

        @Override
        public boolean rollback() {

            manager.rollbackReader(this);
            return true;
        }

        @Override
        public void run() {

            try {

                while (table.tasksFinished.get() <
                        table.myWriter.length) {

                    long start = System.nanoTime();

                    manager.begin(this, true);

                    for (;;) {

                        try {

                            un_commited.clear();
                            non_repeatable.clear();

                            // First full-table scan.
                            for (int tid = 0;
                                 tid < table.numTuples;
                                 tid++) {

                                manager.readLock(this, tid);
                                check_query_1(tid);
                            }

                            // Second full-table scan.
                            // All read locks remain held until commit.
                            for (int tid = 0;
                                 tid < table.numTuples;
                                 tid++) {

                                manager.check(this);

                                double[] tuple =
                                        table.getTuple(tid);

                                if (tuple[LockingTable.DATA_VALUE]
                                        != repeatbale_read_checking[tid]) {

                                    non_repeatable.add(
                                            new NonRepeatableReads(
                                                    numExecutions,
                                                    tid));
                                }

                                int writer = (int)
                                        tuple[LockingTable.MODIFIED_BY];

                                if (writer != LockingTable.NOT_MODIFIED &&
                                        !table.myWriter[writer]
                                                .comitted.get()) {

                                    un_commited.add(
                                            new UncommittedReads(
                                                    numExecutions,
                                                    tid,
                                                    writer));
                                }
                            }

                            manager.commitReader(this);
                            break;

                        } catch (Abort e) {

                            rollback();
                            manager.begin(this, false);
                        }
                    }

                    numExecutions++;

                    elapsedNanos += System.nanoTime() - start;

                    dirtyReads += un_commited.size();
                    changedReads += non_repeatable.size();

                    // A fresh younger reader must not repeatedly wound
                    // the same writers without allowing writer progress.
                    if (manager.policy == Policy.YOUNGER_FIRST &&
                            woundedWriter) {

                        manager.awaitWriterProgress();
                    }
                }

            } catch (InterruptedException e) {

                synchronized (manager) {

                    if (manager.reader == this) {
                        rollback();
                    }
                }

                Thread.currentThread().interrupt();

                throw new IllegalStateException(
                        "Reader interrupted", e);
            }
        }
    }

    static void benchmark() throws Exception {

        LockingTable.numTasks = WRITERS;
        LockingTable.numQueriesPerTask = UPDATES;

        LockingTable table =
                new LockingTable(LockingTable.REPEATABLE_READ);

        Manager manager = new Manager(table, POLICY);

        TimestampReader reader =
                new TimestampReader(manager);

        for (int i = 0; i < WRITERS; i++) {
            table.myWriter[i] =
                    new TimestampWriter(i, manager);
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

        System.out.println();
        System.out.println("=== TASK 2: " + POLICY + " ===");

        System.out.println(
                "Writers: " + table.tasksFinished +
                        "/" + WRITERS);

        System.out.println(
                "Updates per writer: " + UPDATES);

        System.out.println(
                "Writer time (ms): " +
                        (manager.lastWriterDone - start)
                                / 1_000_000);

        System.out.println(
                "Total time (ms): " +
                        (System.nanoTime() - start)
                                / 1_000_000);

        System.out.println(
                "Reader executions: " +
                        reader.numExecutions);

        System.out.println(
                "Average reader time incl. retries (ms): " +
                        (reader.numExecutions == 0
                                ? 0
                                : reader.elapsedNanos
                                / reader.numExecutions
                                / 1_000_000));

        System.out.println(
                "Writer aborts: " + manager.writerAborts);

        System.out.println(
                "Reader aborts: " + manager.readerAborts);

        System.out.println(
                "Restored rows: " + manager.restoredRows);

        System.out.println(
                "Dirty reads: " + reader.dirtyReads);

        System.out.println(
                "Non-repeatable reads: " + reader.changedReads);

        // Verify that no transaction state or locks remain.
        if (!manager.timestamps.isEmpty() ||
                !manager.woundedBy.isEmpty() ||
                manager.reader != null) {

            throw new IllegalStateException(
                    "Transaction state was not cleaned up");
        }

        for (TimestampWriter owner : manager.owners) {

            if (owner != null) {
                throw new IllegalStateException(
                        "Leaked write lock");
            }
        }
    }

    // Force a real conflict and verify rollback,
    // not just completion of a benchmark.
    static void selfTest() throws Exception {

        LockingTable.numTasks = 2;
        LockingTable.numQueriesPerTask = 1;

        LockingTable table =
                new LockingTable(LockingTable.REPEATABLE_READ);

        for (Policy p : Policy.values()) {

            table.tasksFinished.set(0);

            Manager m = new Manager(table, p);

            TimestampWriter old =
                    new TimestampWriter(0, m);

            TimestampWriter young =
                    new TimestampWriter(1, m);

            m.begin(old, true);
            m.begin(young, true);

            TimestampWriter winner =
                    p == Policy.OLDER_FIRST ? old : young;

            TimestampWriter victim =
                    p == Policy.OLDER_FIRST ? young : old;

            int row = 1;

            double[] original =
                    table.getTuple(row).clone();

            m.writeLock(victim, row);

            victim.beforeImages.add(
                    table.update(row, victim.task, -123.0));

            ExecutorService pool =
                    Executors.newSingleThreadExecutor();

            try {

                Future<?> f = pool.submit(() -> {

                    m.writeLock(winner, row);
                    return null;
                });

                long deadline =
                        System.nanoTime() +
                                TimeUnit.SECONDS.toNanos(5);

                while (!victim.isRolledBack() &&
                        System.nanoTime() < deadline) {

                    Thread.sleep(1);
                }

                if (!victim.isRolledBack() || f.isDone()) {

                    throw new AssertionError(
                            "Expected wound and wait");
                }

                victim.rollback();

                f.get(5, TimeUnit.SECONDS);

                if (!java.util.Arrays.equals(
                        original, table.getTuple(row))) {

                    throw new AssertionError(
                            "Rollback failed");
                }

                m.commitWriter(winner);

                m.begin(victim, false);
                m.writeLock(victim, row);
                m.commitWriter(victim);

                if (m.writerAborts != 1 ||
                        m.restoredRows != 1 ||
                        m.owners[row] != null ||
                        !m.timestamps.isEmpty()) {

                    throw new AssertionError(
                            "Invalid final state");
                }

                System.out.println(
                        "SELF TEST " + p + ": PASS");

            } finally {

                pool.shutdownNow();
            }
        }
    }

    public static void main(String[] args) throws Exception {

        if (SELF_TEST) {
            selfTest();
        } else {
            benchmark();
        }
    }
}
