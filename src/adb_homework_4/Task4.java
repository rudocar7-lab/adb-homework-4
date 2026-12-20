package adb_homework_4;

import java.util.*;
import java.util.concurrent.*;

public class Task4 {
    static final int WRITERS = 10, UPDATES = 100, PROTECT_AFTER = 2;

    static class Abort extends RuntimeException {
        Abort() { super(null, null, false, false); }
    }

    static class State {
        final Transaction tx;
        final boolean reader;
        long sequence;
        int failures;
        volatile boolean aborted;

        State(Transaction tx, boolean reader) {
            this.tx = tx;
            this.reader = reader;
        }
    }

    static class Manager {
        final LockingTable table;
        final State[] owners;
        final Set<State> active = new HashSet<>();
        final Map<State, Integer> waiting = new HashMap<>();
        final Deque<State> priority = new ArrayDeque<>();

        State reader, exclusive;
        int readCount;

        long clock, cycles, writerAborts, readerAborts;
        long restoredRows, protectedAttempts, lastWriterDone;

        Manager(LockingTable table) {
            this.table = table;
            owners = new State[table.numTuples];
        }

        synchronized void begin(State s) throws InterruptedException {

            // Repeated victims get an exclusive retry in FIFO order.
            while (exclusive != null || (!priority.isEmpty() &&
                    (priority.peekFirst() != s || !active.isEmpty()))) {
                wait();
            }

            if (priority.peekFirst() == s) {
                priority.removeFirst();
                exclusive = s;
                protectedAttempts++;
            }

            s.tx.begin_of_transaction();
            s.aborted = false;
            s.sequence = ++clock;
            active.add(s);

            if (s.reader) {
                reader = s;
                readCount = 0;
            }
        }

        void check(State s) {
            if (s.aborted) {
                throw new Abort();
            }
        }

        // Resolve an edge using current lock ownership, not a stale owner ID.
        State blocker(State s, int tid) {

            State owner = owners[tid];

            if (owner != null && owner != s) {
                return owner;
            }

            if (!s.reader && reader != null && tid < readCount) {
                return reader;
            }

            return null;
        }

        // One reader and exclusive writers imply at most one outgoing edge.
        // Follow the chain from the requester in O(number of transactions).
        void detect(State requester) {

            List<State> path = new ArrayList<>();
            Set<State> seen = new HashSet<>();

            State current = requester;

            while (current != null &&
                    !current.aborted &&
                    seen.add(current)) {

                path.add(current);

                Integer tid = waiting.get(current);

                current = tid == null
                        ? null
                        : blocker(current, tid);
            }

            if (current != requester) {
                return;
            }

            State victim = requester;

            for (State s : path) {

                if (s.failures < victim.failures ||
                        (s.failures == victim.failures &&
                                s.sequence > victim.sequence)) {

                    victim = s;
                }
            }

            cycles++;

            victim.aborted = true;

            waiting.remove(victim);

            notifyAll();
        }

        synchronized void lock(State s, int tid)
                throws InterruptedException {

            try {

                for (;;) {

                    check(s);

                    if (blocker(s, tid) == null) {

                        if (s.reader) {

                            if (reader != s || tid != readCount) {
                                throw new IllegalStateException(
                                        "Scan order");
                            }

                            readCount++;

                        } else {

                            if (owners[tid] != null) {
                                throw new IllegalStateException(
                                        "Duplicate lock");
                            }

                            owners[tid] = s;

                            s.tx.writeLockGranted(tid);
                        }

                        return;
                    }

                    waiting.put(s, tid);

                    detect(s);

                    check(s);

                    wait();
                }

            } finally {

                waiting.remove(s);
            }
        }

        // Called only while holding the manager monitor.
        void release(State s) {

            if (s.reader) {

                reader = null;
                readCount = 0;

            } else {

                Writer w = (Writer) s.tx;

                for (int tid : w.myWriteLocks) {

                    if (owners[tid] != s) {
                        throw new IllegalStateException(
                                "Wrong owner");
                    }

                    owners[tid] = null;
                }

                w.myWriteLocks.clear();
                w.beforeImages.clear();
            }

            waiting.remove(s);
            active.remove(s);

            if (exclusive == s) {
                exclusive = null;
            }
        }

        synchronized void rollback(State s, boolean retry) {

            if (!active.contains(s)) {

                priority.remove(s);
                notifyAll();
                return;
            }

            if (s.reader) {

                readerAborts++;

            } else {

                Writer w = (Writer) s.tx;

                // Restore ALL before images before releasing ANY locks.
                for (int i = w.beforeImages.size() - 1;
                     i >= 0;
                     i--) {

                    table.restoreOldTupleValues(
                            w.beforeImages.get(i),
                            w.myWriteLocks.get(i));

                    restoredRows++;
                }

                writerAborts++;
            }

            release(s);

            if (retry && ++s.failures >= PROTECT_AFTER) {
                priority.addLast(s);
            }

            notifyAll();
        }

        synchronized void commit(State s) {

            check(s);

            if (!s.reader) {

                ((Writer) s.tx).comitted.set(true);

                table.tasksFinished.incrementAndGet();

                lastWriterDone = System.nanoTime();
            }

            release(s);

            s.failures = 0;

            notifyAll();
        }

        synchronized void verifyClean() {

            if (!active.isEmpty() ||
                    !waiting.isEmpty() ||
                    !priority.isEmpty() ||
                    reader != null ||
                    exclusive != null ||
                    readCount != 0) {

                throw new AssertionError(
                        "Leaked graph state");
            }

            for (State owner : owners) {

                if (owner != null) {

                    throw new AssertionError(
                            "Leaked lock");
                }
            }
        }
    }

    static class GraphWriter extends Writer {

        final Manager manager;
        final State state;

        GraphWriter(int id, Manager m) {

            super(id, m.table);

            manager = m;

            state = new State(this, false);
        }

        @Override
        public boolean rollback() {

            manager.rollback(state, true);

            return true;
        }

        @Override
        public void run() {

            try {

                for (;;) {

                    manager.begin(state);

                    try {

                        for (int tid : ids_to_update) {

                            manager.lock(state, tid);

                            beforeImages.add(
                                    table.getTuple(tid).clone());

                            table.update(
                                    tid,
                                    task,
                                    table.rand.nextDouble()
                                            * table.maxValue);
                        }

                        manager.commit(state);

                        return;

                    } catch (Abort e) {

                        rollback();
                    }
                }

            } catch (InterruptedException e) {

                manager.rollback(state, false);

                Thread.currentThread().interrupt();

                throw new IllegalStateException(e);

            } catch (RuntimeException e) {

                manager.rollback(state, false);

                throw e;
            }
        }
    }

    static class GraphReader extends Reader {

        final Manager manager;
        final State state;

        long elapsedNanos, dirtyReads, changedReads;

        GraphReader(Manager m) {

            super(m.table);

            manager = m;

            state = new State(this, true);
        }

        @Override
        public boolean rollback() {

            manager.rollback(state, true);

            return true;
        }

        @Override
        public void run() {

            try {

                while (table.tasksFinished.get()
                        < table.myWriter.length) {

                    long start = System.nanoTime();

                    for (;;) {

                        manager.begin(state);

                        try {

                            un_commited.clear();

                            long dirty = 0, changed = 0;

                            for (int tid = 0;
                                 tid < table.numTuples;
                                 tid++) {

                                manager.lock(state, tid);

                                check_query_1(tid);
                            }

                            for (int tid = 0;
                                 tid < table.numTuples;
                                 tid++) {

                                manager.check(state);

                                double[] row =
                                        table.getTuple(tid);

                                if (row[LockingTable.DATA_VALUE]
                                        != repeatbale_read_checking[tid]) {

                                    changed++;
                                }

                                int writer =
                                        (int) row[LockingTable.MODIFIED_BY];

                                if (writer != LockingTable.NOT_MODIFIED &&
                                        !table.myWriter[writer]
                                                .comitted.get()) {

                                    dirty++;
                                }
                            }

                            manager.commit(state);

                            dirtyReads += dirty + un_commited.size();

                            changedReads += changed;

                            break;

                        } catch (Abort e) {

                            rollback();
                        }
                    }

                    numExecutions++;

                    elapsedNanos += System.nanoTime() - start;
                }

            } catch (InterruptedException e) {

                manager.rollback(state, false);

                Thread.currentThread().interrupt();

                throw new IllegalStateException(e);

            } catch (RuntimeException e) {

                manager.rollback(state, false);

                throw e;
            }
        }
    }

    static void selfTest() throws Exception {

        LockingTable.numTasks = 2;
        LockingTable.numQueriesPerTask = 2;

        LockingTable table =
                new LockingTable(LockingTable.REPEATABLE_READ);

        Manager m = new Manager(table);

        GraphWriter a = new GraphWriter(0, m);
        GraphWriter b = new GraphWriter(1, m);

        m.begin(a.state);
        m.begin(b.state);

        double[] original = table.getTuple(2).clone();

        m.lock(a.state, 1);
        m.lock(b.state, 2);

        b.beforeImages.add(
                table.update(2, b.task, -123));

        ExecutorService pool =
                Executors.newSingleThreadExecutor();

        try {

            Future<?> f = pool.submit(() -> {

                m.lock(a.state, 2);

                return null;
            });

            long deadline =
                    System.nanoTime() +
                            TimeUnit.SECONDS.toNanos(5);

            for (;;) {

                synchronized (m) {

                    if (m.waiting.containsKey(a.state)) {
                        break;
                    }
                }

                if (System.nanoTime() > deadline) {

                    throw new AssertionError(
                            "Missing edge");
                }

                Thread.sleep(1);
            }

            try {

                m.lock(b.state, 1);

                throw new AssertionError(
                        "Cycle not detected");

            } catch (Abort expected) {

                b.rollback();
            }

            f.get(5, TimeUnit.SECONDS);

            if (!Arrays.equals(original, table.getTuple(2)) ||
                    m.cycles != 1 ||
                    m.restoredRows != 1 ||
                    m.owners[2] != a.state) {

                throw new AssertionError(
                        "Invalid rollback");
            }

            m.commit(a.state);

            m.begin(b.state);

            m.lock(b.state, 2);

            m.commit(b.state);

            m.verifyClean();

            System.out.println(
                    "SELF TEST CYCLE, ROLLBACK AND RETRY: PASS");

            // Simulate repeated aborts to verify the protected retry gate.
            for (int i = 0; i < PROTECT_AFTER; i++) {

                m.begin(b.state);

                m.rollback(b.state, true);
            }

            m.begin(b.state);

            CountDownLatch started =
                    new CountDownLatch(1);

            Future<?> other = pool.submit(() -> {

                started.countDown();

                m.begin(a.state);

                m.commit(a.state);

                return null;
            });

            if (!started.await(5, TimeUnit.SECONDS)) {

                throw new AssertionError(
                        "Missing contender");
            }

            synchronized (m) {

                if (m.exclusive != b.state ||
                        m.active.size() != 1 ||
                        m.protectedAttempts != 1 ||
                        other.isDone()) {

                    throw new AssertionError(
                            "Invalid protected attempt");
                }
            }

            m.commit(b.state);

            other.get(5, TimeUnit.SECONDS);

            m.verifyClean();

            System.out.println(
                    "SELF TEST STARVATION PROTECTION: PASS");

        } finally {

            pool.shutdownNow();
        }
    }

    static void benchmark() throws Exception {

        LockingTable.numTasks = WRITERS;
        LockingTable.numQueriesPerTask = UPDATES;

        LockingTable table =
                new LockingTable(LockingTable.REPEATABLE_READ);

        Manager m = new Manager(table);

        GraphReader reader = new GraphReader(m);

        for (int i = 0; i < WRITERS; i++) {

            table.myWriter[i] = new GraphWriter(i, m);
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

        long total =
                (System.nanoTime() - start) / 1_000_000;

        m.verifyClean();

        if (reader.dirtyReads != 0 ||
                reader.changedReads != 0) {

            throw new AssertionError(
                    "Isolation anomaly");
        }

        System.out.println(
                "\n=== TASK 4: WAIT-FOR GRAPH ===");

        System.out.println(
                "Writers: " + table.tasksFinished +
                        "/" + WRITERS);

        System.out.println(
                "Updates per writer: " + UPDATES);

        System.out.println(
                "Writer time (ms): " +
                        (m.lastWriterDone - start)
                                / 1_000_000);

        System.out.println(
                "Total time (ms): " + total);

        System.out.println(
                "Reader executions: " + reader.numExecutions);

        System.out.println(
                "Average reader time incl. retries (ms): " +
                        (reader.numExecutions == 0
                                ? 0
                                : reader.elapsedNanos
                                / reader.numExecutions
                                / 1_000_000));

        System.out.println(
                "Detected cycles: " + m.cycles);

        System.out.println(
                "Writer aborts: " + m.writerAborts);

        System.out.println(
                "Reader aborts: " + m.readerAborts);

        System.out.println(
                "Restored rows: " + m.restoredRows);

        System.out.println(
                "Protected attempts: " + m.protectedAttempts);

        System.out.println(
                "Dirty reads: " + reader.dirtyReads);

        System.out.println(
                "Non-repeatable reads: " + reader.changedReads);

        System.out.println(
                "Graph and lock cleanup: PASS");
    }

    public static void main(String[] args) throws Exception {

        selfTest();

        benchmark();
    }
}
