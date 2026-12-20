# Advanced Databases – Homework 4

## Locking Protocols and Deadlock Management

Paris Lodron University of Salzburg
Winter Semester 2026/27

## Project Overview

The objective of this homework is to implement and evaluate
transaction management and deadlock-handling strategies in
a simplified Java-based database system.

The implementation uses an in-memory table containing
5,000,000 tuples, concurrent writer transactions and
a read-only transaction.

## Technologies Used

- Java 21
- IntelliJ IDEA
- Java Flight Recorder (JFR)
- Git and GitHub

No external database system or JDBC connection is required.

## Task 1 – Isolation Levels

The original infrastructure was tested using all four
implemented isolation levels.

| Isolation level | Dirty reads | Non-repeatable reads |
|---|---|---|
| READ UNCOMMITTED | Observed | Observed |
| READ COMMITTED | Not observed | Observed |
| REPEATABLE READ | Not observed in completed test | Not observed in completed test |
| SERIALIZABLE | Not observed | Not observed |

During the initial experiments, problems with thread-pool
configuration and read-lock bookkeeping were identified.

Repeated storage of read-lock references caused excessive
memory consumption and eventually an OutOfMemoryError.

These problems were addressed by allocating an additional
worker thread for the reader and clearing released read-lock
references.

A subsequent REPEATABLE READ test with one writer and one
update completed successfully in approximately 355 ms,
without observed deadlocks.

## Task 2 – Timestamp-Based Deadlock Prevention

Task2.java implements two transaction priority strategies:

- Older First: older transactions receive priority.
- Younger First: younger transactions receive priority.

Conflicting transactions can be aborted, rolled back
and restarted. Before images are restored before releasing
locks, and transaction timestamps are preserved during retries.

Shared lock-management operations are synchronized.

### Benchmark Results

| Strategy | Updates per writer | Writers completed | Writer time (ms) | Total time (ms) |
|---|---:|---:|---:|---:|
| Older First | 10 | 10/10 | 291 | 411 |
| Younger First | 10 | 10/10 | 156 | 372 |
| Older First | 100 | 10/10 | 3266 | 3347 |
| Younger First | 100 | 10/10 | 1558 | 1654 |

Both strategies passed the self-tests.

No dirty reads or non-repeatable reads were detected
in the completed benchmark runs.

## Task 3 – Atomic Lock Acquisition

Task3.java implements an atomic lock-acquisition phase.

Before modifying any tuple, a writer must acquire all
required locks. If a lock cannot be acquired, the writer
releases its partially acquired locks, waits and retries.

Three waiting strategies were evaluated:

- Fixed backoff
- Random backoff
- Exponential backoff with jitter

### Benchmark Results

| Strategy | Updates per writer | Writer time (ms) | Total time (ms) | Failed acquisitions |
|---|---:|---:|---:|---:|
| Fixed | 10 | 172 | 233 | 0 |
| Random | 10 | 400 | 459 | 38 |
| Exponential | 10 | 397 | 453 | 11 |
| Fixed | 100 | 2746 | 2808 | 628 |
| Random | 100 | 3117 | 3190 | 203 |
| Exponential | 100 | 2775 | 2843 | 26 |

All 10 writer transactions completed in every benchmark.

With 100 updates per writer, exponential backoff reduced
failed lock-acquisition attempts compared to fixed backoff
while achieving a similar writer execution time.

The atomic acquisition self-test passed.

## Task 4 – Wait-For Graph and Deadlock Resolution

Task4.java implements deadlock detection and resolution
using a custom wait-for graph.

### Wait-For Graph

- Nodes represent active transaction attempts.
- Directed edges represent transactions waiting for locks
  held by other transactions.
- Cycles are checked when lock conflicts occur.
- Waiting relationships are updated when locks are released
  or transactions finish.

### Deadlock Resolution

When a cycle is detected, a victim transaction is selected
and aborted. Its modifications are rolled back using before
images, its locks are released and the transaction is retried.

### Starvation Prevention

Repeatedly aborted transactions can enter a fair exclusive
execution queue. This allows them to retry without competing
with other transactions during the protected attempt.

### Final Benchmark Results

| Measurement | Result |
|---|---:|
| Writers completed | 10/10 |
| Updates per writer | 100 |
| Writer time | 2648 ms |
| Total execution time | 2811 ms |
| Reader executions | 1 |
| Average reader time | 2809 ms |
| Detected cycles | 2 |
| Writer aborts | 1 |
| Reader aborts | 1 |
| Restored rows | 57 |
| Dirty reads | 0 |
| Non-repeatable reads | 0 |

### Correctness Tests

- Cycle detection, rollback and retry: PASS
- Starvation protection: PASS
- Graph and lock cleanup: PASS

The starvation protection mechanism was verified through
a dedicated self-test. No protected attempts were required
during the final benchmark.

## Java Flight Recorder Profiling

Java Flight Recorder was used to investigate memory
allocation, garbage collection and thread activity.

The initial recording identified excessive memory allocation
associated with Transaction.readLockGranted().

Approximately 89.3% of the recorded allocation samples
in the initial profile were associated with this method.

### Initial and Final Profiling Results

| Measurement | Initial program | Task 4 |
|---|---:|---:|
| Garbage collection events | 38 | 16 |
| Full garbage collections | 5 | 0 |
| Longest GC pause | 1521 ms | 59 ms |
| OutOfMemoryError | Yes | No |
| Successful completion | No | Yes |

No allocation samples associated with
Transaction.readLockGranted() were recorded in the
final profile.

Most allocation samples in the final recording were
associated with table initialization.

The recordings used different workloads and durations.
Therefore, these results illustrate the observed memory
and execution behavior rather than a direct speedup
measurement.

## Running the Project

1. Install Java 21.
2. Clone this repository.
3. Open the project in IntelliJ IDEA.
4. Configure Java 21 as the project SDK.
5. Run the desired Java class:

    - LockingTable.java – Task 1
    - Task2.java – Timestamp-based prevention
    - Task3.java – Atomic lock acquisition
    - Task4.java – Deadlock detection and resolution

Run the programs separately.

The benchmark parameters and strategies can be adjusted
in the corresponding Java classes.

## Conclusion

The experiments demonstrate different approaches to
transaction isolation, deadlock prevention and resolution.

Timestamp-based prevention, atomic lock acquisition and
wait-for graph-based resolution successfully completed
all writer transactions in the recorded benchmarks.

Java Flight Recorder helped identify memory-management
problems in the original implementation.

Benchmark results may vary depending on thread scheduling,
workload and hardware configuration.

## Acknowledgements

This project is based on the Java transaction-management
infrastructure provided by the Advanced Databases course.