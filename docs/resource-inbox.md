# Local resource inbox experiment

[EXP] This experiment covers message deduplication during a change of writer.
It records opaque digests in a single SQLite database on one host. It never
decides whether a request is authorized, verifies a grant, submits a transaction
or dispatches an effect. All four workload profiles are simulated.

## Run and check

Use a Node version with built-in SQLite enabled, such as Node 22.13+ or Node 24.
Run from the checkout and keep timing samples outside the deterministic reports.

```sh
node --test test/resource-inbox.test.mjs
node scripts/measure-inbox.mjs 128 > ../inbox-measurement.json
node scripts/measure-inbox.mjs --verify ../inbox-measurement.json
```

[M] Four local child processes open the same database before the start barrier.
Each sends one message per slot. Choose an even slot count from 2 through 1024.
The default is 128. Even slots carry identical messages. Odd slots carry four
different evidence digests for the same input and effect. Every slot must have
exactly one recorded message. A fifth process writes a separate message and
exits before sending an acknowledgment. The parent reopens the database, moves
the shard, checks rejection of the old writer and reconciles each result. It
also checks that capacity cannot grow on restart.

[M] Each worker reports per-delivery wall time in microseconds, CPU time for
its loop and process peak RSS in KiB. Percentiles use nearest rank over every
timed delivery, including replay and conflict. The attempts per second measure
the interval from barrier release through child exit. This includes IPC and
message generation. The extra crash, recovery and handoff are outside that
interval. File sizes cover the database and sidecars immediately after the
fifth process exits. None of these measurements describes network throughput.

[D] Verification binds the sample to the local source bytes, checks the
canonical JSON and domain-separated root, recounts outcomes and recomputes
percentiles. A separate in-memory replay reconstructs the expected checkpoint
from the recorded winners and final route. This tests internal consistency.
An unsigned sample cannot authenticate its timing, host, or collection history.

## Invariants and limits

- [D] A canonical resource digest determines one of 64 logical shards.
  The database retains one owner and increasing generation per shard.
  Handoff compares both fields under the same write lock as delivery.
  Returning to the original owner cannot restore an earlier generation.
- [D] The unique pairs are (resource, input) and (resource, effect).
  Changed evidence on either occupied pair is a conflict. Exact replay
  produces no new row. Routes, profiles and process identities cannot
  change this domain. Distinct resources may use the same input or effect.
- [EXP] Each delivery contains exactly four SHA-256 digests. An inbox retains
  at most 4096 messages, with no eviction. New entries fail at capacity.
  SQLite uses WAL, full synchronization, a 4096-page database limit, a
  64-page auto-checkpoint threshold and a three-second busy timeout. The
  threshold does not cap WAL bytes. Each worker has a 20-second deadline.
- [A] Callers are trusted local test processes. Regions are labels. One intact
  database, trusted paths and a working filesystem are required. A separately
  retained root can detect a stale database on open. Without that root the
  experiment cannot detect a rollback. Separate database copies can diverge.
  No partition-tolerant replication, independent checkpoint service, proof of
  exactly-once execution, live multi-node acceptance or production gate is
  provided.
