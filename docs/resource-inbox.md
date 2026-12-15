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

## Pin an effect across delivery routes

[EXP] `pinEffectSlot` in `src/effect-slot.mjs` adapts reviewed opaque records
to the existing inbox. Keep one canonical resource and effect pair outside
the incoming messages. Pin the same pair on every writer, including after
handoff. The resource determines the shard. The pair determines the conflict
key even if the incoming records have different roots, inputs and decisions.

```js
const slot = pinEffectSlot({ resource, effect });
const event = slot.event({ root, input, decision });
const result = db.deliverBatchAt([{ ticket, event }], retainedCheckpoint);
```

Use nonzero lowercase SHA-256 digests with the `sha256:` prefix. Obtain the
canonical input from the original record. Keep the root and the decision
digest in the evidence. Neither a peer roster nor a namespace, session,
region, transaction nonce or retry counter may supply the resource or
effect key. The adapter rejects extra fields. It preserves the resource,
input and effect bytes used by existing rows. An older encoding of evidence
can therefore conflict with a new record but cannot occupy a second row
for the same pair. Never rewrite the old evidence to make a replay match.

[EXP] A batch conflict rolls back the batch. On an unknown outcome use
the separately pinned read-only reconciliation procedure. The adapter
does not validate the source of a digest, establish common physical
identity across independently selected keys, enforce a divisible budget
or synchronize separate databases. It cannot grant execution. Run
`node --test test/effect-slot*.test.mjs` for the mapping, migration,
four-process contention and compatibility cases.

## Invariants and limits

### Atomic delivery on one database

[EXP] `inbox.deliverBatch(items)` accepts one to 64 plain records of the
form `{ ticket: inbox.route(event.resource), event }`. Each event has the
same four opaque digests as a single delivery. Tickets come from the local
inbox. They carry a shard, owner, generation and experiment label. They
are not credentials. Do not send identity, authority or raw business data.

[D] The inbox snapshots the data before starting a write transaction. It
checks the current route for every item under that transaction, including
copies. A new message occupies one row. An exact copy in storage or earlier
in the batch occupies none. One stale route, conflict or capacity failure
rolls back the whole batch across all affected local shards. Conflicts
raise `BATCH_CONFLICT`. A single `deliver` still returns `CONFLICT`.

[EXP] The response contains `claim_label`, `recorded`, `replayed` and the
checkpoint of the resulting state. The checkpoint is calculated before
releasing the lock and the caller receives it only after commit. The batch
has no durable ID or new table. A replay can return different counts or a
newer checkpoint as the inbox changes. When an acknowledgment is lost,
reconcile against the intact database and a trusted current route. An
unconfirmed outcome must not cause external execution.

[EXP] Run `node --test test/inbox-batch.test.mjs test/inbox-sequences.test.mjs`
to compare boundary cases and all 729 three-step sequences over nine
operations with a two-row memory model. Each step checks the ordered
checkpoint. This bounded local test does not establish distributed atomicity
or the freshness of an external checkpoint.

### Observing rows after a missing reply

[EXP] Use `inbox.observeBatch(items, expectedRoot)` with one to 64 items in
the same format as `deliverBatch`. Obtain a trusted checkpoint root separately
and refresh all local route tickets after migration. The reader checks that
root again inside a single SQLite transaction, even on a previously opened
handle. A different checkpoint or any stale ticket fails the whole read.
The transaction takes the same writer lock as delivery and never inserts,
updates or deletes a row.

[D] The result contains the checkpoint and one observation per item in input
order. `MATCH` means all four digests are present together. `CONFLICT` means
the same resource and input or effect are occupied by a different tuple.
`ABSENT` means neither pair is occupied in this snapshot. Items are compared
only with committed rows. Two queries about an absent input both see absence.
The result cannot identify the writer or establish whether a particular
batch committed. Keep uncertain outcomes quarantined. An absent row gives
no permission to retry an effect.

[EXP] The sequence test now checks these observations after each step.
Run `node --test test/inbox-observe-crash.test.mjs` to compare a missing
reply before and after a local two-shard commit. A retained root in this
test comes from a local control and has no independent authority.

### Comparing the predecessor before a delivery or handoff

[EXP] Use `deliverBatchAt(items, expectedRoot)` when a batch depends on an
exact inbox snapshot. Its inputs and result match `deliverBatch` with one
additional required SHA-256 root. The comparison covers the full inbox,
including unrelated shards. A commit to another shard invalidates the old
root even when all requested route tickets remain current.

[EXP] Use `moveBatchAt(moves, expectedRoot)` to transfer between one and 64
logical shards together. Each entry has exactly `resource`, `ticket` and
`destination`. Supply the current ticket for that resource and a different
region. Each shard may appear only once. Two distinct resource digests that
map to one shard cause `DUPLICATE_SHARD`. A transfer increments the generation
of the entire shard, including resources omitted from the batch. The result
contains `claim_label`, the new `tickets` in input order and the resulting
`checkpoint`. The transfer leaves all messages in place.

[EXP] Both calls validate and copy the request before taking the write lock.
Under `BEGIN IMMEDIATE` they compare the supplied root with the canonical
checkpoint, check the route tickets and apply all changes or none. An old
root produces `CHECKPOINT_MISMATCH` before processing any member. The new
checkpoint is computed under the same lock and returned only after commit.
If two changing operations use one predecessor, at most one may commit.
A batch consisting entirely of exact replays leaves the root unchanged.

[A] The host must retain and distribute the expected root separately.
Opening at an earlier root does not pin subsequent calls. The existing
`deliver`, `deliverBatch` and `move` calls still check routes without
comparing a supplied checkpoint. Use the new methods for all writers that
must share this precondition. They do not prevent an older writer using
the original interface or a simultaneous restore of the file and the host's
root. Never refresh an uncertain operation's root and retry automatically.
Observe the retained history with the designated reader and keep external
execution disabled. A checkpoint describes state and gives no delivery
acknowledgement or external authority.

[EXP] Run `node --test test/inbox-pinned*.test.mjs` for a two-process
race on disjoint shards, bounded model comparison with 256 traces, and
whole-batch rollback, alias, generation and boundary checks. The persistent
file format and checkpoint hash domain remain unchanged.

### Recovery after a lost delivery response

[EXP] Before sending a changing batch, retain the complete predecessor
checkpoint, the independently calculated successor and a recovery plan.
Each plan entry is `{ ticket, event, prior }`. Use `"MATCH"` for rows already
present and `"ABSENT"` for proposed inserts. Include each resource/input and
resource/effect pair once, with at least one proposed insert. Use 1–64 entries.
Keep the original plan and its `reconciliationRoot(plan, beforeRoot, afterRoot)`
outside the inbox and the reply channel. This digest binds the exact order
and includes unchanged rows. The endpoint roots alone cannot detect an
omitted replay. Never derive the retained digest from an incoming message.

[EXP] After losing the reply, use
`reconcileInboxAt(path, plan, beforeRoot, afterRoot, expectedPlanRoot)` to
open a read-only connection and close it after the check. On an existing
handle use `inbox.reconcileBatchAt(plan, beforeRoot, afterRoot, expectedPlanRoot)`.
Both check the full checkpoint, route generations and every planned row
in one SQLite snapshot. A concurrent writer can make progress. They
compute the opposite state in memory, retaining all unrelated rows, capacity
and routes. No delivery or migration is attempted.

| Observed state | Required relation | Observation |
| --- | --- | --- |
| Predecessor | Adding just the absent rows gives the pinned successor | `UNKNOWN` |
| Successor | Removing just those same rows gives the pinned predecessor | `MATCH` |
| Other checkpoint, stale ticket, conflict or inconsistent plan | Reject | Caller must preserve uncertainty |

[A] Match records local state only. Another sender could have written
the same rows. A delayed writer could still commit after a predecessor
observation. Keep the missing response unresolved. Neither observation
allows retry, execution or publication. If the host has progressed past
these pins, use an independently retained newer checkpoint and current
tickets for `observeBatch`. Do not rewind the file or replace old pins to
force a match. This interface cannot detect joint rollback of file and
external history. Local SQLite recovery can maintain its WAL.

### Shared limits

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

### Moving nonempty shards with a reviewed inventory

[EXP] Use `moveReviewedBatchAt(moves, events, expectedRoot)` when the recipient
requires a specific inventory before taking over. Supply the existing
`moveBatchAt` arguments and an independently retained list of plain event
objects, each with exactly `resource`, `input`, `effect` and `evidence` digests.
Do not construct the expected inventory from the transfer response. A route
ticket belongs to the move, not to each inventory row.

[EXP] Under the same writer lock, the inbox checks the full predecessor and
compares the events with every message on the selected shards. Each selected
shard must contain at least one message. A second resource on the same shard
must be included even when another resource names the shard in the move.
The list may be in any order. Repeated rows fail with `DUPLICATE_MANIFEST_ROW`.
Missing, altered or additional rows fail with `MANIFEST_MISMATCH`. A malformed
list, an empty list or one larger than the configured inbox capacity is
invalid. The read-only inventory may include up to 4,096 rows. The limits of
64 moves, deliveries or observations per batch are unchanged.

[EXP] A valid transfer returns the same result as `moveBatchAt`. No inventory
row is inserted and a failed transfer changes no ticket. If the sender expects
two records and only one exists, the receiver cannot infer the second from the
first. Keep an uncertain handoff quarantined until the new checkpoint has been
independently reconciled. A stale file with its old root may still look valid.

[EXP] The inbox checks equality of opaque local messages. The caller must check
the meaning, completeness and freshness of the expected records independently.
The operation grants no permission to execute. Existing handoff methods retain
their original contracts. This opt-in check cannot force all callers to use it.

## Retiring a resource across writer changes

[EXP] `createFencedInbox(path, capacity, resources)` creates a separate opt-in
format. Register 1 to 4,096 different, nonzero SHA-256 resource digests before
processing messages. Each resource must have one canonical conflict identity
across all aliases, routes and senders. Existing databases keep their previous
format. There is no automatic upgrade or new resource enrollment on recovery.

[EXP] A trusted local controller first verifies a withdrawal outside the
inbox. It calls `retire(resource, stop)` with a stable, nonzero SHA-256 digest
of that reviewed stop. The command is terminal for this resource, irrespective
of the sender, input, grant or route. Use this operation only when the entire
resource must remain closed. It cannot represent a partial withdrawal or
subsequent reauthorization. The controller must independently retain the
stop and keep delivery suspended on storage error or uncertainty.

[EXP] Each resource has one preallocated control cell separate from the message
budget. Changing it requires neither free message capacity nor a current writer
ticket. The change and check occur under the same SQLite writer lock as
delivery and handoff. A new stop returns RETIRED, the same stop returns
REPLAY, and a different one fails with STOP_CONFLICT. Each success includes
the current checkpoint. Message capacity does not reserve disk or WAL space.

[EXP] A stale ticket still fails with STALE_WRITER. With the current ticket,
exact old rows still compare as REPLAY and disagreements as CONFLICT.
A new row for a retired or unregistered resource is rejected. A SQLite
trigger applies this check even to the previous INSERT path. A batch that
tries to add a closed input rolls back as a unit. A transfer changes routes
within this same file and leaves controls in place. Its message manifest
still covers messages only. The complete pinned root also covers the sorted
resource roster and all stops. An ABSENT observation never grants permission.

[EXP] Retain the full new root independently. Recover with
`openInbox(path, expectedRoot)`. An old binary cannot verify the new root.
Do not adopt its checkpoint, remove the SQLite guard or copy only messages
on rollback. A storage owner capable of rewriting the schema, switching
files, or rolling back both file and pin is outside the model.

[EXP] If the reply was lost, `reconcileRetirementAt(path, resource, stop,
beforeRoot)` is a read-only check against a separately retained predecessor.
It reports MATCH only when clearing that exact cell reproduces the entire
predecessor, or UNKNOWN when the predecessor remains unchanged. Other
intervening changes require separate reconciliation. A match proves only
the observed local transition. Neither result authorizes a retry or effect.

### Reviewing the stop inventory at a shard handoff

[EXP] Use this optional path for fenced inboxes when both the sending
and receiving controllers must check an exact local transition. The
message-only inventory above cannot enumerate a registered resource
that has never sent a message. Include every such resource, even on
an otherwise empty shard. Do not derive the expected inventory from
the result of a transfer.

- `moves` is the existing ordered list of 1 to 64 moves. Each names a
  registered resource, its complete current ticket and a new region.
  Only one move per shard is allowed.
- `controls` contains exactly one `{ resource, stop }` for each registered
  resource on every selected shard. Use null for an open cell and the
  exact nonzero digest of the locally retained stop for a closed cell.
  Omit all unselected shards. Open cells convey no execution rights.
- `messages` contains every existing delivery on those shards, including
  retained deliveries for closed cells. An empty list is allowed.
  Reordering controls or messages leaves the plan root unchanged.
  The order of moves determines the returned ticket order.

[EXP] Hold the trusted path, resource identities, stop evidence and
previous full checkpoint independently of the writers. The following
steps operate on one intact database. Review and recovery open a
read-only connection. Neither returns a writer.

```js
const inventory = { moves, messages, controls };
const review = reviewFencedHandoff(path, inventory, beforeRoot);
const plan = { ...inventory, beforeRoot, afterRoot: review.afterRoot };
// Independently verify and retain the exact plan and planRoot before dispatch.
const result = db.moveFencedBatchAt(plan, review.planRoot);
// After a lost response, inspect the state without submitting another move.
const observed = reconcileFencedHandoffAt(path, plan, review.planRoot);
```

[D] The plan root binds both complete checkpoint roots and the inventory
using the domain `lifepp:scale-lab:resource-inbox:v1:fenced-handoff`.
Use `fencedHandoffRoot(plan)` to recompute it. Controls are sorted by
resource, messages by resource then input, using binary digest order.
The expected successor differs only in owner and generation on the
selected shards. The writer checks the inventory and the complete source
root under BEGIN IMMEDIATE. It rolls the entire move back if the resulting
checkpoint differs from the reviewed successor. A stop takes its own
transaction and does not depend on movement or available message space.

[EXP] Recovery verifies the same inventory, the actual tickets and the
opposite checkpoint reconstructed by reversing or applying the reviewed
route changes. Exact successor yields MATCH. Exact predecessor yields
UNKNOWN. Any other state, including a later independent stop, requires
separate reconciliation. An equivalent move by another writer can give
the same state. Neither observation proves which process moved the shards
or permits a retry. Never undo a stop to obtain a match.

[A] Trusted reviewers must independently verify stop sources and pin the
mapping to the entire resource. This interface compares opaque digests.
It does not distribute notices, issue grants, replicate across physical
nodes or enforce review on an older writer. The existing persistent
insertion guard stays in force for those writers. Separate copies of the
database or rollback of all external pins remain outside the model.

### Checking an interleaved sequence of retirements and moves

[EXP] `reconcileFencedPathAt(path, steps, expectedPathRoot, latestRoot)` is
a read-only check against the exact latest checkpoint of a fenced inbox.
Use it when the message set stays fixed and a later stop or handoff has
already changed the checkpoint. Keep every reviewed transition and the
latest full root independently of the file being recovered. Do not derive
either pin from an unverified backup.

[EXP] Supply one to 64 transitions in their retained order. No transition
may reuse a checkpoint or leave a gap. A replayed stop changes no state
and takes no step in this list.

- `{ kind: "HANDOFF", plan, planRoot }` carries the complete reviewed plan
  above and its digest, including the original ticket generations, all
  messages and every enrolled cell on the selected shards. Keep idle cells.
- `{ kind: "RETIRE", resource, stop, beforeRoot, afterRoot }` records the
  first transition of one enrolled resource from open to its exact nonzero
  stop digest. All four values are nonzero SHA-256 commitments.

[D] `fencedPathRoot(steps)` validates the input structure, handoff digests
and continuity. It hashes the ordered array with domain
`lifepp:scale-lab:resource-inbox:v1:fenced-path`. Each handoff contributes
`{kind, planRoot}` and each retirement contributes its entire record.
Computing the digest alone cannot verify a transition or make the pin trusted.

[EXP] The reader requires the pinned latest root to equal both the last
successor and the current database root. In a single SQLite snapshot it
works back to the first predecessor, checking every full root, route change,
message inventory and affected control. Only temporary copies are changed.
A match returns `[EXP]`, the final checkpoint, path root and counts. Execution,
retry and production authorization stay false. On disagreement or a missing
pin, quarantine the result. Do not repeat a move, roll back a stop, replace
a pin or resume delivery from an older copy.

[A] Different orders can produce identical terminal rows. MATCH establishes
that the retained path is consistent with that snapshot. It cannot identify
the actual order without independently recorded transitions, identify the
writer, certify freshness, or show which operator saw a reply. An older file
together with all its older pins can still agree. Cross-host replication,
live permission checks, intervening message insertions and external effects
are outside the experiment. Existing single-transition checks retain their
original semantics.

[EXP] Run `node --test test/fenced-path*.test.mjs` for path reconstruction
and process recovery. Run `npm run verify` for the full lab gate.
