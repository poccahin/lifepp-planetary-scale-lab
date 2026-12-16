# [EXP] HERE receipt relocation across local processes

This experiment uses the existing [fenced resource inbox](resource-inbox.md)
and the effect-slot adapter. It runs on one host with a temporary SQLite WAL
database. The test controls all processes, retains the reviewed plans outside
the database and moves one closed file between distinct directories. The
two logical owners use the lab's region names. No site data is required.

## Run

Use Node with built-in SQLite enabled. From the repository root run

```sh
node --test test/here-handoff.test.mjs
node test/here-handoff.test.mjs --report > /tmp/here-handoff.json
```

The test compares two fresh runs. The second command writes a canonical
report. Recompute its reportRoot with the repository's domainHash on the
remaining fields after removing reportRoot. The domain is
`lifepp:scale-lab:here-handoff:v1:report`. The report excludes process IDs,
timestamps and temporary paths. The standard npm test glob includes this file.

## Cases and identity

Each row below uses a distinct synthetic order, one occupied effect slot
and a separate unspent control resource. The controls exercise retirement
before any insertion. They carry no credential or external revocation claim.

| ID | Activity | Duplicate challenge |
| --- | --- | --- |
| S01 | Accessible route survey | New survey input for one result |
| D02 | Check pickup and seal compartment | New check for one seal result |
| D01 | Two-item delivery to the designated recipient | Same order switches to assisted confirmation |
| H01 | Assisted handoff without a phone | Same order switches to regular confirmation |
| R01 | Refusal and return | New confirmation for one return |

The order determines the resource and original effect. Changing a channel
retains both and changes the input. D01 and H01 are separate orders in the
seed. On a single order the alternate channel cannot create another receipt.
The test also changes only the proposed effect on the original input. The
opaque result digests do not establish that either physical item arrived.

## What must hold

1. Seed five rows and verify five other resources have no rows before
   retiring them. A manifest missing any tested row fails review.
2. Review a complete inventory and pin both roots before the handoff.
   Keep a source handle open while a child commits the move and suppresses
   its reply. Try a fresh input and fresh effect through the old tickets.
   Each must fail with STALE_WRITER. Close the source process.
3. Read-only reconciliation must find MATCH for the committed transition.
   The old backup must fail to open under the successor checkpoint. Ensure
   the closed file has no pending WAL or journal data before relocating it.
4. A fresh process opens the successor at the reviewed root. Historical
   observations must match. Exact repeats return REPLAY. Reusing either
   input or effect with different content returns CONFLICT. Unspent stops
   must still reject new deliveries. The root and count stay unchanged.
5. Repeat the handoff from B to A at generation three. Check all earlier
   tickets, including the original generation with the same owner name.
   This is a forward transition. Restoring the old snapshot would discard
   history and fencing.
6. Start a separate third attempt that drops the reply before committing.
   Reconciliation returns UNKNOWN and no retry occurs. Check the ordered
   path of five retirements and two committed moves against the final root.

## Evidence limits

The lost replies are injected by suppressing stdout at known boundaries.
No machine crash, partition, independently hosted replica, or durable remote
checkpoint service is exercised. An old database supplied with its old pins
can still agree. A cooperative source shutdown and an independently retained
latest root are assumptions. The old handle test checks stale tickets only.
It does not enforce operating-system access policy or prevent a process with
file access from reading the current route.

For a field acceptance run, separately verify independent ownership and
checkpoint custody, stale-site isolation under network loss, recovery after
power failure, and device-side deduplication against one business identity.
An inbox MATCH concerns local digests only. The external outcome remains
UNKNOWN. Execution, retry and production authorization remain false.
