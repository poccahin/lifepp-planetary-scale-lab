# [EXP] One order across five HERE activities

Run `node --test test/here-order.test.mjs test/here-handoff.test.mjs` from
the repository root with the same Node runtime as CI. The first file tests
one reviewed two-parcel order per case. The [relocation test](here-handoff.md)
uses five separate synthetic orders. Neither experiment shares a production root.

## What the inbox remembers

| Activity | Host supplies | Recorded slot |
| --- | --- | --- |
| S01 | Reviewed route version and evidence digest | Survey per order |
| D02 | Reviewed locked load for both parcels | Load per order, after exact survey |
| D01 | Recipient receipt at the agreed point | Disposition per parcel |
| H01 | Assisted verification of the same recipient at that point | Same disposition |
| R01 | Refusal at that point, then separate dock receipt | Same disposition, then one return linked to that refusal |

An unresolved observation occupies the same disposition. The experiment
has no operation to release it. A refusal alone never confirms return or
refund. Signing channel, writer, input ID, evidence, credential root and
manifest version cannot select another disposition. Input IDs are unique
within the order. A changed plan under that order cannot reuse its survey.
The manifest fixes the parcel sequence. Presenting the reversed pair is a
different plan. A new route needs separate review outside this experiment.

## Assumptions and checks

A trusted host selects one stable order ID, both parcel IDs, the reviewed
manifest, recipient, merchant, location digests, current route ticket and
independently retained checkpoint. All IDs are nonzero SHA-256 strings.
The host supplies a fenced inbox containing the order resource. It must
verify evidence, identities, scope, sealing, freshness and route availability
before modeling an observation. A digest alone cannot prove those facts.

The adapter observes exact predecessors, then compares the same checkpoint
inside the inbox write transaction. Any interleaving change invalidates that
pin. The race releases four independent SQLite connections from one barrier.
Only one local disposition row may be inserted. After updating the read pin
the winner can retrieve history while three different inputs conflict.
A stop before a second parcel is recorded must survive a database reopen.

The input records are synthetic and the four local writers have no external
credentials. The digest store is not a policy service. A caller with direct
database access is outside this experiment. No network, dispatch, settlement,
billing, independent witness, exposure of identity data or production grant
is involved. All execution, retry and production flags stay false.

## [EXP] One order through two changes of writer

Run `node --test test/here-order-handoff.test.mjs`. Given the independently
retained manifest and original receipt, `order.describeDisposition(channel,
receipt)` reconstructs three expected rows in order (survey, load, one
disposition). It performs no database read or write. It cannot confirm any
observation. Include every additional row and control on the selected shard
in the handoff review, including any second disposition or dock receipt.
An incomplete inventory must fail, even if the three rows match.

One local inbox starts with the first parcel UNKNOWN and the other unused.
Separate processes commit A → B, retire the order at B and transfer it back
to A, withholding each reply. Read-only reconciliation checks the retained
plans and the ordered path. Generation one stays stale on return. The
unresolved disposition still conflicts with all other channels. The empty
sibling remains absent and cannot receive a new disposition after retirement.
A disposable pre-retirement copy accepts that same sibling once as a
positive control. It never supplies the authoritative path or checkpoint.
An earlier copy fails under the newer checkpoint.

This is synthetic evidence on one host. The test harness keeps the pins,
controls all writers and closes them before copying the database. It does
not establish independent custody, cross-site fencing, a real revocation,
a physical outcome, financial settlement or production permission.
