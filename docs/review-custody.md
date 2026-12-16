# [EXP] Retaining previously verified review references

A stopped business inbox stays closed. A separate ordinary inbox can retain
opaque references to conflicting histories for one original attempt.
Its only effect is local record keeping. Scale does not authenticate a
review, select a winning response, authorize execution or release a hold.

The trusted caller first verifies the complete source records and enrolls
the original resource, effect and attempt independently of the file. For
example, a host checking an interrupted operation can pin the stopped
transaction, including the original request and decision, as the attempt.
New channels, plans, actors, keys or regions must never choose a new
resource identity. The host must prevent multiple enrollments of a slot.
Keep the raw signed evidence separately.

## Host contract

All fields are nonzero lowercase SHA-256 digests with a `sha256:` prefix.
Use plain closed records and dense arrays. Never accept a submitted
report or an untrusted list of digests as evidence of verification.

* `pinReviewCustody({ resource, effect, attempt })` fixes one enrollment.
  A header makes even the zero-review state specific to that enrollment.
* Each record has exactly `{ position, conflict, review, binding }`.
  The position identifies one plan and delivery position. The conflict
  names one pair of divergent histories there. The review commits to
  an individual verification. The binding commits to the host's retained
  evidence for that review, including both branches. The host checks
  these relationships before appending. Review and binding must each
  be unique. A conflict cannot span positions.
* `root(records)` predicts the complete standard inbox checkpoint. Sort
  order and batch boundaries do not matter. Capacity is one header plus
  up to 63 reviews. Do not evict records or open a new store on overflow.
* `create(path)` requires a fresh path and returns the initial root.
  A crash before the header commits leaves an unusable file. Quarantine
  it. Never initialize over an existing enrollment.
* Before calling `appendAt(path, prior, added, beforeRoot, afterRoot)`,
  independently retain both inventories and predicted checkpoints.
  The addition must be nonempty and disjoint. The whole predecessor root
  is compared inside the same SQLite transaction as the inserts. Competing
  writers must reconcile and obtain approval for a new extension.
* On a lost response call `inspectAt(path, complete, afterRoot)` in a
  quiescent recovery window. This uses a read-only connection, checks
  every expected row and reconstructs the empty predecessor. It accepts
  only the exact enrolled target. A mismatch or exception leaves the
  outcome unknown. Do not automatically resubmit, repair, infer a pin
  from the file or fall back to a predecessor.

Keep the host's **latest complete inventory and checkpoint outside the
failure domain of the recovering copy**. A digest supplied by the same
rolled-back process cannot establish freshness. If the host and all
copies rewind together, a valid earlier snapshot can still match.
Use a trusted local directory, stable paths and one dedicated database
per enrollment. No route changes, generic inbox writes, handoffs or
untrusted file replacement during a call are supported. This experiment
uses the [ordinary inbox](resource-inbox.md) layout with the initial 64
routes. Keep that schema intact. The checkpoint covers capacity, route
and message data. It cannot attest to the SQLite schema or file origin.

A match describes a local snapshot only. It does not prove independent
custody, global uniqueness, transport delivery, physical effect, consensus,
production readiness or finality.
