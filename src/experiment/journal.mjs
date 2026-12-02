import { DatabaseSync } from "node:sqlite";
import { canonicalize, domainHash } from "../canonical.mjs";

const DOMAIN = "lifepp:lab:experiment-journal:v1";
const GENESIS = domainHash(`${DOMAIN}:genesis`, null);
const ID_PATTERN = /^[A-Za-z0-9._:-]{1,128}$/;
const LABEL = "[EXP]";

function identifier(value) {
  if (typeof value !== "string" || !ID_PATTERN.test(value)) throw new TypeError("INVALID_IDENTIFIER");
  return value;
}

function integer(value, minimum, name) {
  if (!Number.isSafeInteger(value) || value < minimum) throw new RangeError(`INVALID_${name}`);
  return value;
}

function jsonValue(value, limit) {
  const text = JSON.stringify(value, (_, item) => {
    if (item === undefined || typeof item === "function" || typeof item === "symbol"
      || (typeof item === "number" && !Number.isFinite(item))) throw new TypeError("INVALID_JSON_VALUE");
    return item;
  });
  if (Buffer.byteLength(text) > limit) throw new RangeError("PAYLOAD_BUDGET_EXCEEDED");
  return JSON.parse(text);
}

function journalRoot(sequence, previousRoot, event) {
  return domainHash(`${DOMAIN}:event`, { sequence, previous_root: previousRoot, event });
}

function sortedValues(map) {
  return [...map.keys()].sort().map((id) => map.get(id));
}

function applyEvent(tasks, outbox, sequence, event) {
  const task = tasks.get(event.id);
  switch (event.type) {
    case "ENQUEUE":
      if (task) break;
      tasks.set(event.id, { id: event.id, enqueued_at: sequence, payload: event.payload, status: "queued", lease: 0,
        worker: null, claimed_ms: null, deadline_ms: null, result: null });
      return;
    case "CLAIM":
      if (!task || task.status === "done" || event.lease !== task.lease + 1
        || (task.status === "leased" && event.at_ms < task.deadline_ms)
        || event.deadline_ms <= event.at_ms) break;
      Object.assign(task, { status: "leased", lease: event.lease, worker: event.worker,
        claimed_ms: event.at_ms, deadline_ms: event.deadline_ms });
      return;
    case "COMPLETE":
      if (!task || task.status !== "leased" || task.lease !== event.lease || task.worker !== event.worker
        || event.at_ms < task.claimed_ms || event.at_ms >= task.deadline_ms || outbox.has(event.id)) break;
      Object.assign(task, { status: "done", deadline_ms: null, result: event.result });
      outbox.set(event.id, { id: event.id, completed_at: sequence, result: event.result, acknowledged: false });
      return;
    case "ACK_OUTBOX": {
      const item = outbox.get(event.id);
      if (!item || item.acknowledged) break;
      item.acknowledged = true;
      return;
    }
  }
  throw new Error(`INVALID_EVENT_TRANSITION:${event.type}:${event.id}`);
}

export class ExperimentJournal {
  #db;
  #statements = new Map();
  #maxPending;
  #maxPayloadBytes;
  #leaseMs;
  #now;

  constructor(path, { maxPending = 1024, maxPayloadBytes = 16_384, leaseMs = 30_000,
    busyTimeoutMs = 2000, maxDatabasePages = 262_144, now = Date.now } = {}) {
    this.#maxPending = integer(maxPending, 1, "PENDING_BUDGET");
    this.#maxPayloadBytes = integer(maxPayloadBytes, 1, "PAYLOAD_BUDGET");
    this.#leaseMs = integer(leaseMs, 1, "LEASE_DURATION");
    if (typeof now !== "function") throw new TypeError("INVALID_CLOCK");
    this.#now = now;
    const busy = integer(busyTimeoutMs, 0, "BUSY_TIMEOUT");
    const pages = integer(maxDatabasePages, 1, "DATABASE_PAGE_BUDGET");
    this.#db = new DatabaseSync(path);
    try {
      this.#db.exec(`PRAGMA busy_timeout = ${busy}`);
      if (this.#db.prepare("PRAGMA journal_mode = WAL").get().journal_mode !== "wal") {
        throw new Error("DURABLE_WAL_REQUIRED");
      }
      this.#db.exec("PRAGMA synchronous = FULL; PRAGMA foreign_keys = ON; PRAGMA recursive_triggers = ON");
      if (this.#db.prepare(`PRAGMA max_page_count = ${pages}`).get().max_page_count !== pages) {
        throw new Error("EXISTING_DATABASE_EXCEEDS_PAGE_BUDGET");
      }
      this.#db.exec(`
        CREATE TABLE IF NOT EXISTS experiment_events (
          sequence INTEGER PRIMARY KEY,
          previous_root TEXT NOT NULL,
          root TEXT NOT NULL,
          body TEXT NOT NULL
        ) STRICT;
        CREATE TRIGGER IF NOT EXISTS experiment_events_no_update
          BEFORE UPDATE ON experiment_events BEGIN SELECT RAISE(ABORT, 'IMMUTABLE_EVENT'); END;
        CREATE TRIGGER IF NOT EXISTS experiment_events_no_delete
          BEFORE DELETE ON experiment_events BEGIN SELECT RAISE(ABORT, 'IMMUTABLE_EVENT'); END;
        CREATE TABLE IF NOT EXISTS experiment_tasks (
          id TEXT PRIMARY KEY,
          enqueued_at INTEGER NOT NULL REFERENCES experiment_events(sequence),
          payload TEXT NOT NULL,
          status TEXT NOT NULL CHECK (status IN ('queued', 'leased', 'done')),
          lease INTEGER NOT NULL,
          worker TEXT,
          claimed_ms INTEGER,
          deadline_ms INTEGER,
          result TEXT
        ) STRICT;
        CREATE TABLE IF NOT EXISTS experiment_outbox (
          id TEXT PRIMARY KEY REFERENCES experiment_tasks(id),
          completed_at INTEGER NOT NULL REFERENCES experiment_events(sequence),
          result TEXT NOT NULL,
          acknowledged INTEGER NOT NULL CHECK (acknowledged IN (0, 1))
        ) STRICT;
        CREATE INDEX IF NOT EXISTS experiment_tasks_claimable
          ON experiment_tasks(enqueued_at, deadline_ms) WHERE status != 'done';
        CREATE INDEX IF NOT EXISTS experiment_outbox_pending
          ON experiment_outbox(completed_at) WHERE acknowledged = 0;
      `);
    } catch (error) {
      this.#db.close();
      throw error;
    }
  }

  close() { this.#db.close(); }

  #sql(sql) {
    if (!this.#statements.has(sql)) this.#statements.set(sql, this.#db.prepare(sql));
    return this.#statements.get(sql);
  }

  #transaction(fn, write = true) {
    this.#db.exec(write ? "BEGIN IMMEDIATE" : "BEGIN");
    try {
      const result = fn();
      this.#db.exec("COMMIT");
      return result;
    } catch (error) {
      try { this.#db.exec("ROLLBACK"); } catch { /* SQLite may auto-roll back on I/O failure. */ }
      throw error;
    }
  }

  #record(type, properties) {
    const previous = this.#sql("SELECT sequence, root FROM experiment_events ORDER BY sequence DESC LIMIT 1").get();
    const sequence = (previous?.sequence ?? 0) + 1;
    const previousRoot = previous?.root ?? GENESIS;
    const event = { claim_label: LABEL, type, ...properties };
    this.#sql("INSERT INTO experiment_events VALUES (?, ?, ?, ?)")
      .run(sequence, previousRoot, journalRoot(sequence, previousRoot, event), canonicalize(event));
    return sequence;
  }

  counts() {
    const count = (sql) => this.#sql(sql).get().n;
    return this.#transaction(() => ({ claim_label: LABEL,
      queued: count("SELECT count(*) AS n FROM experiment_tasks WHERE status = 'queued'"),
      leased: count("SELECT count(*) AS n FROM experiment_tasks WHERE status = 'leased'"),
      outbox_pending: count("SELECT count(*) AS n FROM experiment_outbox WHERE acknowledged = 0"),
      completed: count("SELECT count(*) AS n FROM experiment_tasks WHERE status = 'done'")
    }), false);
  }

  enqueue({ id, payload }) {
    identifier(id);
    const data = jsonValue(payload, this.#maxPayloadBytes);
    const content = canonicalize(data);
    return this.#transaction(() => {
      const existing = this.#sql("SELECT payload FROM experiment_tasks WHERE id = ?").get(id);
      if (existing) {
        if (existing.payload !== content) throw new Error("IDEMPOTENCY_CONFLICT");
        return { claim_label: LABEL, id, duplicate: true };
      }
      const pending = this.#sql(`SELECT
        (SELECT count(*) FROM experiment_tasks WHERE status != 'done') +
        (SELECT count(*) FROM experiment_outbox WHERE acknowledged = 0) AS n`).get().n;
      if (pending >= this.#maxPending) throw new Error("QUEUE_BACKPRESSURE");
      const sequence = this.#record("ENQUEUE", { id, payload: data });
      this.#sql("INSERT INTO experiment_tasks VALUES (?, ?, ?, 'queued', 0, NULL, NULL, NULL, NULL)")
        .run(id, sequence, content);
      return { claim_label: LABEL, id, duplicate: false };
    });
  }

  claim(worker) {
    identifier(worker);
    return this.#transaction(() => {
      const at = integer(this.#now(), 0, "CLOCK");
      const task = this.#sql(`SELECT id, payload, lease FROM experiment_tasks
        WHERE status != 'done' AND (status = 'queued' OR deadline_ms <= ?) ORDER BY enqueued_at LIMIT 1`).get(at);
      if (!task) return null;
      const deadline = integer(at + this.#leaseMs, 1, "DEADLINE");
      const lease = integer(task.lease + 1, 1, "LEASE");
      this.#record("CLAIM", { id: task.id, worker, lease, at_ms: at, deadline_ms: deadline });
      this.#sql(`UPDATE experiment_tasks SET status = 'leased', worker = ?, lease = ?, claimed_ms = ?, deadline_ms = ?
        WHERE id = ?`).run(worker, lease, at, deadline, task.id);
      return { claim_label: LABEL, id: task.id, payload: JSON.parse(task.payload), worker, lease, deadline_ms: deadline };
    });
  }

  complete({ id, worker, lease, result }) {
    identifier(id);
    identifier(worker);
    integer(lease, 1, "LEASE");
    const data = jsonValue(result, this.#maxPayloadBytes);
    const content = canonicalize(data);
    return this.#transaction(() => {
      const task = this.#sql(`SELECT status, worker, lease, claimed_ms, deadline_ms, result
        FROM experiment_tasks WHERE id = ?`).get(id);
      if (!task || task.worker !== worker || task.lease !== lease) throw new Error("STALE_LEASE");
      if (task.status === "done") {
        if (task.result !== content) throw new Error("IDEMPOTENCY_CONFLICT");
        return { claim_label: LABEL, id, duplicate: true };
      }
      const at = integer(this.#now(), 0, "CLOCK");
      if (task.status !== "leased" || at < task.claimed_ms || at >= task.deadline_ms) throw new Error("STALE_LEASE");
      const sequence = this.#record("COMPLETE", { id, worker, lease, at_ms: at, result: data });
      this.#sql("UPDATE experiment_tasks SET status = 'done', deadline_ms = NULL, result = ? WHERE id = ?").run(content, id);
      this.#sql("INSERT INTO experiment_outbox VALUES (?, ?, ?, 0)").run(id, sequence, content);
      return { claim_label: LABEL, id, duplicate: false };
    });
  }

  pendingOutbox(limit = 100) {
    integer(limit, 1, "OUTBOX_LIMIT");
    return this.#sql(`SELECT id, result FROM experiment_outbox
      WHERE acknowledged = 0 ORDER BY completed_at LIMIT ?`).all(limit)
      .map(({ id, result }) => ({ claim_label: LABEL, id, result: JSON.parse(result) }));
  }

  ackOutbox(id) {
    identifier(id);
    return this.#transaction(() => {
      const item = this.#sql("SELECT acknowledged FROM experiment_outbox WHERE id = ?").get(id);
      if (!item) throw new Error("UNKNOWN_OUTBOX_ID");
      if (item.acknowledged) return { claim_label: LABEL, id, duplicate: true };
      this.#record("ACK_OUTBOX", { id });
      this.#sql("UPDATE experiment_outbox SET acknowledged = 1 WHERE id = ?").run(id);
      return { claim_label: LABEL, id, duplicate: false };
    });
  }

  checkpoint() {
    return this.verify();
  }

  // The caller obtains checkpointRoot and expectedHead over a trusted, separately retained channel.
  verify({ checkpoint, checkpointRoot, expectedHead } = {}) {
    if (Boolean(checkpoint) !== Boolean(checkpointRoot)) throw new Error("CHECKPOINT_TRUST_ANCHOR_REQUIRED");
    return this.#transaction(() => {
      const tasks = new Map();
      const outbox = new Map();
      let sequence = 0;
      let root = GENESIS;
      if (checkpoint) {
        const { checkpoint_root: recordedRoot, ...payload } = checkpoint;
        if (recordedRoot !== checkpointRoot || domainHash(`${DOMAIN}:checkpoint`, payload) !== checkpointRoot) {
          throw new Error("CHECKPOINT_ROOT_MISMATCH");
        }
        sequence = integer(checkpoint.sequence, 0, "CHECKPOINT_SEQUENCE");
        root = checkpoint.journal_root;
        const storedRoot = sequence === 0 ? GENESIS
          : this.#sql("SELECT root FROM experiment_events WHERE sequence = ?").get(sequence)?.root;
        if (root !== storedRoot) throw new Error("CHECKPOINT_JOURNAL_DIVERGENCE");
        for (const task of checkpoint.tasks) tasks.set(task.id, { ...task });
        for (const item of checkpoint.outbox) outbox.set(item.id, { ...item });
      }
      for (const row of this.#sql("SELECT * FROM experiment_events WHERE sequence > ? ORDER BY sequence").iterate(sequence)) {
        const event = JSON.parse(row.body);
        if (row.sequence !== sequence + 1 || row.previous_root !== root || row.body !== canonicalize(event)
          || event.claim_label !== LABEL || row.root !== journalRoot(row.sequence, root, event)) {
          throw new Error(`JOURNAL_ROOT_MISMATCH:${row.sequence}`);
        }
        applyEvent(tasks, outbox, row.sequence, event);
        sequence = row.sequence;
        root = row.root;
      }
      if (expectedHead !== undefined && root !== expectedHead) throw new Error("EXPECTED_HEAD_MISMATCH");
      const actualTasks = this.#sql(`SELECT id, enqueued_at, payload, status, lease, worker, claimed_ms, deadline_ms, result
        FROM experiment_tasks ORDER BY id`).all()
        .map((task) => ({ ...task, payload: JSON.parse(task.payload), result: JSON.parse(task.result) }));
      const actualOutbox = this.#sql("SELECT id, completed_at, result, acknowledged FROM experiment_outbox ORDER BY id").all()
        .map((item) => ({ ...item, result: JSON.parse(item.result), acknowledged: Boolean(item.acknowledged) }));
      const verifiedTasks = sortedValues(tasks);
      const verifiedOutbox = sortedValues(outbox);
      if (canonicalize(actualTasks) !== canonicalize(verifiedTasks) || canonicalize(actualOutbox) !== canonicalize(verifiedOutbox)) {
        throw new Error("JOURNAL_PROJECTION_DIVERGENCE");
      }
      const state = { claim_label: LABEL, sequence, journal_root: root, tasks: verifiedTasks, outbox: verifiedOutbox };
      return { ...state, checkpoint_root: domainHash(`${DOMAIN}:checkpoint`, state) };
    }, false);
  }
}
