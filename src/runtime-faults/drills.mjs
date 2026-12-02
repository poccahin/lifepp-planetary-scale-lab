import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import { request } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { backup, DatabaseSync } from "node:sqlite";
import { fileURLToPath } from "node:url";
import { ExperimentJournal } from "../experiment/journal.mjs";

const label = "[EXP]";
const peerScript = fileURLToPath(new URL("./peer.mjs", import.meta.url));
const timeoutMs = 5000;
export const workload = Object.freeze({
  claim_label: label,
  transport: "HTTP_OVER_LOOPBACK_TCP",
  storage: "SQLITE_WAL_FULL_SYNC",
  scope: "OWNED_CHILD_PROCESSES_ONE_HOST",
  lease_ms: 120_000,
  application_clock_offset_ms: 240_000,
  database_writer_busy_timeout_ms: 100,
  database_max_pages: 24,
  quota_attempt_bytes: 60 * 1024
});

function elapsed(start) {
  return Number(process.hrtime.bigint() - start);
}

function waitForMessage(child, predicate) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => finish(new Error("FAULT_PEER_IPC_TIMEOUT")), timeoutMs);
    function finish(error, value) {
      clearTimeout(timer);
      child.off("message", receive);
      child.off("close", close);
      child.off("error", finish);
      if (error) reject(error);
      else resolve(value);
    }
    function receive(value) {
      if (predicate(value)) finish(null, value);
    }
    function close(code, signal) {
      finish(new Error(`FAULT_PEER_CLOSED:${code}:${signal}`));
    }
    child.on("message", receive).once("close", close).once("error", finish);
  });
}

function rpc(port, nonce, operation, value) {
  return new Promise((resolve, reject) => {
    const body = JSON.stringify(value);
    const req = request({ hostname: "127.0.0.1", port, path: `/${operation}`, method: "POST", agent: false,
      headers: { "x-local-peer": nonce, "content-type": "application/json", "content-length": Buffer.byteLength(body) }
    }, (res) => {
      const chunks = [];
      res.on("error", reject);
      res.on("data", (chunk) => chunks.push(chunk));
      res.on("end", () => {
        try {
          const payload = JSON.parse(Buffer.concat(chunks).toString("utf8"));
          if (res.statusCode !== 200) reject(Object.assign(new Error(payload.code), payload, { status: res.statusCode }));
          else resolve(payload);
        } catch (error) { reject(error); }
      });
    });
    req.setTimeout(timeoutMs, () => req.destroy(new Error("FAULT_RPC_TIMEOUT")));
    req.on("error", reject);
    req.end(body);
  });
}

async function probeFailure(probe, expectation) {
  let observed;
  await assert.rejects(probe, (error) => {
    observed = Object.fromEntries(Object.keys(expectation).map((key) => [key, error[key]]));
    assert.deepEqual(observed, expectation);
    return true;
  });
  return observed;
}

export async function runRuntimeFaults() {
  const dir = await mkdtemp(join(tmpdir(), "lifepp-fault-drills-"));
  const primaryPath = join(dir, "primary.sqlite");
  const children = new Set();
  const results = [];

  async function startPeer(path) {
    const child = fork(peerScript, [path, "0", String(workload.lease_ms), String(workload.database_writer_busy_timeout_ms)], {
      execArgv: [], stdio: ["ignore", "ignore", "inherit", "ipc"]
    });
    const closed = new Promise((resolve) => child.once("close", (code, signal) => resolve({ code, signal })));
    const stop = () => {
      child.kill("SIGKILL");
      return closed;
    };
    children.add(stop);
    child.once("close", () => children.delete(stop));
    const { port, nonce } = await waitForMessage(child, (message) => message.ready === true);
    let controlId = 0;
    return {
      stop,
      pid: child.pid,
      call: (operation, payload = {}) => rpc(port, nonce, operation, payload),
      async set(mode, value = null) {
        const id = ++controlId;
        const pending = waitForMessage(child, (message) => message.id === id);
        child.send({ id, mode, value }, (error) => { if (error) child.emit("error", error); });
        return pending;
      }
    };
  }

  async function record(scenario, drill) {
    const start = process.hrtime.bigint();
    try {
      const observed = await drill();
      results.push({ claim_label: label, scenario, observed: { claim_label: label, ...observed },
        elapsed_ns: elapsed(start), passed: true });
    } catch (error) {
      throw new Error(`RUNTIME_FAULT_DRILL_FAILED:${scenario}`, { cause: error });
    }
  }

  try {
    let primary = await startPeer(primaryPath);
    let originalLease;
    let trustedCheckpoint;
    await record("PROCESS_CRASH_AND_RESTART", async () => {
      await primary.call("enqueue", { id: "crash-task", payload: { value: 1 } });
      originalLease = await primary.call("claim", { worker: "before-crash" });
      assert.equal(originalLease.id, "crash-task");
      trustedCheckpoint = await primary.call("checkpoint");
      const originalPid = primary.pid;
      const start = process.hrtime.bigint();
      const exit = await primary.stop();
      assert.deepEqual(exit, { code: null, signal: "SIGKILL" });
      primary = await startPeer(primaryPath);
      assert.notEqual(primary.pid, originalPid);
      const after = await primary.call("checkpoint");
      assert.deepEqual(after, trustedCheckpoint);
      return { exit_signal: exit.signal, process_replaced: true, pre_crash_checkpoint_root: trustedCheckpoint.checkpoint_root,
        recovery_checkpoint_root: after.checkpoint_root, leased_task_retained: true, restart_to_verified_ns: elapsed(start) };
    });

    await record("APPLICATION_CLOCK_OFFSET", async () => {
      assert.equal(await primary.call("claim", { worker: "after-crash" }), null);
      const offset = workload.application_clock_offset_ms;
      await primary.set("clock", offset);
      const retry = await primary.call("claim", { worker: "after-crash" });
      assert.equal(retry.id, originalLease.id);
      assert.equal(retry.lease, originalLease.lease + 1);
      await primary.set("clock", -offset);
      const stale = await probeFailure(primary.call("complete", { ...originalLease, result: "stale" }), { code: "STALE_LEASE" });
      await primary.set("clock", offset);
      await primary.call("complete", { ...retry, result: "recovered" });
      await primary.set("clock", 0);
      const receipts = await primary.call("outbox");
      assert.deepEqual(receipts.map(({ id, result }) => ({ id, result })), [{ id: retry.id, result: "recovered" }]);
      return { injected_offsets_ms: [offset, -offset], clock_scope: "APPLICATION_ONLY", prior_lease: originalLease.lease,
        recovered_lease: retry.lease, stale_completion: stale, completion_receipts: receipts };
    });

    await record("LOCAL_TCP_PARTITION", async () => {
      const before = await primary.call("checkpoint");
      await primary.set("partition", true);
      const disconnected = await probeFailure(primary.call("enqueue", { id: "isolated", payload: "synthetic" }), { code: "ECONNRESET" });
      const control = await primary.set("partition", false);
      assert.deepEqual(await primary.call("checkpoint"), before);
      assert.equal(control.rejectedConnections, 1);
      return { injector: "PEER_SOCKET_DESTROY_BEFORE_HANDLER", transport_failure: disconnected,
        rejected_connections: control.rejectedConnections, journal_root: before.journal_root };
    });

    await record("LOST_ACK_AND_DUPLICATE_DELIVERY", async () => {
      const submission = { id: "retry-after-ack-loss", payload: { value: 2 } };
      const before = await primary.call("checkpoint");
      await primary.set("drop-ack");
      const disconnected = await probeFailure(primary.call("enqueue", submission), { code: "ECONNRESET" });
      const after = await primary.call("checkpoint");
      assert.equal(after.sequence, before.sequence + 1);
      const retry = await primary.call("enqueue", submission);
      assert.equal(retry.duplicate, true);
      const control = await primary.set("stats");
      assert.equal(control.droppedEnqueueAcks, 1);
      assert.deepEqual(await primary.call("checkpoint"), after);
      return { injector: "PEER_SOCKET_DESTROY_AFTER_HANDLER", transport_failure: disconnected, dropped_acks: control.droppedEnqueueAcks,
        journal_sequence_delta: after.sequence - before.sequence, retry_receipt: retry };
    });

    await record("REORDERED_DELIVERY", async () => {
      const producerOrder = ["sequence-1", "sequence-2"];
      const delivered = [];
      for (const id of [...producerOrder].reverse()) {
        const receipt = await primary.call("enqueue", { id, payload: { producer_sequence: producerOrder.indexOf(id) + 1 } });
        assert.equal(receipt.duplicate, false);
        delivered.push(receipt.id);
      }
      const first = await primary.call("claim", { worker: "reorder-worker" });
      assert.equal(first.id, "retry-after-ack-loss");
      const jobs = [];
      const accepted = [];
      for (const id of delivered) {
        const job = await primary.call("claim", { worker: "reorder-worker" });
        assert.equal(job.id, id);
        jobs.push(job.id);
        accepted.push(await primary.call("complete", { ...job, result: job.payload.producer_sequence }));
      }
      assert.deepEqual(jobs, delivered);
      return { producer_order: producerOrder, delivered_order: delivered, claim_order: jobs, completion_receipts: accepted };
    });

    await record("DATABASE_WRITER_UNAVAILABLE", async () => {
      const before = await primary.call("checkpoint");
      const blocker = new DatabaseSync(primaryPath);
      const submission = { id: "write-while-locked", payload: "synthetic" };
      let failure;
      try {
        blocker.exec("BEGIN IMMEDIATE");
        failure = await probeFailure(primary.call("enqueue", submission), { status: 503, sqlite_primary_code: 5 });
      } finally {
        blocker.close(); // Releases the owned test transaction and its writer lock.
      }
      const afterFailure = await primary.call("checkpoint");
      assert.deepEqual(afterFailure, before);
      const receipt = await primary.call("enqueue", submission);
      assert.equal(receipt.duplicate, false);
      return { sqlite_error: failure, storage_checkpoint_root_before: before.checkpoint_root,
        storage_checkpoint_root_after_failed_write: afterFailure.checkpoint_root, receipt_after_unlock: receipt };
    });

    await record("DATABASE_PAGE_QUOTA_EXHAUSTION", async () => {
      const quota = new ExperimentJournal(join(dir, "quota.sqlite"), {
        maxDatabasePages: workload.database_max_pages, maxPayloadBytes: 64 * 1024
      });
      try {
        const before = quota.checkpoint();
        let primaryCode;
        assert.throws(() => quota.enqueue({ id: "over-quota", payload: "x".repeat(workload.quota_attempt_bytes) }), (error) => {
          primaryCode = error.errcode & 255;
          return primaryCode === 13;
        });
        const afterFailure = quota.checkpoint();
        assert.deepEqual(afterFailure, before);
        const receipt = quota.enqueue({ id: "within-quota", payload: "small" });
        assert.equal(receipt.duplicate, false);
        return { storage_scope: "SQLITE_PAGE_QUOTA", page_limit: workload.database_max_pages,
          attempted_payload_bytes: workload.quota_attempt_bytes, sqlite_primary_code: primaryCode,
          checkpoint_root_before: before.checkpoint_root, checkpoint_root_after_failed_write: afterFailure.checkpoint_root,
          receipt_after_rejection: receipt };
      } finally {
        quota.close();
      }
    });

    await record("REGIONAL_STAND_IN_OUTAGE", async () => {
      const standby = await startPeer(join(dir, "regional-stand-in.sqlite"));
      const before = await primary.call("checkpoint");
      const offline = primary;
      const exit = await offline.stop();
      const failure = await probeFailure(offline.call("counts"), { code: "ECONNREFUSED" });
      const receipt = await standby.call("enqueue", { id: "stand-in-only", payload: "synthetic" });
      assert.equal(receipt.duplicate, false);
      primary = await startPeer(primaryPath);
      const after = await primary.call("checkpoint");
      assert.deepEqual(after, before);
      assert.equal(after.tasks.some(({ id }) => id === receipt.id), false);
      return { scope: "TWO_ISOLATED_PROCESSES_ONE_HOST", exit_signal: exit.signal, stopped_endpoint: failure,
        healthy_stand_in_receipt: receipt, primary_checkpoint_root_before: before.checkpoint_root,
        primary_checkpoint_root_after: after.checkpoint_root };
    });

    await record("CHECKPOINT_AND_REPLAY", async () => {
      const full = await primary.call("verify");
      const incremental = await primary.call("verify", { checkpoint: trustedCheckpoint,
        checkpointRoot: trustedCheckpoint.checkpoint_root, expectedHead: full.journal_root });
      assert.deepEqual(incremental, full);
      const replicaPath = join(dir, "readback.sqlite");
      const source = new DatabaseSync(primaryPath, { readOnly: true });
      try { await backup(source, replicaPath); } finally { source.close(); }
      const verifier = await startPeer(replicaPath);
      const separateProcess = await verifier.call("verify", { expectedHead: full.journal_root });
      assert.deepEqual(separateProcess, full);
      return { trusted_checkpoint_root: trustedCheckpoint.checkpoint_root, trusted_sequence: trustedCheckpoint.sequence,
        final_sequence: full.sequence, journal_root: full.journal_root, full_checkpoint_root: full.checkpoint_root,
        incremental_checkpoint_root: incremental.checkpoint_root, copied_db_checkpoint_root: separateProcess.checkpoint_root,
        copied_db_verifier_scope: "SEPARATE_PROCESS_ONE_HOST" };
    });
    return results;
  } finally {
    await Promise.all([...children].map((stop) => stop()));
    await rm(dir, { recursive: true, force: true });
  }
}
