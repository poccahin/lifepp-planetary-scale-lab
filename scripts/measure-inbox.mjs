// [M] Bounded local contention only. Timing observations stay outside the
// deterministic S0-S5 reports. No remote worker, signing key or network.
import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { mkdtempSync, readdirSync, readFileSync, rmSync, statSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { canonicalJson, domainHash, sha256 } from "../src/canonical.mjs";
import { createInbox, openInbox } from "../src/resource-inbox.mjs";

const domain = "lifepp:scale-lab:inbox-contention:v1";
const profiles = ["agent", "robot", "digital-twin", "spatial-intelligence"];
const resource = domainHash(domain + ":resource", 1);
const entry = fileURLToPath(import.meta.url);

function sourceRoot() {
  const files = ["../src/canonical.mjs", "../src/resource-inbox.mjs", "./measure-inbox.mjs"];
  return domainHash(domain + ":source", files.map(file => [file, sha256(readFileSync(new URL(file, import.meta.url)))]));
}

function message(index, profile) {
  // Even slots carry byte-identical evidence, odd slots carry competing
  // evidence from each profile. Neither profile nor route names a new slot.
  return {
    resource, input: domainHash(domain + ":input", index),
    effect: domainHash(domain + ":effect", index),
    evidence: domainHash(domain + ":payload", [index, index % 2 ? profile : "copy"])
  };
}

function worker(path, profile, slots) {
  const inbox = openInbox(path);
  const ticket = inbox.route(resource);
  if (profile === "drop-ack") {
    assert.equal(inbox.deliver(ticket, message(slots, profile)), "RECORDED");
    process.exit(77); // No graceful close, result IPC or acknowledgment.
  }
  process.once("message", () => {
    const cpu = process.cpuUsage();
    const results = [];
    for (let index = 0; index < slots; index++) {
      const event = message(index, profile);
      const before = process.hrtime.bigint();
      const outcome = inbox.deliver(ticket, event);
      const micros = Number((process.hrtime.bigint() - before) / 1000n);
      results.push([outcome, micros]);
    }
    const { user, system } = process.cpuUsage(cpu);
    inbox.close();
    process.send({ claim_label: "[M]", profile, results, cpu_us: user + system,
      process_max_rss_kib: process.resourceUsage().maxRSS });
  });
  process.send("ready");
}

function launch(path, profile, slots) {
  const child = fork(entry, ["--worker", path, profile, String(slots)], {
    env: {}, execArgv: [], timeout: 20_000, killSignal: "SIGKILL",
    stdio: ["ignore", "ignore", "inherit", "ipc"]
  });
  const ready = Promise.withResolvers();
  let report;
  const done = new Promise((resolve, reject) => {
    child.once("error", reject);
    child.on("message", data => {
      if (data === "ready") ready.resolve();
      else report = data;
    });
    child.once("close", code => {
      if (profile === "drop-ack" && code === 77 && !report) resolve();
      else if (code === 0 && report?.profile === profile && report.results?.length === slots) resolve(report);
      else reject(new Error("INBOX_WORKER_FAILED:" + profile + ":" + code));
    });
  });
  return { child, ready: ready.promise, done };
}

function checkSlots(slots) {
  if (!Number.isInteger(slots) || slots < 2 || slots > 1024 || slots % 2) throw new Error("INVALID_SLOT_COUNT");
}

function metrics(runs, elapsed) {
  const timings = runs.flatMap(r => r.results.map(row => row[1])).sort((a, b) => a - b);
  const percentile = p => timings[Math.ceil(timings.length * p / 100) - 1];
  const outcomes = runs.flatMap(r => r.results.map(row => row[0]));
  const count = outcome => outcomes.filter(o => o === outcome).length;
  return {
    attempts: timings.length, recorded: count("RECORDED"), replayed: count("REPLAY"), conflicts: count("CONFLICT"),
    elapsed_us: elapsed, attempts_per_second: Math.floor(timings.length * 1_000_000 / elapsed),
    delivery_us: { p50: percentile(50), p95: percentile(95), p99: percentile(99), max: timings.at(-1) }
  };
}

// Independent array replay of the measured winners. No SQLite access and no
// inferred timing: reported latencies remain unauthenticated observations.
export function verifyMeasurement({ measurement_root, ...sample }) {
  const { runs, workload, elapsed_us } = sample;
  checkSlots(workload.slots);
  assert.equal(sample.claim_label, "[M]");
  assert.equal(sample.scope, "SINGLE_HOST_SQLITE_WAL");
  assert.equal(sample.source_root, sourceRoot());
  assert.deepEqual(workload, { claim_label: "[SIM]", profiles, slots: workload.slots, logical_regions: 2, hot_shards: 1 });
  for (const flag of ["protocol_finality_proved", "transaction_submission", "asset_execution_enabled",
    "planetary_live_scale_proved"]) assert.equal(sample[flag], false);
  assert.equal(sample.asset_recovery_executor, "DISARMED");
  assert.equal(sample.lost_ack_recovered, true);
  assert.ok(Number.isSafeInteger(elapsed_us) && elapsed_us > 0);
  assert.deepEqual(runs.map(r => r.profile), profiles);
  for (const run of runs) {
    assert.equal(run.claim_label, "[M]");
    assert.equal(run.results.length, workload.slots);
    for (const [, us] of run.results) assert.ok(Number.isSafeInteger(us) && us >= 0 && us <= elapsed_us);
  }
  const messages = [message(workload.slots, "drop-ack")];
  for (let i = 0; i < workload.slots; i++) {
    const winners = runs.filter(r => r.results[i][0] === "RECORDED");
    assert.equal(winners.length, 1);
    messages.push(message(i, winners[0].profile));
    for (const run of runs) {
      if (run !== winners[0]) assert.equal(run.results[i][0], i % 2 ? "CONFLICT" : "REPLAY");
    }
  }
  messages.sort((a, b) => Buffer.from(a.input).compare(Buffer.from(b.input)));
  const schema = "lifepp:scale-lab:resource-inbox:v1";
  const moved = Number.parseInt(domainHash(schema + ":shard", resource).slice(7, 15), 16) % 64;
  const routes = Array.from({ length: 64 }, (_, shard) => ({
    shard, owner: shard === moved ? "region-1" : "region-0", generation: shard === moved ? 2 : 1
  }));
  const root = domainHash(schema + ":checkpoint", { limit: workload.slots + 1, routes, messages });
  assert.deepEqual(sample.checkpoint, { claim_label: "[EXP]", root, count: messages.length });
  for (const [key, value] of Object.entries(metrics(runs, elapsed_us))) assert.deepEqual(sample[key], value);
  assert.equal(measurement_root, domainHash(domain + ":measurement", sample));
}

export async function measureInbox(slots = 128) {
  checkSlots(slots);
  const directory = mkdtempSync(join(tmpdir(), "resource-inbox-"));
  const path = join(directory, "inbox.sqlite");
  const workers = [];
  let db;
  try {
    db = createInbox(path, slots + 1);
    const initial = db.route(resource);
    db.close();
    db = null;
    for (const profile of profiles) workers.push(launch(path, profile, slots));
    let start;
    const barrier = Promise.all(workers.map(w => w.ready)).then(() => {
      start = process.hrtime.bigint();
      workers.forEach(w => w.child.send("go"));
    });
    const [, runs] = await Promise.all([barrier, Promise.all(workers.map(w => w.done))]);
    const elapsed = Number((process.hrtime.bigint() - start) / 1000n);

    // All writers have exited. Crash a fifth process after a committed write,
    // then reconcile against the reopened database without another insert.
    const lost = launch(path, "drop-ack", slots);
    workers.push(lost);
    await lost.done;
    const sqliteBytes = readdirSync(directory).reduce((n, file) => n + statSync(join(directory, file)).size, 0);
    db = openInbox(path);
    assert.equal(db.checkpoint().count, slots + 1);
    const moved = db.move(resource, initial, "region-1");
    const unknown = message(slots, "drop-ack");
    assert.throws(() => db.deliver(initial, unknown), /STALE_WRITER/);
    assert.equal(db.deliver(moved, unknown), "REPLAY");

    // Check each slot independently, including which bytes survived the race.
    for (let i = 0; i < slots; i++) {
      const winners = runs.filter(r => r.results[i][0] === "RECORDED");
      assert.equal(winners.length, 1);
      for (const run of runs) {
        const replay = !(i % 2) || run === winners[0] ? "REPLAY" : "CONFLICT";
        assert.equal(run.results[i][0], run === winners[0] ? "RECORDED" : replay);
        assert.equal(db.deliver(moved, message(i, run.profile)), replay);
      }
    }
    assert.throws(() => db.deliver(moved, message(slots + 1, "extra")), /INBOX_FULL/);
    const checkpoint = db.checkpoint();
    const payload = {
      claim_label: "[M]", scope: "SINGLE_HOST_SQLITE_WAL", node: process.version,
      sqlite: process.versions.sqlite, platform: process.platform, arch: process.arch,
      source_root: sourceRoot(),
      workload: { claim_label: "[SIM]", profiles, slots, logical_regions: 2, hot_shards: 1 },
      ...metrics(runs, elapsed),
      sqlite_file_bytes_after_crash: sqliteBytes, lost_ack_recovered: true, checkpoint, runs,
      protocol_finality_proved: false, transaction_submission: false, asset_execution_enabled: false,
      planetary_live_scale_proved: false, asset_recovery_executor: "DISARMED"
    };
    const sample = { ...payload, measurement_root: domainHash(domain + ":measurement", payload) };
    verifyMeasurement(sample);
    return sample;
  } finally {
    for (const { child } of workers) if (child.exitCode === null && !child.signalCode) child.kill("SIGKILL");
    await Promise.allSettled(workers.map(w => w.done));
    db?.close();
    rmSync(directory, { recursive: true, force: true });
  }
}

if (process.argv[1] === entry) {
  if (process.send && process.argv[2] === "--worker") {
    worker(process.argv[3], process.argv[4], Number(process.argv[5]));
  } else if (process.argv[2] === "--verify") {
    const file = process.argv[3];
    const stat = statSync(file);
    assert.ok(stat.isFile() && stat.size <= 1024 * 1024);
    const bytes = readFileSync(file);
    const sample = JSON.parse(bytes);
    assert.ok(bytes.equals(Buffer.from(canonicalJson(sample))));
    verifyMeasurement(sample);
    process.stdout.write(canonicalJson({ claim_label: "[D]", local_replay_equal: true,
      measurement_root: sample.measurement_root }));
  } else {
    const slots = process.argv[2] === undefined ? 128 : Number(process.argv[2]);
    process.stdout.write(canonicalJson(await measureInbox(slots)));
  }
}
