// [EXP] Contention and silent commits on a disposable local review index.
import assert from "node:assert/strict";
import { fork, spawnSync } from "node:child_process";
import { copyFileSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { domainHash } from "../src/canonical.mjs";
import { pinReviewCustody } from "../src/review-custody.mjs";

const digest = value => domainHash("lifepp:scale-lab:review-custody-race:v1", value);
const custody = pinReviewCustody({ resource: digest("resource"), effect: digest("effect"), attempt: digest("attempt") });
const rows = [0, 0, 1, 1, 2].map((position, i) => ({
  position: digest(["position", position]), conflict: digest(["conflict", position]),
  review: digest(["review", i]), binding: digest(["binding", i])
}));
const prior = [rows[0]], before = custody.root(prior), after = custody.root(rows);
const stale = { message: "CHECKPOINT_MISMATCH" };

function match(result, items) {
  assert.ok(Object.isFrozen(result));
  assert.deepEqual(result, {
    claim_label: "[EXP]", observation: "MATCH", root: custody.root(items),
    positions: new Set(items.map(r => r.position)).size, conflicts: new Set(items.map(r => r.conflict)).size,
    reviews: items.length, executionAuthorized: false, retryAuthorized: false, productionAuthorized: false
  });
}

function setup(t) {
  const dir = mkdtempSync(join(tmpdir(), "review-race-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const path = join(dir, "index.sqlite");
  assert.equal(custody.create(path), custody.root([]));
  match(custody.appendAt(path, [], prior, custody.root([]), before), prior);
  return path;
}

// Release both writers only after each has independently checked the same
// nonempty predecessor. The actual winner is intentionally unspecified.
async function compete(path, batches) {
  const peers = [], closed = [];
  let ready = 0;
  function launch(indices) {
    const peer = fork(new URL(import.meta.url), ["--race", path, ...indices.map(String)], {
      env: {}, execArgv: [], timeout: 20000, killSignal: "SIGKILL", stdio: ["ignore", "ignore", "inherit", "ipc"]
    });
    peers.push(peer);
    closed.push(new Promise(resolve => peer.once("close", resolve)));
    return new Promise((resolve, reject) => {
      peer.once("error", reject);
      peer.once("message", message => {
        if (message !== "ready") return reject(new Error("Unexpected worker signal"));
        if (++ready === batches.length) for (const child of peers) child.send("go");
      });
      peer.once("close", code => {
        if (code === 0 || code === 74) resolve(code);
        else reject(new Error("Review writer failed: " + code));
      });
    });
  }
  try {
    const codes = await Promise.all(batches.map(launch));
    assert.deepEqual(codes.toSorted(), [0, 74]);
    return codes.indexOf(0);
  } finally {
    for (const peer of peers) if (peer.exitCode === null && peer.signalCode === null) peer.kill("SIGKILL");
    await Promise.all(closed);
  }
}

function cold(mode, path, code) {
  const child = spawnSync(process.execPath, [fileURLToPath(import.meta.url), mode, path], {
    env: {}, encoding: "utf8", timeout: 20000, killSignal: "SIGKILL" });
  assert.ifError(child.error);
  assert.equal(child.status, code, child.stderr);
  assert.equal(child.stdout, "");
}

const [mode, path, ...indices] = process.argv.slice(2);
if (mode === "--race") {
  const added = indices.map(i => rows[Number(i)]);
  const target = [...prior, ...added], root = custody.root(target);
  match(custody.inspectAt(path, prior, before), prior);
  process.once("message", signal => {
    assert.equal(signal, "go");
    let result;
    try { result = custody.appendAt(path, prior, added, before, root); }
    catch (error) {
      assert.equal(error.message, stale.message);
      process.exitCode = 74;
      return;
    }
    match(result, target);
  });
  process.send("ready");
} else if (mode === "--silent") {
  match(custody.appendAt(path, prior, rows.slice(1), before, after), rows);
  process.exit(73); // The host receives no report after the local commit.
} else if (mode === "--recover") {
  match(custody.inspectAt(path, rows.toReversed(), after), rows);
  assert.throws(() => custody.inspectAt(path, prior, before), stale);
  assert.throws(() => custody.inspectAt(path + ".old", rows, after), stale);
} else {
  test("[EXP] only one disjoint extension can commit at the retained predecessor", async t => {
    const path = setup(t), batches = [[1, 2], [3, 4]];
    const winner = await compete(path, batches);
    const current = [...prior, ...batches[winner].map(i => rows[i])];
    const remaining = batches[1 - winner].map(i => rows[i]);
    const other = [...prior, ...remaining];
    match(custody.inspectAt(path, current, custody.root(current)), current);
    assert.throws(() => custody.inspectAt(path, other, custody.root(other)), stale);
    // The second set requires a newly reviewed extension from the winning cut.
    match(custody.appendAt(path, current, remaining, custody.root(current), after), rows);
    match(custody.inspectAt(path, rows, after), rows);
  });

  test("[EXP] opposite orders of the same batch converge without a second commit", async t => {
    const path = setup(t);
    await compete(path, [[1, 2, 3, 4], [4, 3, 2, 1]]);
    match(custody.inspectAt(path, rows, after), rows);
    match(custody.inspectAt(path, rows.toReversed(), after), rows);
  });

  test("[EXP] a fresh process checks the predicted silent commit and rejects an older file", t => {
    const path = setup(t), old = path + ".old";
    copyFileSync(path, old);
    cold("--silent", path, 73);
    const saved = [path, old].map(file => readFileSync(file));
    cold("--recover", path, 0);
    assert.deepEqual([path, old].map(file => readFileSync(file)), saved);
  });
}
