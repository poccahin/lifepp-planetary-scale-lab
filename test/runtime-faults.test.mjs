import assert from "node:assert/strict";
import test from "node:test";
import { runRuntimeFaults, workload } from "../src/runtime-faults/drills.mjs";
import { verifyFaultObservations } from "../src/runtime-faults/observations.mjs";

test("owned subprocess and loopback fault drills recover the durable queue", { timeout: 25_000 }, async () => {
  const results = await runRuntimeFaults();
  verifyFaultObservations(results, workload);
  const replay = results.find(({ scenario }) => scenario === "CHECKPOINT_AND_REPLAY");
  replay.observed.copied_db_checkpoint_root = `sha256:${"0".repeat(64)}`;
  assert.throws(() => verifyFaultObservations(results, workload));
});
