// [EXP] One connection per local contender. No outbound requests.
import { parentPort, workerData } from "node:worker_threads";
import { pinHereOrder } from "../../src/here-order.mjs";
import { openInbox } from "../../src/resource-inbox.mjs";

const { path, manifest, channel, request, ticket, root, signal } = workerData;
const db = openInbox(path, root);
try {
  const order = pinHereOrder(manifest);
  parentPort.postMessage("ready");
  if (Atomics.wait(signal, 0, 0, 15000) === "timed-out") throw Error("BARRIER_TIMEOUT");
  try {
    parentPort.postMessage(order.record(db, ticket, root, channel, request));
  } catch (error) {
    if (error.message !== "CHECKPOINT_MISMATCH") throw error;
    parentPort.postMessage(error.message);
  }
} finally {
  db.close();
}
