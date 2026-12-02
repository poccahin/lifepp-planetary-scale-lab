import { resourceSnapshot, taskDigest } from "./workload.mjs";

if (!process.send) throw new Error("The benchmark worker requires a private parent IPC channel");

function send(message) {
  process.send(message);
}

process.on("disconnect", () => process.exit(0));
process.on("message", (message) => {
  if (message.type === "shutdown") {
    send({ type: "stats", resources: resourceSnapshot() });
    return;
  }
  if (message.type !== "task") throw new Error("Unknown benchmark IPC message");
  if (message.await_crash) {
    send({ type: "awaiting_crash", task: message.task });
    return;
  }
  const start = process.hrtime.bigint();
  const digest = taskDigest(message.task, message.subject, message.iterations);
  send({
    type: "result",
    task: message.task,
    digest,
    duration_us: Number((process.hrtime.bigint() - start) / 1000n)
  });
});

send({ type: "ready" });
