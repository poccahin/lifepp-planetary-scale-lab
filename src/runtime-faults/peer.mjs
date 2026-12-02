import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import { ExperimentJournal } from "../experiment/journal.mjs";

if (!process.send) throw new Error("FAULT_PEER_REQUIRES_PARENT_IPC");

const [dbPath, initialOffset, leaseMs, busyTimeoutMs] = process.argv.slice(2);
let clockOffset = Number(initialOffset);
let partitioned = false;
let dropNextEnqueueAck = false;
let droppedEnqueueAcks = 0;
let rejectedConnections = 0;
const nonce = randomUUID();
const journal = new ExperimentJournal(dbPath, {
  leaseMs: Number(leaseMs), busyTimeoutMs: Number(busyTimeoutMs), now: () => Date.now() + clockOffset
});
const handlers = new Map([
  ["/enqueue", (body) => journal.enqueue(body)],
  ["/claim", ({ worker }) => journal.claim(worker)],
  ["/complete", (body) => journal.complete(body)],
  ["/outbox", () => journal.pendingOutbox()],
  ["/checkpoint", () => journal.checkpoint()],
  ["/verify", (body) => journal.verify(body)],
  ["/counts", () => journal.counts()]
]);

async function readJson(request) {
  const chunks = [];
  let size = 0;
  for await (const chunk of request) {
    size += chunk.length;
    if (size > 64 * 1024) throw new Error("FAULT_REQUEST_TOO_LARGE");
    chunks.push(chunk);
  }
  return JSON.parse(Buffer.concat(chunks).toString("utf8"));
}

const server = createServer({ requestTimeout: 4000, headersTimeout: 4000 }, async (request, response) => {
  const handle = handlers.get(request.url);
  if (request.headers["x-local-peer"] !== nonce || request.method !== "POST" || !handle) {
    response.writeHead(404).end();
    return;
  }
  if (partitioned) {
    rejectedConnections++;
    request.socket.destroy();
    return;
  }

  response.setHeader("content-type", "application/json");
  try {
    const body = handle(await readJson(request));
    if (request.url === "/enqueue" && dropNextEnqueueAck) {
      dropNextEnqueueAck = false;
      droppedEnqueueAcks++;
      request.socket.destroy();
    } else {
      response.end(JSON.stringify(body));
    }
  } catch (error) {
    response.writeHead(503).end(JSON.stringify({
      code: error.code ?? error.message,
      sqlite_primary_code: Number.isInteger(error.errcode) ? error.errcode & 255 : null
    }));
  }
});

process.on("message", ({ id, mode, value }) => {
  switch (mode) {
    case "partition": partitioned = value; break;
    case "clock": clockOffset = value; break;
    case "drop-ack": dropNextEnqueueAck = true; break;
    case "stats": break;
    default: throw new Error("UNKNOWN_FAULT_CONTROL");
  }
  process.send({ id, droppedEnqueueAcks, rejectedConnections });
});
process.on("disconnect", () => {
  server.closeAllConnections();
  server.close(() => journal.close());
});
server.listen({ host: "127.0.0.1", port: 0, exclusive: true }, () => {
  process.send({ ready: true, port: server.address().port, nonce });
});
