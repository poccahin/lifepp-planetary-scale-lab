import { fork } from "node:child_process";
import { fileURLToPath } from "node:url";
import { offerOffsetUs, resourceSnapshot, subjectId, subjectNumber, validateWorkload } from "./workload.mjs";

const workerPath = fileURLToPath(new URL("worker.mjs", import.meta.url));
const messageBytes = (value) => Buffer.byteLength(JSON.stringify(value));

function startWorker(workerId, clock, events) {
  const child = fork(workerPath, [], { stdio: ["ignore", "ignore", "inherit", "ipc"], env: {}, execArgv: [] });
  let pending;
  let stopped = false;
  let plannedCrash = false;
  let readyResolve;
  let readyReject;
  const ready = new Promise((resolve, reject) => { readyResolve = resolve; readyReject = reject; });

  function fail(error) {
    readyReject(error);
    if (pending) {
      const current = pending;
      pending = undefined;
      current.reject(error);
    }
  }
  child.on("message", (message) => {
    if (message.type === "ready") {
      events.push({ type: "ready", worker: workerId, pid: child.pid, at_us: clock() });
      readyResolve();
      return;
    }
    if (message.type === "awaiting_crash" && pending?.message.await_crash
      && message.task === pending.message.task) {
      pending.received += messageBytes(message);
      plannedCrash = child.kill("SIGKILL");
      if (!plannedCrash) fail(new Error("Could not stop the local benchmark worker"));
      return;
    }
    if (!pending || pending.response !== message.type) {
      fail(new Error("Unexpected message from local benchmark worker"));
      return;
    }
    const current = pending;
    pending = undefined;
    current.resolve({ message, sent: current.sent, received: current.received + messageBytes(message) });
  });
  child.once("error", fail);
  const closed = new Promise((resolve) => {
    function recordExit(code, signal) {
      stopped = true;
      events.push({ type: "exit", worker: workerId, pid: child.pid ?? null, code, signal, planned_crash: plannedCrash, at_us: clock() });
      const error = new Error(`Benchmark worker ${workerId} exited (${signal ?? code})`);
      error.plannedCrash = plannedCrash && signal === "SIGKILL";
      error.sent = pending?.sent ?? 0;
      error.received = pending?.received ?? 0;
      fail(error);
      resolve();
    }
    child.once("exit", recordExit);
    child.once("error", () => {
      if (!child.pid) recordExit(null, null);
    });
  });

  function exchange(message, response) {
    if (pending || !child.connected) throw new Error("Benchmark worker is unavailable");
    return new Promise((resolve, reject) => {
      pending = { message, response, resolve, reject, sent: messageBytes(message), received: 0 };
      child.send(message, (error) => { if (error) fail(error); });
    });
  }

  return {
    id: workerId,
    ready,
    exchange,
    async finish() {
      const { message } = await exchange({ type: "shutdown" }, "stats");
      child.disconnect();
      await closed;
      return { worker: workerId, ...message.resources };
    },
    async stop() {
      if (!stopped) child.kill("SIGKILL");
      await closed;
    }
  };
}

export async function runLocalWorkload(workload) {
  validateWorkload(workload);
  const startedAt = new Date().toISOString();
  const start = process.hrtime.bigint();
  const clock = () => Number((process.hrtime.bigint() - start) / 1000n);
  const controllerBefore = resourceSnapshot();
  const indexStarted = clock();
  const indexHeapBefore = process.memoryUsage().heapUsed;
  const index = new Map();
  for (let i = 0; i < workload.logical_identities; i++) index.set(i, subjectId(i));
  const indexHeapAfter = process.memoryUsage().heapUsed;
  const indexFinished = clock();
  const events = [];
  const spawned = [];
  const workers = [];
  const queue = [];
  const activeSessions = new Set();
  const samples = [];
  const raw = {
    index: {
      entries: index.size,
      started_at_us: indexStarted,
      finished_at_us: indexFinished,
      heap_before_bytes: indexHeapBefore,
      heap_after_bytes: indexHeapAfter
    },
    tasks: samples,
    worker_events: events
  };
  let nextTask = 0;
  let wake = () => {};
  let stopped = false;
  let failure;
  let alarm;
  let workloadStarted;

  function addWorker() {
    const worker = startWorker(spawned.length, clock, events);
    spawned.push(worker);
    return worker;
  }

  function fillQueue() {
    while (nextTask < workload.tasks && queue.length < workload.queue_capacity) {
      const offered = workloadStarted + offerOffsetUs(nextTask, workload);
      const now = clock();
      if (now < offered) break;
      const subject = index.get(subjectNumber(nextTask, workload));
      if (subject === undefined) throw new Error("Synthetic subject lookup failed");
      queue.push({
        task: nextTask,
        subject,
        session: nextTask % workload.sessions,
        offered_at_us: offered,
        enqueued_at_us: now,
        queue_depth_at_enqueue: queue.length + 1
      });
      nextTask++;
    }
  }

  async function dispatch(slot, job) {
    const firstDispatch = clock();
    let dispatched = firstDispatch;
    let worker = workers[slot];
    let sent = 0;
    let received = 0;
    let failedWorker = null;
    let result;
    const message = { type: "task", task: job.task, subject: job.subject, iterations: workload.task_iterations, await_crash: false };
    try {
      result = await worker.exchange({ ...message, await_crash: workload.kill_worker && job.task === 0 }, "result");
    } catch (error) {
      if (!error.plannedCrash || stopped || job.task !== 0 || !workload.kill_worker) throw error;
      failedWorker = worker.id;
      sent += error.sent;
      received += error.received;
      worker = addWorker();
      workers[slot] = worker;
      await worker.ready;
      dispatched = clock();
      result = await worker.exchange(message, "result");
    }
    if (result.message.task !== job.task) throw new Error("Worker returned a different task");
    samples.push({
      ...job,
      worker: worker.id,
      crashed_worker: failedWorker,
      first_dispatched_at_us: firstDispatch,
      dispatched_at_us: dispatched,
      completed_at_us: clock(),
      worker_execution_us: result.message.duration_us,
      sent_payload_bytes: sent + result.sent,
      received_payload_bytes: received + result.received,
      result_digest: result.message.digest
    });
  }

  async function measure() {
    while (workers.length < workload.workers) workers.push(addWorker());
    await Promise.all(workers.map((worker) => worker.ready));
    workloadStarted = clock();
    const occupied = new Set();
    while (samples.length < workload.tasks) {
      if (failure) throw failure;
      if (stopped) throw new Error("Local benchmark stopped");
      fillQueue();
      for (let slot = 0; slot < workers.length; slot++) {
        if (occupied.has(slot)) continue;
        const index = queue.findIndex((entry) => !activeSessions.has(entry.session));
        if (index < 0) break;
        const [job] = queue.splice(index, 1);
        occupied.add(slot);
        activeSessions.add(job.session);
        dispatch(slot, job).catch((error) => { failure ??= error; }).finally(() => {
          occupied.delete(slot);
          activeSessions.delete(job.session);
          wake();
        });
      }
      const nextOffer = nextTask < workload.tasks && queue.length < workload.queue_capacity
        ? workloadStarted + offerOffsetUs(nextTask, workload) : null;
      await new Promise((resolve) => {
        let timer;
        wake = () => { clearTimeout(timer); resolve(); };
        if (nextOffer !== null) timer = setTimeout(wake, Math.max(0, (nextOffer - clock()) / 1000));
      });
    }
    const workloadFinished = clock();
    raw.worker_resources = await Promise.all(workers.map((worker) => worker.finish()));
    raw.controller_resources = { before: controllerBefore, after: resourceSnapshot() };
    return {
      raw,
      time: {
        claim_label: "[EXP]",
        started_at: startedAt,
        ended_at: new Date().toISOString(),
        workload_started_at_us: workloadStarted,
        workload_finished_at_us: workloadFinished,
        monotonic_clock: "process.hrtime.bigint"
      }
    };
  }

  try {
    const budget = new Promise((_, reject) => {
      alarm = setTimeout(() => reject(new Error("Local benchmark exceeded its wall time budget")), workload.timeout_seconds * 1000);
    });
    return await Promise.race([measure(), budget]);
  } finally {
    clearTimeout(alarm);
    stopped = true;
    wake();
    await Promise.all(spawned.map((worker) => worker.stop()));
  }
}
