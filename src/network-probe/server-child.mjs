import { startProbeServer } from './probe.mjs';

let server;
process.once('message', async (options) => {
  try {
    server = await startProbeServer(options);
    process.send({ address: server.address, port: server.port, instance: server.instance, pid: process.pid });
  } catch (error) {
    process.send({ error: error.message });
    process.exitCode = 1;
    process.disconnect();
  }
});
process.on('disconnect', async () => {
  await server?.close();
});
