import { writeFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import { parseArgs } from 'node:util';
import { canonicalJson } from '../src/canonical.mjs';
import { acceptanceReport } from '../src/evidence/acceptance.mjs';
import { verifyBenchmark } from '../src/evidence/benchmark.mjs';
import { captureBuild } from '../src/evidence/build.mjs';
import { readBundle, readCanonical } from '../src/evidence/bundle.mjs';

const { values } = parseArgs({
  options: {
    bundle: { type: 'string' },
    run: { type: 'string', multiple: true, default: [] },
    faults: { type: 'string' },
    output: { type: 'string' },
  },
});
if (!values.bundle) {
  throw new Error('Usage: node scripts/verify-runtime-evidence.mjs --bundle DIRECTORY [--run FILE ...] [--faults FILE] [--output NEW_FILE]');
}

const current = captureBuild({ repoDir: fileURLToPath(new URL('..', import.meta.url)) });
const { index, build } = await readBundle(values.bundle, current);
const runs = [];
for (const path of values.run) runs.push(verifyBenchmark(await readCanonical(path), build));
let faults = null;
if (values.faults) {
  const { verifyFaults } = await import('../src/evidence/faults.mjs');
  faults = verifyFaults(await readCanonical(values.faults), build);
}
const report = acceptanceReport(index, runs, faults);
const serialized = canonicalJson(report);
if (values.output) await writeFile(values.output, serialized, { flag: 'wx' });
process.stdout.write(serialized);
