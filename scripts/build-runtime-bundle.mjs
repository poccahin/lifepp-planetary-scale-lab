import { mkdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { canonicalJson } from '../src/canonical.mjs';
import { captureBuild, verifyBuild } from '../src/evidence/build.mjs';
import { createBundle } from '../src/evidence/bundle.mjs';

const [directory, ...extra] = process.argv.slice(2);
if (!directory || extra.length) throw new Error('Usage: node scripts/build-runtime-bundle.mjs NEW_OUTPUT_DIRECTORY');
const build = captureBuild({ repoDir: fileURLToPath(new URL('..', import.meta.url)) });
verifyBuild(build, build);
const { index, sbom } = createBundle(build);
await mkdir(directory);
await Promise.all([
  writeFile(join(directory, 'build.json'), canonicalJson(build), { flag: 'wx' }),
  writeFile(join(directory, 'sbom.cdx.json'), canonicalJson(sbom), { flag: 'wx' }),
  writeFile(join(directory, 'bundle.json'), canonicalJson(index), { flag: 'wx' }),
]);
console.log(canonicalJson(index).trimEnd());
