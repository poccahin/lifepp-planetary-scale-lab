import { readFile } from "node:fs/promises";
import { canonicalJson } from "../src/canonical.mjs";
import { readAhinPlanetarySnapshot, readKernelTestProjection } from "../src/federation/test-contracts.mjs";

const [ahinPath, projectionPath, schemaPath] = process.argv.slice(2);
if (process.argv.length !== 5) {
  throw new Error("Usage: node scripts/verify-test-contracts.mjs AHIN_SOURCE TEST_PROJECTION KERNEL_SCHEMA");
}
const [ahin, projection, schema] = await Promise.all([ahinPath, projectionPath, schemaPath].map((path) => readFile(path)));
process.stdout.write(canonicalJson({
  claim_label: "[EXP]",
  ahin: readAhinPlanetarySnapshot(ahin),
  kernel: readKernelTestProjection(projection, schema)
}));
