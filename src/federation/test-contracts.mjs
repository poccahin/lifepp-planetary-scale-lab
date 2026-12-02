import { canonicalize, domainHash, sha256 } from "../canonical.mjs";

export const UPSTREAM = Object.freeze({
  ahin: Object.freeze({
    repository: "poccahin/ahin-planetary-console",
    commit: "9be04ed53f401e6d96e0667c2e65a5e15382d0a0",
    path: "src/data/planetary-source.json",
    sha256: "sha256:6b63b0d4d233d82828a0d11209223bf87c75a977ca2231efc46a636b781bf520"
  }),
  kernel: Object.freeze({
    repository: "poccahin/lifepp-symbiosis-kernel",
    commit: "0a5284aab1293bbd44a9cab9f45ecab4bdb9c8d9",
    path: "schemas/data-projection.schema.json",
    sha256: "sha256:1e7171262766220f688e3f391b5f6f3209533663280b48eb79f03d7fe922c654"
  })
});

export const FROZEN_HEADS = Object.freeze({
  pocc: "8902b22c04511ac60d81f9f6e6d24d48350aa4d9",
  ahin: "1dc061616ab16c48cfef1b165f925a2fda99db1c",
  cai: "6048008a0e34897b172a9c3171d34ac12c692ada",
  chainrank: "c2cf581c786eb35fc2f9ec789838db9a98e1829b"
});

const digest = /^sha256:[a-f0-9]{64}$/;
const id = /^[A-Za-z0-9](?:[A-Za-z0-9._:/-]{0,254}[A-Za-z0-9])?$/;
const rootFields = [
  "sourceDataCommitment", "intentHash", "grantHash", "outputRoot", "privacyPolicyRoot", "provenanceRoot"
];
const modes = new Set([
  "BOOLEAN_ANSWER", "AGGREGATE", "DERIVED_FEATURE", "SEMANTIC_PROJECTION", "GEOMETRY_PROJECTION",
  "PROOF_ONLY", "ENCRYPTED_COMPUTATION"
]);

function rooted(payload) {
  return { ...payload, receipt_root: domainHash("lifepp:lab:contract-receipt:v1", payload) };
}

function parsePinned(bytes, pin) {
  if (!Buffer.isBuffer(bytes) || sha256(bytes) !== pin.sha256) throw new Error("UPSTREAM_CONTENT_PIN_MISMATCH");
  return JSON.parse(bytes.toString("utf8"));
}

export function readAhinPlanetarySnapshot(bytes) {
  const data = parsePinned(bytes, UPSTREAM.ahin);
  if (data.schemaVersion !== "1.0.0" || data.sourceClass !== "PUBLIC_COMMITMENT"
    || data.planet.planetaryScaleClaimed !== false || data.protocol.finality !== "NOT_ACTIVE"
    || data.treasury.transactionSubmission !== false || data.treasury.assetExecutionEnabled !== false
    || Object.entries(FROZEN_HEADS).some(([protocol, head]) => data.frozenHeads[protocol]?.head !== head)
    || !digest.test(data.roots.ahinEventRoot) || !digest.test(data.roots.policyRoot)) {
    throw new Error("AHIN_PLANETARY_BOUNDARY_MISMATCH");
  }
  return rooted({
    claim_label: "[EXP]", contract: "AHIN_PLANETARY_SOURCE_1.0.0", source: UPSTREAM.ahin,
    evidence_scope: "PINNED_PUBLIC_SNAPSHOT_READ",
    ahin_event_root: data.roots.ahinEventRoot, policy_root: data.roots.policyRoot,
    protocol_finality_proved: false, asset_execution_enabled: false
  });
}

export function readKernelTestProjection(bytes, schemaBytes) {
  const schema = parsePinned(schemaBytes, UPSTREAM.kernel);
  if (!Buffer.isBuffer(bytes) || bytes.length > 16_384) throw new Error("INVALID_PROJECTION_BYTES");
  const projection = JSON.parse(bytes.toString("utf8"));
  if (!projection || typeof projection !== "object" || Array.isArray(projection)
    || Object.keys(projection).length !== schema.required.length
    || !schema.required.every((key) => Object.hasOwn(projection, key))
    || projection.kind !== "DATA_PROJECTION" || projection.authorizationClass !== "STRUCTURAL_SIMULATION"
    || projection.localCompute !== true || projection.rawDataIncluded !== false
    || typeof projection.projectionId !== "string" || !id.test(projection.projectionId)
    || !modes.has(projection.projectionType)
    || !rootFields.every((key) => typeof projection[key] === "string" && digest.test(projection[key]))
    || typeof projection.projectionRoot !== "string" || !digest.test(projection.projectionRoot)) {
    throw new Error("PROJECTION_OUTSIDE_TEST_CONTRACT");
  }
  const { projectionRoot, ...payload } = projection;
  // Kernel v1 frames its hash differently from this laboratory's domainHash.
  const expected = sha256(canonicalize({
    domain: "lifepp.data-projection.v1", payload, scheme: "lifepp-domain-sha256-v1"
  }));
  if (expected !== projectionRoot) throw new Error("KERNEL_PROJECTION_ROOT_MISMATCH");
  return rooted({
    claim_label: "[SIM]", contract: "SYMBIOSIS_STRUCTURAL_DATA_PROJECTION_V1", source: UPSTREAM.kernel,
    evidence_scope: "STRUCTURAL_CONFORMANCE", projection_root: projectionRoot,
    raw_data_included: false, execution_authorized: false
  });
}
