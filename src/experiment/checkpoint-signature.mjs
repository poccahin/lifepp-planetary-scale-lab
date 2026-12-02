import { createPublicKey, verify } from "node:crypto";
import { canonicalize, domainHash } from "../canonical.mjs";

const DOMAIN = "lifepp:lab:experiment-checkpoint-signature:v1";
const ROOT = /^sha256:[a-f0-9]{64}$/;
const AUDIENCE = /^[A-Za-z0-9._:/-]{1,128}$/;
const PAYLOAD_KEYS = ["claim_label", "artifact_type", "artifact_version", "signature_algorithm", "audience", "epoch",
  "checkpoint_root", "key_root"];
const ED25519_SPKI_BYTES = 44;
const ED25519_SIGNATURE_BYTES = 64;

function decodeBase64(value, byteLength, error) {
  if (typeof value !== "string" || value.length !== 4 * Math.ceil(byteLength / 3)) throw new Error(error);
  const bytes = Buffer.from(value, "base64");
  if (bytes.length !== byteLength || bytes.toString("base64") !== value) throw new Error(error);
  return bytes;
}

function readPublicKey(spkiBase64) {
  const der = decodeBase64(spkiBase64, ED25519_SPKI_BYTES, "CHECKPOINT_KEY_MALFORMED");
  const publicKey = createPublicKey({ type: "spki", format: "der", key: der });
  if (publicKey.asymmetricKeyType !== "ed25519" || !publicKey.export({ type: "spki", format: "der" }).equals(der)) {
    throw new Error("CHECKPOINT_KEY_NOT_ED25519_SPKI");
  }
  return publicKey;
}

function rootFormat(value) {
  return typeof value === "string" && ROOT.test(value);
}

function validContext(audience, epoch) {
  return typeof audience === "string" && AUDIENCE.test(audience) && Number.isSafeInteger(epoch) && epoch > 0;
}

function keyRoot(spkiBase64) {
  return domainHash(`${DOMAIN}:public-key`, { algorithm: "Ed25519", spki_der_base64: spkiBase64 });
}

export function checkpointPublicKeyRoot(spkiBase64) {
  readPublicKey(spkiBase64);
  return keyRoot(spkiBase64);
}

// Exact bytes for an externally created signature; this module has no signing path.
export function checkpointEnvelopeBytes(payload) {
  if (payload === null || typeof payload !== "object" || Array.isArray(payload)
    || Object.keys(payload).length !== PAYLOAD_KEYS.length || PAYLOAD_KEYS.some((key) => !Object.hasOwn(payload, key))
    || payload.claim_label !== "[EXP]" || payload.artifact_type !== "ExperimentSignedCheckpoint"
    || payload.artifact_version !== "1.0.0" || payload.signature_algorithm !== "Ed25519"
    || !validContext(payload.audience, payload.epoch) || !rootFormat(payload.checkpoint_root) || !rootFormat(payload.key_root)) {
    throw new Error("CHECKPOINT_ENVELOPE_INVALID");
  }
  return Buffer.from(`${DOMAIN}\0${canonicalize(payload)}`, "utf8");
}

// Trust settings come from a separate operator-controlled source. Keep the expected
// epoch outside reversible application state and scope the audience to this lab.
export function verifyCheckpointEnvelope(envelope, { spkiBase64, pinnedKeyRoot, expectedAudience, expectedEpoch }) {
  if (!validContext(expectedAudience, expectedEpoch) || !rootFormat(pinnedKeyRoot)) {
    throw new Error("CHECKPOINT_TRUST_CONTEXT_REQUIRED");
  }
  if (envelope === null || typeof envelope !== "object" || !Object.hasOwn(envelope, "signature_base64")) {
    throw new Error("CHECKPOINT_ENVELOPE_INVALID");
  }
  const { signature_base64: signatureBase64, ...payload } = envelope;
  const bytes = checkpointEnvelopeBytes(payload);
  if (payload.audience !== expectedAudience || payload.epoch !== expectedEpoch) throw new Error("CHECKPOINT_CONTEXT_MISMATCH");
  const publicKey = readPublicKey(spkiBase64);
  if (keyRoot(spkiBase64) !== pinnedKeyRoot || payload.key_root !== pinnedKeyRoot) throw new Error("CHECKPOINT_KEY_PIN_MISMATCH");
  const signature = decodeBase64(signatureBase64, ED25519_SIGNATURE_BYTES, "CHECKPOINT_SIGNATURE_MALFORMED");
  if (!verify(null, bytes, publicKey, signature)) throw new Error("CHECKPOINT_SIGNATURE_INVALID");
  return { claim_label: "[EXP]", checkpoint_root: payload.checkpoint_root, epoch: payload.epoch, audience: payload.audience,
    key_root: pinnedKeyRoot, signature_verified: true };
}
