import assert from "node:assert/strict";
import { createPublicKey, verify } from "node:crypto";
import test from "node:test";
import { checkpointEnvelopeBytes, checkpointPublicKeyRoot, verifyCheckpointEnvelope } from "../src/experiment/checkpoint-signature.mjs";

// RFC 8032 §7.1 TEST 1 public verification material. Its signed message is empty
// and carries no lab authority. It is valid solely as a cryptographic test vector.
const publicSpki = Buffer.from(
  "302a300506032b6570032100d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a", "hex"
);
const signature = Buffer.from(
  "e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e06522490155" +
  "5fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b", "hex"
);
const spkiBase64 = publicSpki.toString("base64");
const pinnedKeyRoot = checkpointPublicKeyRoot(spkiBase64);
const payload = {
  claim_label: "[EXP]",
  artifact_type: "ExperimentSignedCheckpoint",
  artifact_version: "1.0.0",
  signature_algorithm: "Ed25519",
  audience: "local-lab/checkpoint",
  epoch: 2,
  checkpoint_root: `sha256:${"7".repeat(64)}`,
  key_root: pinnedKeyRoot
};
const envelope = { ...payload, signature_base64: signature.toString("base64") };
const trust = { spkiBase64, pinnedKeyRoot, expectedAudience: payload.audience, expectedEpoch: payload.epoch };

test("a valid Ed25519 signature for another message cannot authenticate a lab checkpoint", () => {
  const key = createPublicKey({ key: publicSpki, format: "der", type: "spki" });
  assert.equal(verify(null, Buffer.alloc(0), key, signature), true);
  assert.notDeepEqual(checkpointEnvelopeBytes(payload), Buffer.alloc(0));
  assert.throws(() => verifyCheckpointEnvelope(envelope, trust), /CHECKPOINT_SIGNATURE_INVALID/);
  const alteredSignature = Buffer.from(signature);
  alteredSignature[0] ^= 1;
  assert.throws(() => verifyCheckpointEnvelope({ ...envelope, signature_base64: alteredSignature.toString("base64") }, trust),
    /CHECKPOINT_SIGNATURE_INVALID/);
});

test("checkpoint verification enforces external audience, epoch, key pin and exact encoding", () => {
  assert.throws(() => verifyCheckpointEnvelope(envelope, { ...trust, expectedEpoch: 3 }), /CHECKPOINT_CONTEXT_MISMATCH/);
  assert.throws(() => verifyCheckpointEnvelope(envelope, { ...trust, expectedEpoch: undefined }), /CHECKPOINT_TRUST_CONTEXT_REQUIRED/);
  assert.throws(() => verifyCheckpointEnvelope(envelope, { ...trust, expectedAudience: "different-lab" }), /CHECKPOINT_CONTEXT_MISMATCH/);
  const differentRoot = `sha256:${"8".repeat(64)}`;
  assert.throws(() => verifyCheckpointEnvelope(envelope, { ...trust, pinnedKeyRoot: differentRoot }), /CHECKPOINT_KEY_PIN_MISMATCH/);
  assert.throws(() => verifyCheckpointEnvelope({ ...envelope, key_root: differentRoot }, trust), /CHECKPOINT_KEY_PIN_MISMATCH/);
  assert.throws(() => verifyCheckpointEnvelope({ ...envelope, signature_algorithm: "none" }, trust), /CHECKPOINT_ENVELOPE_INVALID/);
  assert.throws(() => verifyCheckpointEnvelope({ ...envelope, extra: true }, trust), /CHECKPOINT_ENVELOPE_INVALID/);
  assert.throws(() => verifyCheckpointEnvelope({ ...envelope, signature_base64: "bad" }, trust), /CHECKPOINT_SIGNATURE_MALFORMED/);
  assert.throws(() => verifyCheckpointEnvelope({ ...envelope, signature_base64: `${envelope.signature_base64}\n` }, trust),
    /CHECKPOINT_SIGNATURE_MALFORMED/);
  assert.throws(() => verifyCheckpointEnvelope(envelope, { ...trust, spkiBase64: "invalid" }), /CHECKPOINT_KEY_MALFORMED/);
});
