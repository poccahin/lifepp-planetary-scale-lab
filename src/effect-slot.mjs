// [EXP] Map a reviewed opaque decision to the existing single-host inbox.
// This adapter never selects a resource from delivery metadata.
import { domainHash } from "./canonical.mjs";

const DOMAIN = "lifepp:scale-lab:effect-slot:v1";
const DIGEST = /^sha256:(?!0{64}$)[0-9a-f]{64}$/;

function snapshot(value, fields) {
  if (!value || typeof value !== "object" || Object.getPrototypeOf(value) !== Object.prototype) {
    throw new Error("INVALID_SLOT");
  }
  const props = Object.getOwnPropertyDescriptors(value);
  if (Reflect.ownKeys(props).length !== fields.length) throw new Error("INVALID_SLOT");
  return fields.map(key => {
    const field = props[key];
    if (!Object.hasOwn(props, key) || !field.enumerable || !Object.hasOwn(field, "value") ||
        typeof field.value !== "string" || !DIGEST.test(field.value)) {
      throw new Error("INVALID_SLOT");
    }
    return field.value;
  });
}

// The host pins canonical resource and effect identities independently of
// all writers, rosters and routes. Keep the exact keys of existing rows.
// A replacement root cannot move a delivery to a different SQLite shard.
export function pinEffectSlot(pin) {
  const [resource, effect] = snapshot(pin, ["resource", "effect"]);
  function event(record) {
    const [root, input, decision] = snapshot(record, ["root", "input", "decision"]);
    const evidence = domainHash(DOMAIN, { resource, effect, root, input, decision });
    return Object.freeze({ resource, input, effect, evidence });
  }
  return Object.freeze({ claim_label: "[EXP]", resource, effect, event });
}
