// [EXP] Append observations to a host-owned fenced inbox. No actuator,
// entitlement issuance, signatures, time source or payment adapter.
import { types } from "node:util";
import { domainHash } from "./canonical.mjs";
import { pinEffectSlot } from "./effect-slot.mjs";

const digest = /^sha256:(?!0{64}$)[a-f0-9]{64}$/;
const hash = (tag, value) => domainHash("lifepp:scale-lab:here-order:v1:" + tag, value);

function need(ok, code) {
  if (!ok) throw new Error(code);
}

function fields(value, keys) {
  need(value && typeof value === "object" && !types.isProxy(value) &&
    Object.getPrototypeOf(value) === Object.prototype, "INVALID_REVIEW");
  const props = Object.getOwnPropertyDescriptors(value);
  need(Reflect.ownKeys(props).length === keys.length, "INVALID_REVIEW");
  return keys.map(key => {
    const item = props[key];
    need(Object.hasOwn(props, key) && item.enumerable && Object.hasOwn(item, "value") &&
      typeof item.value === "string" && digest.test(item.value), "INVALID_REVIEW");
    return item.value;
  });
}

// Pins come from the host's independently reviewed manifest. Receipt inputs
// cannot choose a new shard, rename a parcel, or change either endpoint.
export function pinHereOrder(manifest) {
  const [order, first, second, recipient, point, merchant, dock, route, lock] =
    fields(manifest, ["order", "first", "second", "recipient", "point", "merchant", "dock", "route", "lock"]);
  need(first !== second && recipient !== merchant && point !== dock, "AMBIGUOUS_MANIFEST");
  const resource = hash("resource", order);
  const plan = hash("manifest", { order, first, second, recipient, point, merchant, dock, route, lock });
  function row(stage, parcel, root, input, detail) {
    const effect = hash("slot", [order, stage, parcel]);
    return pinEffectSlot({ resource, effect }).event({
      root, input, decision: hash("decision", [plan, stage, parcel, detail])
    });
  }
  const survey = row("survey", null, plan, hash("survey", order), route);
  const load = row("load", null, plan, hash("load", order), lock);

  function outcome(channel, receipt) {
    need(["D01", "H01", "R01", "UNKNOWN"].includes(channel), "INVALID_CHANNEL");
    const [parcel, party, place, root, input, evidence] =
      fields(receipt, ["parcel", "party", "place", "root", "input", "evidence"]);
    need(parcel === first || parcel === second, "WRONG_PARCEL");
    need(party === recipient && place === point, "WRONG_ENDPOINT");
    // Refusal excludes delivery immediately. Merchant return is a subsequent
    // receipt, never a second chance to exercise the delivery slot.
    return row("disposition", parcel, root, input, [channel, party, place, evidence]);
  }

  function append(db, ticket, checkpoint, requires, event) {
    const wrap = event => ({ ticket, event });
    if (requires.length) {
      const seen = db.observeBatch(requires.map(wrap), checkpoint);
      need(seen.observations.every(x => x === "MATCH"), "MISSING_PREDECESSOR");
    }
    // Check the same checkpoint inside the write transaction. Any intervening
    // retirement, route update or other writer invalidates the observation.
    const result = db.deliverBatchAt([wrap(event)], checkpoint);
    return Object.freeze({ ...result, executionAuthorized: false,
      productionAuthorized: false, retryAuthorized: false });
  }
  return Object.freeze({
    claim_label: "[EXP]", resource,
    // Rebuild an expected prefix from host-retained inputs, never from the
    // recovering database. It names one disposition, not the whole shard.
    describeDisposition(channel, receipt) {
      return Object.freeze({
        claim_label: "[EXP]", resource,
        messages: Object.freeze([survey, load, outcome(channel, receipt)]),
        executionAuthorized: false, productionAuthorized: false, retryAuthorized: false
      });
    },
    survey: (db, ticket, checkpoint) => append(db, ticket, checkpoint, [], survey),
    load: (db, ticket, checkpoint) => append(db, ticket, checkpoint, [survey], load),
    record: (db, ticket, checkpoint, channel, receipt) =>
      append(db, ticket, checkpoint, [survey, load], outcome(channel, receipt)),
    returned(db, ticket, checkpoint, refused, receipt) {
      const refusal = outcome("R01", refused);
      const [parcel, party, place, root, input, evidence] =
        fields(receipt, ["parcel", "party", "place", "root", "input", "evidence"]);
      need(party === merchant && place === dock, "WRONG_ENDPOINT");
      need(parcel === refused.parcel, "WRONG_PARCEL");
      return append(db, ticket, checkpoint, [survey, load, refusal],
        row("return", parcel, root, input, [refusal.evidence, party, place, evidence]));
    }
  });
}
