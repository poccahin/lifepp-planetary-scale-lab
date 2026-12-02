import { domainHash } from "../canonical.mjs";

const digest = /^sha256:[a-f0-9]{64}$/;
const identifier = /^[a-z0-9][a-z0-9._-]{0,95}$/;
const compare = (left, right) => left < right ? -1 : left > right ? 1 : 0;
export const VIRTUAL_SHARDS = 4096;

function assertId(value) {
  if (typeof value !== "string" || !identifier.test(value)) throw new Error("INVALID_ROUTING_ID");
  return value;
}

function hashIndex(domain, value) {
  return Number.parseInt(domainHash(domain, value).slice(7, 15), 16);
}

export function subjectShard(namespace, subject) {
  assertId(namespace);
  assertId(subject);
  return hashIndex("lifepp:lab:subject-shard:v1", [namespace, subject]) % VIRTUAL_SHARDS;
}

export function createRoutingTable({ planet, revision, cells }) {
  assertId(planet);
  if (!Number.isSafeInteger(revision) || revision < 1 || !Array.isArray(cells)
    || cells.length < 1 || cells.length > 512) throw new Error("INVALID_ROUTING_TABLE");
  const byCell = new Map();
  const byField = new Map();
  const rings = new Map();
  const manifest = cells.map(({ id, field, region, weight }) => {
    [id, field, region].forEach(assertId);
    if (byCell.has(id) || !Number.isInteger(weight) || weight < 1 || weight > 16
      || (byField.has(field) && byField.get(field) !== region)) throw new Error("INVALID_CELL_PLACEMENT");
    const cell = Object.freeze({ id, field, region, weight });
    byCell.set(id, cell);
    byField.set(field, region);
    if (!rings.has(region)) rings.set(region, []);
    const ring = rings.get(region);
    for (let index = 0; index < weight * 32; index++) {
      // Existing points remain in place when capacity is added.
      ring.push({ point: hashIndex("lifepp:lab:placement-point:v1", [planet, region, id, index]), cell });
    }
    return cell;
  }).sort((a, b) => compare(a.id, b.id));
  for (const ring of rings.values()) {
    ring.sort((a, b) => a.point - b.point || compare(a.cell.id, b.cell.id));
  }
  const regions = Object.freeze([...rings.keys()].sort(compare));
  const root = domainHash("lifepp:lab:routing-table:v1", { planet, revision, cells: manifest });

  function locate(namespace, subject, region) {
    const shard = subjectShard(namespace, subject);
    const ring = rings.get(region);
    if (!ring) throw new Error("REGION_NOT_IN_ROUTING_TABLE");
    const point = hashIndex("lifepp:lab:shard-point:v1", [planet, shard]);
    let left = 0;
    let right = ring.length;
    while (left < right) {
      const middle = Math.floor((left + right) / 2);
      if (ring[middle].point < point) left = middle + 1;
      else right = middle;
    }
    const cell = ring[left % ring.length].cell;
    return Object.freeze({
      claim_label: "[D]", planet, region, field: cell.field, cell: cell.id, shard, revision, routing_root: root
    });
  }
  return Object.freeze({
    planet, revision, root, regions, locate,
    cell: (id) => byCell.get(id)
  });
}

export class SparseSubjectIndex {
  #records = new Map();
  #table;
  #maxEntries;

  constructor(table, maxEntries) {
    if (!Number.isSafeInteger(maxEntries) || maxEntries < 1) throw new Error("INVALID_INDEX_BUDGET");
    this.#table = table;
    this.#maxEntries = maxEntries;
  }

  register({ namespace, subject, region, h3Resolution = null, caiTier = null }) {
    const route = this.#table.locate(namespace, subject, region);
    if (h3Resolution !== null && (!Number.isInteger(h3Resolution) || h3Resolution < 0 || h3Resolution > 15)
      || caiTier !== null && (!Number.isInteger(caiTier) || caiTier < 1 || caiTier > 10)) {
      throw new Error("INVALID_INDEPENDENT_DIMENSION");
    }
    const key = domainHash("lifepp:lab:subject-key:v1", [namespace, subject]);
    const previous = this.#records.get(key);
    const record = { namespace, subject, region, h3Resolution, caiTier };
    if (previous && (previous.region !== region || previous.h3Resolution !== h3Resolution
      || previous.caiTier !== caiTier)) throw new Error("SUBJECT_METADATA_CONFLICT");
    if (!previous && this.size >= this.#maxEntries) throw new Error("SUBJECT_INDEX_BUDGET_EXCEEDED");
    this.#records.set(key, record);
    return route;
  }

  adopt(table) {
    if (table.planet !== this.#table.planet || table.revision <= this.#table.revision
      || this.#table.regions.some((region) => !table.regions.includes(region))) {
      throw new Error("ROUTING_REVISION_REJECTED");
    }
    this.#table = table;
  }

  discover(namespace, subject) {
    assertId(namespace);
    assertId(subject);
    const key = domainHash("lifepp:lab:subject-key:v1", [namespace, subject]);
    const record = this.#records.get(key);
    if (!record) return null;
    return {
      ...this.#table.locate(namespace, subject, record.region),
      h3_resolution: record.h3Resolution,
      cai_tier: record.caiTier
    };
  }

  get size() {
    return this.#records.size;
  }
}

export function aggregateCommitments(table, epoch, commitments) {
  if (!Number.isSafeInteger(epoch) || epoch < 0 || !Array.isArray(commitments)
    || commitments.length > 512) throw new Error("INVALID_AGGREGATION");
  const seen = new Set();
  const fields = new Map();
  const regions = new Map();
  for (const item of commitments) {
    const cell = table.cell(item.cell);
    if (!cell || seen.has(cell.id) || item.routing_root !== table.root
      || item.epoch !== epoch || typeof item.root !== "string" || !digest.test(item.root)) {
      throw new Error("INVALID_CELL_COMMITMENT");
    }
    seen.add(cell.id);
    if (!fields.has(cell.field)) fields.set(cell.field, { region: cell.region, children: [] });
    fields.get(cell.field).children.push({ id: cell.id, root: item.root });
  }
  const scope = { epoch, routing_root: table.root };
  const childrenById = (items) => items.sort((a, b) => compare(a.id, b.id));
  for (const [id, { region, children }] of fields) {
    const root = domainHash("lifepp:lab:field-aggregate:v1", { ...scope, id, children: childrenById(children) });
    if (!regions.has(region)) regions.set(region, []);
    regions.get(region).push({ id, root });
  }
  const children = childrenById([...regions].map(([id, fields]) => ({
    id, root: domainHash("lifepp:lab:region-aggregate:v1", { ...scope, id, children: childrenById(fields) })
  })));
  const payload = {
    claim_label: "[D]", ...scope, planet: table.planet, cell_count: seen.size,
    field_count: fields.size, region_count: regions.size, children, protocol_finality_proved: false
  };
  return { ...payload, root: domainHash("lifepp:lab:planet-aggregate:v1", payload) };
}
