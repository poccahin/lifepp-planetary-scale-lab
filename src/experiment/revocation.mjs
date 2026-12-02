import { DatabaseSync } from "node:sqlite";

const SUBJECT_PATTERN = /^[A-Za-z0-9._:-]{1,128}$/;

function validSubject(subject) {
  return typeof subject === "string" && SUBJECT_PATTERN.test(subject);
}

function validGeneration(generation) {
  return Number.isSafeInteger(generation) && generation > 0;
}

// Keep this database outside application release snapshots. Its floor is a lab input,
// independent of the application's version and event journal. No authority is enrolled.
export class ExperimentRevocationRegistry {
  #db;
  #readOnly;

  constructor(path, { readOnly = false } = {}) {
    this.#readOnly = readOnly;
    this.#db = new DatabaseSync(path, { readOnly });
    try {
      this.#db.exec("PRAGMA busy_timeout = 1000");
      if (!readOnly) {
        this.#db.exec(`
          PRAGMA journal_mode = WAL;
          PRAGMA synchronous = FULL;
          CREATE TABLE IF NOT EXISTS experiment_revocation_floors (
            subject TEXT PRIMARY KEY,
            floor INTEGER NOT NULL CHECK (floor > 0)
          ) STRICT;
        `);
      }
    } catch (error) {
      this.#db.close();
      throw error;
    }
  }

  close() { this.#db.close(); }

  advanceFloor(subject, floor) {
    if (this.#readOnly) throw new Error("REVOCATION_READ_ONLY");
    if (!validSubject(subject) || !validGeneration(floor)) throw new TypeError("INVALID_REVOCATION_FLOOR");
    return this.#db.prepare(`INSERT INTO experiment_revocation_floors VALUES (?, ?)
      ON CONFLICT(subject) DO UPDATE SET floor = max(excluded.floor, experiment_revocation_floors.floor)
      RETURNING floor`).get(subject, floor).floor;
  }

  readFloor(subject) {
    if (!validSubject(subject)) throw new TypeError("INVALID_SUBJECT");
    return this.#db.prepare("SELECT floor FROM experiment_revocation_floors WHERE subject = ?").get(subject)?.floor;
  }
}

// Only the revocation precondition is evaluated. This function performs no operation and grants no rights.
export function screenRevocation({ subject, generation, minimumObservedFloor = 1 }, registry) {
  const response = { claim_label: "[EXP]", revocation_check_passed: false, execution_allowed: false };
  if (!validSubject(subject) || !validGeneration(generation) || !validGeneration(minimumObservedFloor)) {
    return { ...response, status: "INVALID_REQUEST" };
  }
  let floor;
  try {
    floor = registry.readFloor(subject);
  } catch {
    return { ...response, status: "REVOCATION_UNAVAILABLE" };
  }
  if (!validGeneration(floor)) return { ...response, status: "REVOCATION_UNKNOWN" };
  if (floor < minimumObservedFloor) return { ...response, status: "REVOCATION_ROLLBACK" };
  if (generation < floor) return { ...response, status: "REVOKED", floor };
  return { ...response, revocation_check_passed: true, status: "REVOCATION_CURRENT", floor };
}
