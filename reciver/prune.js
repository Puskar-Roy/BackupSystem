#!/usr/bin/env node
/**
 * Prune utility to remove old partitions / commits per policy.
 *
 * Policies supported (combine):
 *  --keep-count <N>  : keep last N partitions (newest)
 *  --keep-days <D>   : keep partitions newer than D days
 *
 * Usage:
 * node prune.js --storage "D:\\Backups" --keep-count 7 --keep-days 30 --dry-run
 */
const fs = require("fs");
const path = require("path");
const yargs = require("yargs/yargs");
const { hideBin } = require("yargs/helpers");
const Database = require("better-sqlite3");
const rimraf = require("rimraf");

const argv = yargs(hideBin(process.argv))
  .option("storage", { type: "string", demandOption: true })
  .option("keep-count", { type: "number", default: 0 })
  .option("keep-days", { type: "number", default: 0 })
  .option("dry-run", { type: "boolean", default: false }).argv;

const STORAGE = path.resolve(argv.storage);
const dbFile = path.join(STORAGE, "metadata.db");
if (!fs.existsSync(dbFile)) {
  console.error("DB file not found at", dbFile);
  process.exit(1);
}
const db = new Database(dbFile);

// load partitions sorted by lastSeen desc
const parts = db
  .prepare(
    "SELECT id, name, path, lastSeen FROM partitions ORDER BY lastSeen DESC"
  )
  .all();

const now = Date.now();
const toDelete = new Set();

if (argv["keep-count"] > 0) {
  const keep = argv["keep-count"];
  for (let i = keep; i < parts.length; i++) {
    toDelete.add(parts[i].id);
  }
}
if (argv["keep-days"] > 0) {
  const cutoff = now - argv["keep-days"] * 24 * 3600 * 1000;
  for (const p of parts) {
    const lastSeen = p.lastSeen ? new Date(p.lastSeen).getTime() : 0;
    if (lastSeen < cutoff) toDelete.add(p.id);
  }
}

if (toDelete.size === 0) {
  console.log("Nothing to prune by the given policy.");
  process.exit(0);
}

console.log("Partitions marked for deletion (IDs):", Array.from(toDelete));

for (const pid of Array.from(toDelete)) {
  const row = db.prepare("SELECT * FROM partitions WHERE id = ?").get(pid);
  if (!row) continue;
  const partitionPath = path.join(STORAGE, row.path);
  console.log("Deleting partition:", row.path, partitionPath);
  if (!argv["dry-run"]) {
    // delete files on disk
    rimraf.sync(partitionPath);
    // remove records: files->commits->partitions
    const commitRows = db
      .prepare("SELECT id FROM commits WHERE partitionId = ?")
      .all(pid);
    const commitIds = commitRows.map((r) => r.id);
    if (commitIds.length) {
      const placeholders = commitIds.map(() => "?").join(",");
      db.prepare(`DELETE FROM files WHERE commitId IN (${placeholders})`).run(
        ...commitIds
      );
      db.prepare(`DELETE FROM commits WHERE id IN (${placeholders})`).run(
        ...commitIds
      );
    }
    db.prepare("DELETE FROM partitions WHERE id = ?").run(pid);
    console.log("Deleted partition", row.path);
  } else {
    console.log("[dry-run] would delete", partitionPath);
  }
}

console.log("Prune finished.");
