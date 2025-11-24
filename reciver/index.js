#!/usr/bin/env node
/**
 * Receiver service with manifest-delta logic and sqlite metadata.
 *
 * Endpoints:
 * - POST /manifest  => body { files: [{path, mtimeMs, size}, ...] }
 *      returns { filesNeeded: [relPath, ...] }
 * - POST /backup    => multipart (field 'archive') => extract into new commit and record metadata
 *
 * Usage:
 * node index.js --port 3000 --storage "D:\\Backups" --auth "s3cr3t-token"
 */
const express = require("express");
const multer = require("multer");
const fs = require("fs");
const path = require("path");
const mkdirp = require("mkdirp");
const unzipper = require("unzipper");
const yargs = require("yargs/yargs");
const { hideBin } = require("yargs/helpers");
const Database = require("better-sqlite3");
const { v4: uuidv4 } = require("uuid");

const argv = yargs(hideBin(process.argv))
  .option("port", { type: "number", default: 3000 })
  .option("storage", { type: "string", demandOption: true })
  .option("auth", { type: "string" }).argv;

const STORAGE = path.resolve(argv.storage);
mkdirp.sync(STORAGE);
const tmpUploads = path.join(STORAGE, "tmp_uploads");
mkdirp.sync(tmpUploads);

// init sqlite DB
const dbFile = path.join(STORAGE, "metadata.db");
const db = new Database(dbFile);
db.pragma("journal_mode = WAL");

// create tables
db.exec(`
CREATE TABLE IF NOT EXISTS partitions (
  id INTEGER PRIMARY KEY,
  name TEXT UNIQUE,
  path TEXT,
  date TEXT,
  dayIndex INTEGER,
  firstSeen TEXT,
  lastSeen TEXT
);
CREATE TABLE IF NOT EXISTS commits (
  id INTEGER PRIMARY KEY,
  commitId TEXT UNIQUE,
  partitionId INTEGER,
  timestamp TEXT,
  sourceHost TEXT,
  sourceRoot TEXT,
  fileCount INTEGER,
  FOREIGN KEY(partitionId) REFERENCES partitions(id)
);
CREATE TABLE IF NOT EXISTS files (
  id INTEGER PRIMARY KEY,
  commitId INTEGER,
  relPath TEXT,
  size INTEGER,
  mtimeMs REAL,
  FOREIGN KEY(commitId) REFERENCES commits(id)
);
CREATE INDEX IF NOT EXISTS idx_files_relpath ON files(relPath);
`);

// Helper to format date partition
function datePartitionName(d) {
  const yy = String(d.getFullYear()).slice(-2);
  const mm = String(d.getMonth() + 1).padStart(2, "0");
  const dd = String(d.getDate()).padStart(2, "0");
  return `date-[${yy}-${mm}-${dd}]`;
}

// Choose partition: same date -> day index increments if existing partitions for that date. We keep single partition for same date always? We'll use day N increment only when invoked by policy; here we create a new partition per day-run (day N increments)
function allocatePartitionName(storageRoot, dateObj) {
  const base = datePartitionName(dateObj);
  const entries = fs
    .readdirSync(storageRoot, { withFileTypes: true })
    .filter((d) => d.isDirectory())
    .map((d) => d.name);
  const candidates = entries.filter((n) => n.startsWith(base));
  if (candidates.length === 0) return `${base} (day 1)`;
  let max = 0;
  for (const n of candidates) {
    const m = n.match(/\(day\s*(\d+)\)/);
    if (m) {
      const v = parseInt(m[1], 10);
      if (v > max) max = v;
    }
  }
  return `${base} (day ${max + 1})`;
}

// Start express
const app = express({ limit: "200mb" }); // manifest JSON limit
app.use(express.json({ limit: "200mb" }));

// Endpoint: POST /manifest
app.post("/manifest", (req, res) => {
  try {
    if (argv.auth) {
      const auth = req.headers["authorization"] || "";
      if (auth !== `Bearer ${argv.auth}`)
        return res.status(401).json({ error: "unauthorized" });
    }
    const sourceHost = req.headers["x-source-host"] || "unknown";
    const files =
      req.body && Array.isArray(req.body.files) ? req.body.files : [];
    // For scalability we only compare path + mtimeMs + size against the most recent file index in DB
    // Build a map of latest file metadata known for this host (from latest commit)
    const latestCommitRow = db
      .prepare(
        `
      SELECT c.id FROM commits c
      JOIN partitions p ON c.partitionId = p.id
      WHERE c.sourceHost = ? ORDER BY c.timestamp DESC LIMIT 1
    `
      )
      .get(sourceHost);

    const knownFiles = new Map();
    if (latestCommitRow) {
      const rows = db
        .prepare("SELECT relPath, size, mtimeMs FROM files WHERE commitId = ?")
        .all(latestCommitRow.id);
      for (const r of rows)
        knownFiles.set(r.relPath, { size: r.size, mtimeMs: r.mtimeMs });
    }

    // Determine files needed: if not present in knownFiles or size/mtime mismatch, then needed
    const filesNeeded = [];
    for (const f of files) {
      const rel = f.path;
      const known = knownFiles.get(rel);
      if (
        !known ||
        known.size !== f.size ||
        Math.abs(known.mtimeMs - f.mtimeMs) > 1
      ) {
        filesNeeded.push(rel);
      }
    }
    return res.json({ filesNeeded });
  } catch (err) {
    console.error("manifest error", err);
    return res.status(500).json({ error: "internal_error" });
  }
});

// Setup multer to accept streaming field "archive"
const upload = multer({
  dest: tmpUploads,
  limits: { fieldSize: 200 * 1024 * 1024 },
});

// Endpoint: POST /backup
app.post("/backup", upload.single("archive"), async (req, res) => {
  try {
    if (argv.auth) {
      const auth = req.headers["authorization"] || "";
      if (auth !== `Bearer ${argv.auth}`) {
        if (req.file && req.file.path) fs.unlinkSync(req.file.path);
        return res.status(401).json({ error: "unauthorized" });
      }
    }
    const sourceHost = req.headers["x-source-host"] || "unknown";
    const sourceRoot = req.headers["x-source-root"] || "unknown";
    const timestamp = new Date();
    // allocate partition
    const partitionName = allocatePartitionName(STORAGE, timestamp);
    const partitionPath = path.join(STORAGE, partitionName);
    mkdirp.sync(partitionPath);
    const commitsDir = path.join(partitionPath, "commits");
    mkdirp.sync(commitsDir);

    // create commit dir
    const commitUuid = `commit-${Date.now()}-${uuidv4()}`;
    const commitPath = path.join(commitsDir, commitUuid);
    mkdirp.sync(commitPath);

    // If archive field present, extract; else create empty commit
    let fileCount = 0;
    if (req.file && req.file.path) {
      // Extract zip to commitPath
      await new Promise((resolve, reject) => {
        fs.createReadStream(req.file.path)
          .pipe(unzipper.Extract({ path: commitPath }))
          .on("close", resolve)
          .on("error", reject);
      });
      // count files
      const walk = (dir) => {
        let c = 0;
        for (const name of fs.readdirSync(dir)) {
          const full = path.join(dir, name);
          const st = fs.statSync(full);
          if (st.isDirectory()) c += walk(full);
          else c++;
        }
        return c;
      };
      fileCount = fs.existsSync(commitPath) ? walk(commitPath) : 0;
      // cleanup tmp upload
      try {
        fs.unlinkSync(req.file.path);
      } catch (e) {}
    }

    // Insert partition row or update
    const dateStr = datePartitionName(timestamp);
    // compute dayIndex from partitionName
    const dayMatch = partitionName.match(/\(day\s*(\d+)\)/);
    const dayIndex = dayMatch ? parseInt(dayMatch[1], 10) : 1;
    const insertPartStmt = db.prepare(`
      INSERT OR IGNORE INTO partitions (name, path, date, dayIndex, firstSeen, lastSeen)
      VALUES (?, ?, ?, ?, ?, ?)
    `);
    insertPartStmt.run(
      partitionName,
      partitionName,
      dateStr,
      dayIndex,
      timestamp.toISOString(),
      timestamp.toISOString()
    );
    // update lastSeen if exists
    db.prepare(`UPDATE partitions SET lastSeen = ? WHERE name = ?`).run(
      timestamp.toISOString(),
      partitionName
    );

    // get partition id
    const partRow = db
      .prepare("SELECT id FROM partitions WHERE name = ?")
      .get(partitionName);
    const partitionId = partRow.id;

    // insert commit
    const insertCommit = db.prepare(`
      INSERT INTO commits (commitId, partitionId, timestamp, sourceHost, sourceRoot, fileCount)
      VALUES (?, ?, ?, ?, ?, ?)
    `);
    insertCommit.run(
      commitUuid,
      partitionId,
      timestamp.toISOString(),
      sourceHost,
      sourceRoot,
      fileCount
    );

    const commitDbRow = db
      .prepare("SELECT id FROM commits WHERE commitId = ?")
      .get(commitUuid);
    const commitDbId = commitDbRow.id;

    // scan commitPath and insert file rows
    if (fileCount > 0) {
      const walkAndInsert = (dir, relBase = "") => {
        for (const name of fs.readdirSync(dir)) {
          const full = path.join(dir, name);
          const st = fs.statSync(full);
          if (st.isDirectory()) {
            walkAndInsert(full, path.posix.join(relBase, name));
          } else {
            const rel = path.posix.join(relBase, name);
            db.prepare(
              "INSERT INTO files (commitId, relPath, size, mtimeMs) VALUES (?, ?, ?, ?)"
            ).run(commitDbId, rel, st.size, st.mtimeMs);
          }
        }
      };
      walkAndInsert(commitPath, "");
    }

    return res.json({
      ok: true,
      commitId: commitUuid,
      partition: partitionName,
      fileCount,
    });
  } catch (err) {
    console.error("backup error", err);
    if (req.file && req.file.path && fs.existsSync(req.file.path)) {
      try {
        fs.unlinkSync(req.file.path);
      } catch (e) {}
    }
    return res
      .status(500)
      .json({ error: "internal_error", details: String(err) });
  }
});

app.get("/health", (req, res) =>
  res.json({ ok: true, now: new Date().toISOString() })
);

const port = argv.port || 3000;
app.listen(port, () => {
  console.log(`Receiver listening on port ${port}`);
  console.log("Storage root:", STORAGE);
  console.log("DB file:", dbFile);
});
