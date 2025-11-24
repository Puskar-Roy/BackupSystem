#!/usr/bin/env node
/**
 * Sender CLI with manifest + delta upload
 *
 * Steps:
 * 1. Walk source directory -> manifest entries {pathRel, mtime, size}
 * 2. POST /manifest with manifest summary
 * 3. Server replies with list of files needed
 * 4. ZIP only needed files (stream) and POST /backup as multipart/form-data
 *
 * Usage:
 * node index.js --source "C:\\Users" --target "http://192.168.1.50:3000" --name "host1" --auth "token"
 */
const fs = require("fs");
const path = require("path");
const os = require("os");
const yargs = require("yargs/yargs");
const { hideBin } = require("yargs/helpers");
const fg = require("fast-glob");
const fetch = require("node-fetch");
const FormData = require("form-data");
const archiver = require("archiver");

const argv = yargs(hideBin(process.argv))
  .option("source", { type: "string", demandOption: true })
  .option("target", { type: "string", demandOption: true })
  .option("name", { type: "string", default: os.hostname() })
  .option("auth", { type: "string" })
  .option("include", {
    type: "string",
    default: "**/*",
    describe: "glob include",
  })
  .option("exclude", { type: "array", describe: "glob exclude patterns" }).argv;

const sourceRoot = path.resolve(argv.source);

if (!fs.existsSync(sourceRoot)) {
  console.error("Source path not found:", sourceRoot);
  process.exit(1);
}

// build manifest (paths relative to sourceRoot)
async function buildManifest() {
  const pattern = argv.include;
  const options = {
    cwd: sourceRoot,
    dot: true,
    onlyFiles: true,
    followSymbolicLinks: false,
  };
  if (argv.exclude) options.ignore = argv.exclude;
  const entries = await fg(pattern, options);
  const manifest = [];
  for (const rel of entries) {
    try {
      const abs = path.join(sourceRoot, rel);
      const st = fs.statSync(abs);
      manifest.push({
        path: rel.replace(/\\/g, "/"),
        mtimeMs: st.mtimeMs,
        size: st.size,
      });
    } catch (e) {
      // skip if cannot stat
    }
  }
  return manifest;
}

(async () => {
  console.log("Building manifest for", sourceRoot);
  const manifest = await buildManifest();
  console.log(`Files discovered: ${manifest.length}`);

  // POST manifest to server
  const manifestUrl = `${argv.target.replace(/\/$/, "")}/manifest`;
  console.log("Posting manifest to", manifestUrl);
  const resManifest = await fetch(manifestUrl, {
    method: "POST",
    headers: {
      "content-type": "application/json",
      "x-source-host": argv.name,
      authorization: argv.auth ? `Bearer ${argv.auth}` : undefined,
    },
    body: JSON.stringify({ files: manifest }),
  });
  if (!resManifest.ok) {
    const txt = await resManifest.text();
    console.error("Manifest request failed", resManifest.status, txt);
    process.exit(2);
  }
  const resp = await resManifest.json();
  const needed = resp.filesNeeded || [];
  console.log(`Files needed by server: ${needed.length}`);

  if (needed.length === 0) {
    console.log(
      "No files changed since last backup. Creating empty commit (no files)."
    );
    // still call /backup with empty archive (server will create commit with zero files)
  }

  // Prepare streaming ZIP (in-memory pipeline) containing only needed files
  // We'll create an archiver and pipe it into a form-data field
  const form = new FormData();
  const archive = archiver("zip", { zlib: { level: 6 } });

  // append archive stream as "archive" upload using a passthrough stream
  form.append("archive", archive, { filename: "delta.zip" });

  // add metadata headers via additional fields
  form.append("manifestSize", String(manifest.length));
  // Add list length etc. (server reads file with multer)

  // Append files to archive
  for (const rel of needed) {
    const abs = path.join(sourceRoot, rel);
    // If file missing on disk, skip (server will treat missing)
    if (fs.existsSync(abs)) {
      archive.file(abs, { name: rel });
    } else {
      console.warn("File listed as needed but not present locally:", rel);
    }
  }
  await archive.finalize();

  // send POST /backup
  const backupUrl = `${argv.target.replace(/\/$/, "")}/backup`;
  console.log("Streaming delta ZIP to", backupUrl);
  const headers = form.getHeaders();
  if (argv.auth) headers["authorization"] = `Bearer ${argv.auth}`;
  headers["x-source-host"] = argv.name;
  headers["x-source-root"] = sourceRoot;

  const res = await fetch(backupUrl, {
    method: "POST",
    headers,
    body: form,
    timeout: 0,
  });
  const j = await res.json();
  if (!res.ok) {
    console.error("Backup failed:", res.status, j);
    process.exit(3);
  }
  console.log("Backup succeeded:", JSON.stringify(j, null, 2));
})();
