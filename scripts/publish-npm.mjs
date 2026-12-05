import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { PACKAGES } from "./version.mjs";

const npmTag = process.env.NPM_TAG?.trim() || "latest";
const useProvenance = process.env.NPM_PROVENANCE !== "false";
const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "ooda-pack-"));

try {
  // Publish in strict dependency order: @unblocklabs/ooda-sdk first, plugins next, @unblocklabs/ooda-core last.
  for (const { dir } of PACKAGES) {
    const pkgDir = path.resolve(dir);
    const out = execFileSync("npm", ["pack", "--json", "--ignore-scripts", "--pack-destination", tmpDir], {
      cwd: pkgDir,
      encoding: "utf8",
    });
    const [pack] = JSON.parse(out);
    assert.ok(pack?.name && pack?.version && pack?.filename, `Unexpected npm pack output for ${dir}`);
    const tarball = path.join(tmpDir, pack.filename);
    assert.ok(fs.existsSync(tarball), `Missing packed tarball ${tarball}`);

    const res = await fetch(`https://registry.npmjs.org/${encodeURIComponent(pack.name)}/${encodeURIComponent(pack.version)}`);
    if (res.ok) {
      const published = await res.json();
      assert.equal(published.dist?.integrity, pack.integrity, `Published artifact differs for ${pack.name}@${pack.version}`);
      console.log(`Verified identical already-published artifact: ${pack.name}@${pack.version}`);
      continue;
    }
    assert.equal(res.status, 404, `Registry lookup failed for ${pack.name}@${pack.version}: HTTP ${res.status}`);

    const args = ["publish", tarball, "--access", "public", "--tag", npmTag];
    if (useProvenance) args.push("--provenance");
    console.log(`Publishing ${pack.name}@${pack.version} (tag: ${npmTag})...`);
    execFileSync("npm", args, { stdio: "inherit" });
  }
} finally {
  fs.rmSync(tmpDir, { recursive: true, force: true });
}
