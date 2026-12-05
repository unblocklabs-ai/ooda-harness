import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { PACKAGES } from "./version.mjs";

const rootPkg = JSON.parse(fs.readFileSync("package.json", "utf8"));
const expectedVersion = rootPkg.version;
assert.match(expectedVersion, /^\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?$/, `Invalid root version: ${expectedVersion}`);

const releaseTag = process.env.RELEASE_TAG?.trim();
if (releaseTag) {
  assert.equal(releaseTag, `v${expectedVersion}`, `Release tag ${releaseTag} does not match package version v${expectedVersion}`);
}

for (const { dir, manifest } of PACKAGES) {
  const pkgPath = path.join(dir, "package.json");
  const pkg = JSON.parse(fs.readFileSync(pkgPath, "utf8"));
  assert.equal(pkg.version, expectedVersion, `${pkgPath} version ${pkg.version} !== ${expectedVersion}`);
  assert.equal(pkg.publishConfig?.access, "public", `${pkgPath} missing publishConfig.access = "public"`);
  assert.ok(pkg.repository?.url, `${pkgPath} missing repository.url`);
  if (pkg.dependencies?.["@unblocklabs/ooda-sdk"]) {
    assert.equal(
      pkg.dependencies["@unblocklabs/ooda-sdk"],
      expectedVersion,
      `${pkgPath} @unblocklabs/ooda-sdk pin ${pkg.dependencies["@unblocklabs/ooda-sdk"]} !== ${expectedVersion}`,
    );
  }
  if (manifest) {
    const m = JSON.parse(fs.readFileSync(manifest, "utf8"));
    assert.equal(m.version, expectedVersion, `${manifest} version ${m.version} !== ${expectedVersion}`);
  }
}

console.log(`release:check OK — all ${PACKAGES.length} packages synced at v${expectedVersion}`);
