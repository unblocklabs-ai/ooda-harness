import { execFileSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";

const REPO_URL = "git+https://github.com/unblocklabs-ai/ooda-harness.git";
const HOMEPAGE = "https://github.com/unblocklabs-ai/ooda-harness#readme";
const BUGS_URL = "https://github.com/unblocklabs-ai/ooda-harness/issues";

export const PACKAGES = [
  { dir: "packages/ooda-sdk", manifest: null },
  { dir: "packages/ooda-browser", manifest: "packages/ooda-browser/ooda.plugin.json" },
  { dir: "packages/ooda-decisions", manifest: "packages/ooda-decisions/ooda.plugin.json" },
  { dir: "packages/ooda-loggie", manifest: "packages/ooda-loggie/ooda.plugin.json" },
  { dir: "packages/ooda-macos", manifest: "packages/ooda-macos/ooda.plugin.json" },
  { dir: "packages/ooda-mcp", manifest: "packages/ooda-mcp/ooda.plugin.json" },
  { dir: "packages/ooda-otel", manifest: "packages/ooda-otel/ooda.plugin.json" },
  { dir: "packages/ooda-runner-claude", manifest: "packages/ooda-runner-claude/ooda.plugin.json" },
  { dir: "packages/ooda-runner-codex", manifest: "packages/ooda-runner-codex/ooda.plugin.json" },
  { dir: "packages/ooda-runner-agy", manifest: "packages/ooda-runner-agy/ooda.plugin.json" },
  { dir: ".", manifest: null },
];

const SEMVER_RE = /^\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?$/;

if (import.meta.url === `file://${process.argv[1]}`) {
  const nextVersion = process.argv[2]?.trim();
  if (!nextVersion || !SEMVER_RE.test(nextVersion)) {
    console.error("Usage: node scripts/version.mjs <semver> (e.g. 0.0.1)");
    process.exit(1);
  }

  for (const { dir, manifest } of PACKAGES) {
    const pkgPath = path.join(dir, "package.json");
    const pkg = JSON.parse(fs.readFileSync(pkgPath, "utf8"));
    pkg.version = nextVersion;
    pkg.license = "MIT";
    pkg.publishConfig = { access: "public" };
    pkg.repository = dir === "."
      ? { type: "git", url: REPO_URL }
      : { type: "git", url: REPO_URL, directory: dir };
    pkg.homepage = HOMEPAGE;
    pkg.bugs = { url: BUGS_URL };
    for (const section of ["dependencies", "optionalDependencies", "peerDependencies"]) {
      const deps = pkg[section];
      if (!deps || typeof deps !== "object") continue;
      for (const depName of Object.keys(deps)) {
        if (depName.startsWith("@unblocklabs/ooda-")) {
          deps[depName] = nextVersion;
        }
      }
    }
    fs.writeFileSync(pkgPath, `${JSON.stringify(pkg, null, 2)}\n`);

    if (manifest) {
      const m = JSON.parse(fs.readFileSync(manifest, "utf8"));
      m.version = nextVersion;
      fs.writeFileSync(manifest, `${JSON.stringify(m, null, 2)}\n`);
    }
  }

  execFileSync("npm", ["install", "--package-lock-only", "--ignore-scripts"], { stdio: "inherit" });
  console.log(`Synced all ${PACKAGES.length} packages and manifests to ${nextVersion}`);
}
