// Packs the package as npm would publish it, installs the tarball with its peers into an empty
// project, and checks that a consumer can import every export and type-check against it.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";

const repository = path.dirname(import.meta.dirname);

const manifest = JSON.parse(
  await readFile(path.join(repository, "package.json"), "utf-8")
);

const temporary = await mkdtemp(path.join(tmpdir(), "evlog-iii-package-"));

const run = (command, args, cwd) =>
  execFileSync(command, args, { cwd, stdio: "inherit" });

try {
  run("pnpm", ["pack", "--pack-destination", temporary], repository);

  const archive = path.join(
    temporary,
    `justyannicc-evlog-iii-${manifest.version}.tgz`
  );

  const listing = execFileSync("tar", ["-tzf", archive], {
    encoding: "utf-8",
  }).split("\n");

  assert.ok(
    listing.includes("package/dist/index.js"),
    "the tarball holds dist/index.js"
  );
  assert.ok(
    listing.includes("package/dist/index.d.ts"),
    "the tarball holds dist/index.d.ts"
  );
  assert.ok(
    !listing.some(
      (entry) =>
        entry.startsWith("package/src/") || entry.startsWith("package/tests/")
    ),
    "the tarball holds no sources or tests"
  );

  await writeFile(
    path.join(temporary, "package.json"),
    JSON.stringify({
      dependencies: {
        "@iii-dev/helpers": manifest.devDependencies["@iii-dev/helpers"],
        "@justyannicc/evlog-iii": `file:${archive}`,
        evlog: manifest.devDependencies.evlog,
        "iii-sdk": manifest.devDependencies["iii-sdk"],
      },
      devDependencies: {
        "@types/node": manifest.devDependencies["@types/node"],
        typescript: manifest.devDependencies.typescript,
      },
      packageManager: manifest.packageManager,
      private: true,
      type: "module",
    })
  );
  await writeFile(
    path.join(temporary, "consumer.ts"),
    [
      'import { createIIIDrain, useLogger, withEvlog } from "@justyannicc/evlog-iii";',
      'import type { EvlogIIIDrainOptions, EvlogIIIOptions } from "@justyannicc/evlog-iii";',
      'const options: EvlogIIIOptions = { workerName: "orders" };',
      'const drainOptions: EvlogIIIDrainOptions = { mode: "engine" };',
      "export const surface = [createIIIDrain, useLogger, withEvlog, options, drainOptions];",
      "",
    ].join("\n")
  );
  await writeFile(
    path.join(temporary, "tsconfig.json"),
    JSON.stringify({
      compilerOptions: {
        module: "NodeNext",
        moduleResolution: "NodeNext",
        noEmit: true,
        skipLibCheck: false,
        strict: true,
        target: "ES2024",
        types: ["node"],
      },
      include: ["consumer.ts"],
    })
  );
  run("pnpm", ["install", "--ignore-scripts"], temporary);
  run("pnpm", ["exec", "tsc", "-p", "tsconfig.json"], temporary);

  const imported = execFileSync(
    process.execPath,
    [
      "--input-type=module",
      "--eval",
      'const m = await import("@justyannicc/evlog-iii"); console.log(Object.keys(m).sort().join(","));',
    ],
    { cwd: temporary, encoding: "utf-8" }
  ).trim();

  assert.equal(imported, "createIIIDrain,useLogger,withEvlog");
  console.log(
    `@justyannicc/evlog-iii@${manifest.version}: the packed tarball installs, imports and type-checks.`
  );
} finally {
  await rm(temporary, { force: true, recursive: true });
}
