import assert from "node:assert/strict";
import fs, { mkdir, mkdtemp, rm, symlink, writeFile } from "node:fs/promises";
import os from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import type { ToolCallContext } from "@unblocklabs/ooda-sdk";
import { defaultConfig } from "../src/config.ts";
import { createBuiltinTools, ProcessManager } from "../src/tools/builtins.ts";
import { fileTools } from "../src/tools/files.ts";
import { ToolRegistry } from "../src/tools/registry.ts";

async function fixture(
  t: TestContext,
  opts?: {
    processRetentionChars?: number;
    processLogTailChars?: number;
    readFileMaxChars?: number;
    readFileMaxBytes?: number;
    readFileMaxImageBytes?: number;
  },
) {
  const workspace = await mkdtemp(join(os.tmpdir(), "ooda-read-file-"));
  const processes = new ProcessManager();
  t.after(async () => {
    await processes.stop();
    await rm(workspace, { recursive: true, force: true });
  });
  const cfg = defaultConfig();
  Object.assign(cfg.agent, { workspace, stateDir: join(workspace, "state"), skillsDirs: [join(workspace, "skills")] });
  if (opts?.processRetentionChars !== undefined) cfg.tools.processRetentionChars = opts.processRetentionChars;
  if (opts?.processLogTailChars !== undefined) cfg.tools.processLogTailChars = opts.processLogTailChars;
  if (opts?.readFileMaxChars !== undefined) cfg.tools.readFileMaxChars = opts.readFileMaxChars;
  if (opts?.readFileMaxBytes !== undefined) cfg.tools.readFileMaxBytes = opts.readFileMaxBytes;
  if (opts?.readFileMaxImageBytes !== undefined) cfg.tools.readFileMaxImageBytes = opts.readFileMaxImageBytes;
  const registry = new ToolRegistry(cfg);
  registry.registerMany(createBuiltinTools(cfg, processes));
  const baseContext: ToolCallContext = {
    agentId: cfg.agent.id, sessionId: "session", sessionKey: "cli:session", conversationId: "conversation",
    runId: "run", lane: "cli", principal: { medium: "cli", chatType: "internal" }, workspace,
  };
  return {
    cfg,
    workspace,
    context: baseContext,
    call: (name: string, params: Record<string, unknown>, signal?: AbortSignal) =>
      registry.execute(name, params, signal ? { ...baseContext, signal } : baseContext),
  };
}

test("read_file reads full UTF-8 files, empty files, symlinks, and ~/ paths", async (t) => {
  const home = await mkdtemp(join(os.tmpdir(), "ooda-read-home-"));
  t.mock.method(os, "homedir", () => home);
  t.after(() => rm(home, { recursive: true, force: true }));
  const { workspace, call } = await fixture(t);

  const body = "alpha\nbeta ☃\r\ngamma\n";
  const filePath = join(workspace, "notes.txt");
  await writeFile(filePath, body, "utf8");

  const full = await call("read_file", { path: "notes.txt" });
  assert.equal(full.isError, undefined);
  assert.deepEqual(full.structuredContent, {
    path: filePath,
    kind: "text",
    startLine: 1,
    endLine: 3,
    totalLines: 3,
    truncated: false,
    bytes: Buffer.byteLength(body),
    content: body,
  });
  assert.equal(full.content[0]?.type, "text");
  // Full reads return the raw file text (no JSON escaping, no header).
  assert.equal(full.content[0].text, body);

  // Symlink to a regular file resolves and reads cleanly.
  const linkPath = join(workspace, "notes-link.txt");
  await symlink(filePath, linkPath, "file");
  const viaLink = await call("read_file", { path: "notes-link.txt" });
  assert.equal(viaLink.structuredContent?.content, body);
  assert.equal(viaLink.structuredContent?.totalLines, 3);

  // Empty file reports 0 lines cleanly.
  const emptyPath = join(workspace, "empty.txt");
  await writeFile(emptyPath, "");
  const empty = await call("read_file", { path: "empty.txt" });
  assert.deepEqual(empty.structuredContent, {
    path: emptyPath,
    kind: "text",
    startLine: 0,
    endLine: 0,
    totalLines: 0,
    truncated: false,
    bytes: 0,
    content: "",
  });

  // ~/ expands against HOME just like write_file / edit_file.
  const homeFile = join(home, "hello.txt");
  await writeFile(homeFile, "from home\n");
  const fromHome = await call("read_file", { path: "~/hello.txt" });
  assert.equal(fromHome.structuredContent?.path, homeFile);
  assert.equal(fromHome.structuredContent?.content, "from home\n");
});

test("read_file slices startLine/endLine ranges accurately and validates bounds", async (t) => {
  const { workspace, call } = await fixture(t);
  const filePath = join(workspace, "lines.txt");
  const content = "one\ntwo\nthree\nfour\nfive\n";
  await writeFile(filePath, content, "utf8");

  const middle = await call("read_file", { path: "lines.txt", startLine: 2, endLine: 4 });
  assert.deepEqual(middle.structuredContent, {
    path: filePath,
    kind: "text",
    startLine: 2,
    endLine: 4,
    totalLines: 5,
    truncated: false,
    bytes: Buffer.byteLength(content),
    content: "two\nthree\nfour",
  });
  assert.equal((middle.content[0] as { text: string }).text, `[${filePath} lines 2-4/5]\ntwo\nthree\nfour`);

  const tailOnly = await call("read_file", { path: "lines.txt", startLine: 4 });
  assert.equal(tailOnly.structuredContent?.startLine, 4);
  assert.equal(tailOnly.structuredContent?.endLine, 5);
  assert.equal(tailOnly.structuredContent?.content, "four\nfive");

  const headOnly = await call("read_file", { path: "lines.txt", endLine: 2 });
  assert.equal(headOnly.structuredContent?.startLine, 1);
  assert.equal(headOnly.structuredContent?.endLine, 2);
  assert.equal(headOnly.structuredContent?.content, "one\ntwo");

  const clampedEnd = await call("read_file", { path: "lines.txt", startLine: 4, endLine: 99 });
  assert.equal(clampedEnd.structuredContent?.endLine, 5);
  assert.equal(clampedEnd.structuredContent?.content, "four\nfive");

  const pastEof = await call("read_file", { path: "lines.txt", startLine: 20 });
  assert.equal(pastEof.structuredContent?.content, "");
  assert.equal(pastEof.structuredContent?.totalLines, 5);
  assert.equal(pastEof.structuredContent?.truncated, false);

  const reversed = await call("read_file", { path: "lines.txt", startLine: 4, endLine: 2 });
  assert.equal(reversed.isError, true);
  assert.match(JSON.stringify(reversed.content), /endLine/i);
});

test("read_file applies maxChars truncation and supports maxChars: 0 unlimited reads", async (t) => {
  const { workspace, call } = await fixture(t);
  const bigText = "abcdefghij".repeat(4000); // 40,000 chars (> default 32,768)
  await writeFile(join(workspace, "big.txt"), bigText, "utf8");

  // Default cap (32,768) truncates and sets truncated: true.
  const defaultRead = await call("read_file", { path: "big.txt" });
  assert.equal(defaultRead.structuredContent?.truncated, true);
  assert.equal((defaultRead.structuredContent?.content as string).length, 32_768);
  assert.equal(defaultRead.structuredContent?.bytes, 40_000);

  // Explicit small cap truncates cleanly.
  const smallCap = await call("read_file", { path: "big.txt", maxChars: 15 });
  assert.equal(smallCap.structuredContent?.truncated, true);
  assert.equal(smallCap.structuredContent?.content, bigText.slice(0, 15));
  // The single line was clipped mid-line, so the continuation restarts at it.
  assert.equal(smallCap.structuredContent?.nextStartLine, 1);
  assert.equal((smallCap.content[0] as { text: string }).text,
    `[${join(workspace, "big.txt")} lines 1-1/? (truncated; nextStartLine=1)]\n${bigText.slice(0, 15)}`);

  // Clipped on a line boundary: the continuation starts at the next line.
  await writeFile(join(workspace, "rows.txt"), "aaaa\nbbbb\ncccc\n", "utf8");
  const rows = await call("read_file", { path: "rows.txt", maxChars: 10 });
  assert.equal(rows.structuredContent?.content, "aaaa\nbbbb\n");
  assert.equal(rows.structuredContent?.endLine, 2);
  assert.equal(rows.structuredContent?.nextStartLine, 3);
  const next = await call("read_file", { path: "rows.txt", startLine: 3 });
  assert.equal(next.structuredContent?.content, "cccc");

  // maxChars: 0 disables truncation completely.
  const unlimited = await call("read_file", { path: "big.txt", maxChars: 0 });
  assert.equal(unlimited.structuredContent?.truncated, false);
  assert.equal(unlimited.structuredContent?.content, bigText);
});

test("read_file detects PNG, JPEG, WebP, and GIF by magic bytes only (never by extension) and returns ImageContent", async (t) => {
  const { workspace, call } = await fixture(t);

  const cases: Array<{ name: string; bytes: Buffer; mimeType: string }> = [
    {
      name: "mystery-png.bin", // magic bytes take priority over extension
      bytes: Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d]),
      mimeType: "image/png",
    },
    {
      name: "photo-no-ext",
      bytes: Buffer.from([0xff, 0xd8, 0xff, 0xe0, 0x00, 0x10, 0x4a, 0x46, 0x49, 0x46]),
      mimeType: "image/jpeg",
    },
    {
      name: "graphic.dat",
      bytes: Buffer.concat([Buffer.from("RIFF"), Buffer.from([0x24, 0x00, 0x00, 0x00]), Buffer.from("WEBP"), Buffer.from("VP8 ")]),
      mimeType: "image/webp",
    },
    {
      name: "anim87.raw",
      bytes: Buffer.concat([Buffer.from("GIF87a"), Buffer.from([0x01, 0x00, 0x01, 0x00])]),
      mimeType: "image/gif",
    },
    {
      name: "anim89.raw",
      bytes: Buffer.concat([Buffer.from("GIF89a"), Buffer.from([0x01, 0x00, 0x01, 0x00])]),
      mimeType: "image/gif",
    },
  ];

  for (const { name, bytes, mimeType } of cases) {
    const target = join(workspace, name);
    await writeFile(target, bytes);
    const result = await call("read_file", { path: name });
    assert.equal(result.isError, undefined, name);
    const expectedSummary = { path: target, kind: "image", mimeType, bytes: bytes.length };
    assert.deepEqual(result.structuredContent, expectedSummary, name);
    assert.equal(result.content.length, 2, name);
    assert.equal(result.content[0]?.type, "text", name);
    assert.deepEqual(JSON.parse(result.content[0].text), expectedSummary, name);
    assert.deepEqual(result.content[1], {
      type: "image",
      data: bytes.toString("base64"),
      mimeType,
    }, name);
  }

  // A Git LFS pointer or plain text file named .png / .webp MUST NOT be treated as an image.
  const lfsPointer = "version https://git-lfs.github.com/spec/v1\noid sha256:deadbeef\nsize 12345\n";
  await writeFile(join(workspace, "hero.png"), lfsPointer, "utf8");
  const lfsResult = await call("read_file", { path: "hero.png" });
  assert.equal(lfsResult.isError, undefined);
  assert.equal(lfsResult.structuredContent?.kind, "text");
  assert.equal(lfsResult.structuredContent?.content, lfsPointer);
  assert.equal(lfsResult.content.length, 1);

  await writeFile(join(workspace, "fake.webp"), "not actually a webp\n", "utf8");
  const fakeWebp = await call("read_file", { path: "fake.webp" });
  assert.equal(fakeWebp.isError, undefined);
  assert.equal(fakeWebp.structuredContent?.kind, "text");
  assert.equal(fakeWebp.structuredContent?.content, "not actually a webp\n");
});

test("read_file enforces readFileMaxImageBytes (with 0 = unlimited) without reading oversized images", async (t) => {
  const pngHeader = Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]);
  const bigPng = Buffer.concat([pngHeader, Buffer.alloc(1_024, 0x42)]);

  {
    const { workspace, call } = await fixture(t, { readFileMaxImageBytes: 256 });
    const target = join(workspace, "large.png");
    await writeFile(target, bigPng);

    let bytesReadFromHandle = 0;
    const origOpen = fs.open;
    t.mock.method(fs, "open", async (...args: Parameters<typeof fs.open>) => {
      const fh = await origOpen(...args);
      const origRead = fh.read.bind(fh);
      fh.read = (async (...readArgs: Parameters<typeof fh.read>) => {
        const res = await origRead(...readArgs);
        bytesReadFromHandle += res.bytesRead;
        return res;
      }) as typeof fh.read;
      return fh;
    });

    const rejected = await call("read_file", { path: "large.png" });
    assert.equal(rejected.isError, true);
    assert.equal(rejected.structuredContent?.kind, "image");
    assert.equal(rejected.structuredContent?.mimeType, "image/png");
    assert.equal(rejected.structuredContent?.bytes, bigPng.length);
    assert.match(String(rejected.structuredContent?.error), /readFileMaxImageBytes/);
    assert.match(String(rejected.structuredContent?.error), /1032/);
    assert.match(String(rejected.structuredContent?.error), /256/);
    assert.equal(rejected.content.length, 1);
    assert(bytesReadFromHandle <= 16, `expected only header read for oversized image, read ${bytesReadFromHandle} bytes`);
  }

  // readFileMaxImageBytes: 0 allows images of any size.
  {
    const { workspace, call } = await fixture(t, { readFileMaxImageBytes: 0 });
    await writeFile(join(workspace, "large.png"), bigPng);
    const allowed = await call("read_file", { path: "large.png" });
    assert.equal(allowed.isError, undefined);
    assert.equal(allowed.structuredContent?.kind, "image");
    assert.equal(allowed.structuredContent?.bytes, bigPng.length);
    assert.equal(allowed.content.length, 2);
    assert.equal(allowed.content[1]?.type, "image");
  }
});

test("read_file streams bounded reads without reading whole multi-MB files and enforces readFileMaxBytes", async (t) => {
  // 1. 1-char read of a 2MB file reads only the initial sniff window (<< 2MB) and omits totalLines before EOF.
  {
    const { workspace, call } = await fixture(t);
    const line = "0123456789abcdef".repeat(4) + "\n"; // 65 bytes per line
    const bigBody = line.repeat(32_768); // ~2.13 MB
    const target = join(workspace, "multi-mb.txt");
    await writeFile(target, bigBody, "utf8");

    let totalBytesRead = 0;
    const origOpen = fs.open;
    t.mock.method(fs, "open", async (...args: Parameters<typeof fs.open>) => {
      const fh = await origOpen(...args);
      const origRead = fh.read.bind(fh);
      fh.read = (async (...readArgs: Parameters<typeof fh.read>) => {
        const res = await origRead(...readArgs);
        totalBytesRead += res.bytesRead;
        return res;
      }) as typeof fh.read;
      return fh;
    });

    const oneChar = await call("read_file", { path: "multi-mb.txt", maxChars: 1 });
    assert.equal(oneChar.isError, undefined);
    assert.equal(oneChar.structuredContent?.content, "0");
    assert.equal(oneChar.structuredContent?.startLine, 1);
    assert.equal(oneChar.structuredContent?.endLine, 1);
    assert.equal(oneChar.structuredContent?.truncated, true);
    assert.equal(oneChar.structuredContent?.bytes, Buffer.byteLength(bigBody));
    assert.equal(oneChar.structuredContent?.totalLines, undefined);
    assert(totalBytesRead <= 65_536, `expected bounded streaming read <= 64KB, read ${totalBytesRead} bytes`);
  }

  // 2. readFileMaxBytes rejects unbounded reads exceeding cap, allows bounded reads, and 0 disables the cap.
  {
    const { workspace, call } = await fixture(t, { readFileMaxBytes: 1_024 });
    const body = "line-content-padding\n".repeat(200); // 4,200 bytes > 1,024
    await writeFile(join(workspace, "medium.txt"), body, "utf8");

    const unbounded = await call("read_file", { path: "medium.txt", maxChars: 0 });
    assert.equal(unbounded.isError, true);
    assert.match(String(unbounded.structuredContent?.error), /readFileMaxBytes/);

    const bounded = await call("read_file", { path: "medium.txt", startLine: 1, endLine: 2, maxChars: 50 });
    assert.equal(bounded.isError, undefined);
    assert.equal(bounded.structuredContent?.startLine, 1);
    assert.equal(bounded.structuredContent?.endLine, 2);
    assert.equal(bounded.structuredContent?.truncated, false);
    assert.equal(bounded.structuredContent?.content, "line-content-padding\nline-content-padding");
  }

  // 2b. Ranged reads scan past readFileMaxBytes to deep lines; the limit applies to the returned slice.
  {
    const { workspace, call } = await fixture(t, { readFileMaxBytes: 1_024 });
    const body = Array.from({ length: 2_000 }, (_, i) => `line ${i + 1}`).join("\n") + "\n"; // ~17 KB
    await writeFile(join(workspace, "deep.txt"), body, "utf8");
    const deep = await call("read_file", { path: "deep.txt", startLine: 1_990, endLine: 1_991 });
    assert.equal(deep.isError, undefined, JSON.stringify(deep.content));
    assert.equal(deep.structuredContent?.content, "line 1990\nline 1991");
    const tooWide = await call("read_file", { path: "deep.txt", startLine: 10, maxChars: 0 });
    assert.equal(tooWide.isError, true);
    assert.match(String(tooWide.structuredContent?.error), /Requested lines exceed readFileMaxBytes/);
  }

  {
    const { workspace, call } = await fixture(t, { readFileMaxBytes: 0, readFileMaxChars: 0 });
    const body = "z".repeat(5_000);
    await writeFile(join(workspace, "unbounded.txt"), body, "utf8");
    const full = await call("read_file", { path: "unbounded.txt" });
    assert.equal(full.isError, undefined);
    assert.equal(full.structuredContent?.truncated, false);
    assert.equal(full.structuredContent?.content, body);
  }
});

test("read_file preserves CRLF line endings in sliced ranges and reports accurate endLine on maxChars truncation", async (t) => {
  const { workspace, call } = await fixture(t);

  // Preserve CRLF in sliced ranges (including across a >8KB / >64KB chunk boundary).
  const crlfLines = ["first", "second", "third", "fourth"];
  const crlfBody = `${crlfLines.join("\r\n")}\r\n`;
  await writeFile(join(workspace, "crlf.txt"), crlfBody, "utf8");

  const slicedCrlf = await call("read_file", { path: "crlf.txt", startLine: 2, endLine: 3 });
  assert.equal(slicedCrlf.isError, undefined);
  assert.equal(slicedCrlf.structuredContent?.content, "second\r\nthird");
  assert.equal(slicedCrlf.structuredContent?.startLine, 2);
  assert.equal(slicedCrlf.structuredContent?.endLine, 3);
  assert.equal(slicedCrlf.structuredContent?.totalLines, 4);
  assert.equal(slicedCrlf.structuredContent?.truncated, false);

  // Cross-chunk CRLF split right at byte 8192 boundary ('\r' at 8191, '\n' at 8192).
  const padLine = "a".repeat(8191);
  const crossChunkBody = `${padLine}\r\nsecond\r\nthird\r\n`;
  await writeFile(join(workspace, "cross-crlf.txt"), crossChunkBody, "utf8");
  const crossRange = await call("read_file", { path: "cross-crlf.txt", startLine: 1, endLine: 2 });
  assert.equal(crossRange.isError, undefined);
  assert.equal(crossRange.structuredContent?.startLine, 1);
  assert.equal(crossRange.structuredContent?.endLine, 2);
  assert.equal(crossRange.structuredContent?.totalLines, 3);
  assert.equal(crossRange.structuredContent?.content, `${padLine}\r\nsecond`);

  // Accurate endLine when maxChars truncates mid-line or right at a line boundary.
  const fixedLines = "aaaaa\nbbbbb\nccccc\nddddd\n"; // 6 chars per line
  await writeFile(join(workspace, "fixed.txt"), fixedLines, "utf8");

  const midLine2 = await call("read_file", { path: "fixed.txt", maxChars: 8 });
  assert.equal(midLine2.structuredContent?.content, "aaaaa\nbb");
  assert.equal(midLine2.structuredContent?.startLine, 1);
  assert.equal(midLine2.structuredContent?.endLine, 2);
  assert.equal(midLine2.structuredContent?.truncated, true);

  const exactLine1 = await call("read_file", { path: "fixed.txt", maxChars: 6 });
  assert.equal(exactLine1.structuredContent?.content, "aaaaa\n");
  assert.equal(exactLine1.structuredContent?.startLine, 1);
  assert.equal(exactLine1.structuredContent?.endLine, 1);
  assert.equal(exactLine1.structuredContent?.truncated, true);

  const rangeTruncated = await call("read_file", { path: "fixed.txt", startLine: 2, endLine: 4, maxChars: 7 });
  assert.equal(rangeTruncated.structuredContent?.content, "bbbbb\nc");
  assert.equal(rangeTruncated.structuredContent?.startLine, 2);
  assert.equal(rangeTruncated.structuredContent?.endLine, 3);
  assert.equal(rangeTruncated.structuredContent?.truncated, true);

  const rangeExact = await call("read_file", { path: "fixed.txt", startLine: 2, endLine: 2, maxChars: 5 });
  assert.equal(rangeExact.structuredContent?.content, "bbbbb");
  assert.equal(rangeExact.structuredContent?.startLine, 2);
  assert.equal(rangeExact.structuredContent?.endLine, 2);
  assert.equal(rangeExact.structuredContent?.truncated, false);
});

test("read_file rejects unrecognized binary files with structured binary metadata", async (t) => {
  const { workspace, call } = await fixture(t);

  // NUL byte in first 8KB
  const nulPath = join(workspace, "blob.bin");
  const nulBytes = Buffer.from([0x7f, 0x45, 0x4c, 0x46, 0x00, 0x01, 0x02, 0x03]);
  await writeFile(nulPath, nulBytes);
  const nulResult = await call("read_file", { path: "blob.bin" });
  assert.equal(nulResult.isError, true);
  assert.equal(nulResult.structuredContent?.kind, "binary");
  assert.equal(nulResult.structuredContent?.path, nulPath);
  assert.equal(nulResult.structuredContent?.bytes, nulBytes.length);
  assert.equal(nulResult.content.length, 1);
  assert.equal(nulResult.content[0]?.type, "text");
  assert.ok(!nulResult.content[0].text.includes("\u0000"));

  // Invalid UTF-8 without NUL bytes
  const badUtf8Path = join(workspace, "bad-utf8.dat");
  const badUtf8 = Buffer.from([0x61, 0xff, 0xfe, 0x62]);
  await writeFile(badUtf8Path, badUtf8);
  const badResult = await call("read_file", { path: "bad-utf8.dat" });
  assert.equal(badResult.isError, true);
  assert.equal(badResult.structuredContent?.kind, "binary");
  assert.equal(badResult.structuredContent?.bytes, badUtf8.length);
});

test("read_file handles missing files, directories, and AbortSignal cancellation cleanly", async (t) => {
  const { workspace, context, call } = await fixture(t);

  const missing = await call("read_file", { path: "does-not-exist.txt" });
  assert.equal(missing.isError, true);
  assert.match(JSON.stringify(missing.content), /does not exist/i);

  const subdir = join(workspace, "subdir");
  await mkdir(subdir);
  const dirResult = await call("read_file", { path: "subdir" });
  assert.equal(dirResult.isError, true);
  assert.match(JSON.stringify(dirResult.content), /not a regular file/i);

  const filePath = join(workspace, "abortable.txt");
  await writeFile(filePath, "hello");
  const controller = new AbortController();
  controller.abort(new Error("cancelled by test"));

  // Direct execution throws abort reason cleanly before reading.
  const readFileTool = fileTools.find((tool) => tool.name === "read_file");
  assert.ok(readFileTool);
  await assert.rejects(
    () => readFileTool.execute({ path: "abortable.txt" }, { ...context, signal: controller.signal }),
    /cancelled by test/,
  );

  // Via registry, abort surfaces as an error result.
  const aborted = await call("read_file", { path: "abortable.txt" }, controller.signal);
  assert.equal(aborted.isError, true);
  assert.match(JSON.stringify(aborted.content), /cancelled by test/);
});

test("process infers run only for an unambiguous command", async (t) => {
  const { call } = await fixture(t);
  for (const params of [{ command: "printf ok" }, { command: "printf ok", action: "", id: "" }]) {
    const result = await call("process", params);
    assert.equal(result.structuredContent?.action, "run");
    assert.equal(result.structuredContent.output, "ok");
  }
  for (const params of [{}, { command: "  " }, { command: "true", id: "job" }, { command: "true", action: "typo" }]) {
    const result = await call("process", params);
    assert.equal(result.isError, true);
    assert.match((result.content[0] as { text: string }).text, /action/);
  }
});

test("process run and log report truncated and droppedChars accurately", async (t) => {
  const nodeBin = JSON.stringify(process.execPath);

  // 1. Output exceeding processRetentionChars reports truncated: true and exact droppedChars, and spills in full.
  {
    const { call } = await fixture(t, { processRetentionChars: 50 });
    const res = await call("process", { action: "run", command: `${nodeBin} -e 'process.stdout.write("A".repeat(120))'` });
    assert.equal(res.isError, undefined);
    assert.equal(res.structuredContent?.truncated, true);
    assert.equal(res.structuredContent?.droppedChars, 70);
    assert.equal((res.structuredContent?.output as string).length, 50);
    assert.equal(res.structuredContent?.output, "A".repeat(50));
    const fullOutputPath = res.structuredContent?.fullOutputPath as string;
    assert.equal(await fs.readFile(fullOutputPath, "utf8"), "A".repeat(120));
    // The model sees raw output under one compact status line, never a JSON-escaped envelope.
    assert.equal((res.content[0] as { type: "text"; text: string }).text,
      `[exit 0, truncated 70 chars; full output: ${fullOutputPath}]\n${"A".repeat(50)}`);
  }

  // 2. Output within processRetentionChars reports truncated: false and omits droppedChars.
  {
    const { call } = await fixture(t, { processRetentionChars: 200 });
    const res = await call("process", { action: "run", command: "printf 'hello world'" });
    assert.equal(res.isError, undefined);
    assert.equal(res.structuredContent?.truncated, false);
    assert.equal(res.structuredContent?.droppedChars, undefined);
    assert.equal(res.structuredContent?.output, "hello world");
    assert.equal((res.content[0] as { type: "text"; text: string }).text, "hello world");
  }

  // 2b. run ignores a legacy tailChars: the full retained output always reaches Shield.
  {
    const { call } = await fixture(t, { processRetentionChars: 50 });
    const command = `${nodeBin} -e 'process.stdout.write("x".repeat(80) + "\\nline \\"two\\"\\n")'`;
    const legacy = await call("process", { action: "run", command, tailChars: 11 });
    assert.equal((legacy.structuredContent?.output as string).length, 50);
    assert.equal(legacy.structuredContent?.droppedChars, 42);
    const exited = await call("process", { action: "run", command: "printf oops >&2; exit 3" });
    assert.equal((exited.content[0] as { type: "text"; text: string }).text, "[exit 3]\noops");
    assert.equal(((await call("process", { action: "run", command: "true" })).content[0] as { text: string }).text, "(no output)");
  }

  // 3. processRetentionChars: 0 (unlimited) retains all output with truncated: false.
  {
    const { call } = await fixture(t, { processRetentionChars: 0 });
    const res = await call("process", { action: "run", command: `${nodeBin} -e 'process.stdout.write("B".repeat(5000))'` });
    assert.equal(res.isError, undefined);
    assert.equal(res.structuredContent?.truncated, false);
    assert.equal(res.structuredContent?.droppedChars, undefined);
    assert.equal((res.structuredContent?.output as string).length, 5000);
  }

  // 4. Background process log reports truncated & droppedChars from retention cap and tailChars.
  {
    const { call } = await fixture(t, { processRetentionChars: 60, processLogTailChars: 1000 });
    const started = await call("process", { action: "start", command: `${nodeBin} -e 'process.stdout.write("X".repeat(100))'` });
    const id = started.structuredContent?.id as string;
    assert.ok(id);
    // Poll until exited
    let logRes = await call("process", { action: "log", id, tailChars: 0 });
    for (let i = 0; i < 40 && logRes.structuredContent?.running; i++) {
      await new Promise((r) => setTimeout(r, 25));
      logRes = await call("process", { action: "log", id, tailChars: 0 });
    }
    assert.equal(logRes.structuredContent?.running, false);
    assert.equal(logRes.structuredContent?.truncated, true);
    assert.equal(logRes.structuredContent?.droppedChars, 40);
    assert.equal((logRes.structuredContent?.output as string).length, 60);

    // Narrowing further with tailChars adds to droppedChars.
    const tailed = await call("process", { action: "log", id, tailChars: 25 });
    assert.equal(tailed.structuredContent?.truncated, true);
    assert.equal(tailed.structuredContent?.droppedChars, 75);
    assert.equal((tailed.structuredContent?.output as string).length, 25);
    const fullOutputPath = tailed.structuredContent?.fullOutputPath as string;
    assert.equal(await fs.readFile(fullOutputPath, "utf8"), "X".repeat(100));
    assert.equal((tailed.content[0] as { type: "text"; text: string }).text,
      `[process ${id} exit 0, truncated 75 chars; full output: ${fullOutputPath}]\n${"X".repeat(25)}`);
  }
});

test("process wait awaits completion or times out cleanly without killing, and start honors custom ids", async (t) => {
  const nodeBin = JSON.stringify(process.execPath);
  const { call } = await fixture(t, { processRetentionChars: 10000, processLogTailChars: 120 });

  // 1. Custom id on start + wait for completion + immediate return when already exited.
  const started = await call("process", {
    action: "start",
    id: "  my-build  ",
    command: `${nodeBin} -e 'console.log("HEADER: start"); setTimeout(() => { console.log("FOOTER: done"); process.exit(7); }, 60)'`,
  });
  assert.equal(started.isError, undefined);
  assert.equal(started.structuredContent?.id, "my-build");

  // Duplicate custom id while running is rejected.
  const dupRunning = await call("process", { action: "start", id: "my-build", command: "true" });
  assert.equal(dupRunning.isError, true);
  assert.match((dupRunning.content[0] as { text: string }).text, /Process id already in use: my-build/);

  const waited = await call("process", { action: "wait", id: "my-build", timeoutSec: 5 });
  assert.equal(waited.isError, undefined);
  assert.equal(waited.structuredContent?.action, "wait");
  assert.equal(waited.structuredContent?.id, "my-build");
  assert.equal(waited.structuredContent?.running, false);
  assert.equal(waited.structuredContent?.exitCode, 7);
  assert.equal(waited.structuredContent?.timedOut, false);
  assert.equal(waited.structuredContent?.truncated, false);
  assert.equal(waited.structuredContent?.output, "HEADER: start\nFOOTER: done\n");
  assert.equal((waited.content[0] as { text: string }).text, "[process my-build exit 7]\nHEADER: start\nFOOTER: done\n");

  // Waiting on an already-exited process returns immediately with the same result.
  const immediate = await call("process", { action: "wait", id: "my-build", timeoutSec: 0.001 });
  assert.equal(immediate.structuredContent?.running, false);
  assert.equal(immediate.structuredContent?.exitCode, 7);
  assert.equal(immediate.structuredContent?.timedOut, false);

  // Custom id can be reused cleanly once the prior process has exited.
  const reused = await call("process", { action: "start", id: "my-build", command: "printf reused" });
  assert.equal(reused.isError, undefined);
  assert.equal(reused.structuredContent?.id, "my-build");
  const reusedWait = await call("process", { action: "wait", id: "my-build" });
  assert.equal(reusedWait.structuredContent?.output, "reused");

  // Blank id falls back to generated proc_... id.
  const blankId = await call("process", { action: "start", id: "   ", command: "printf ok" });
  assert.equal(blankId.isError, undefined);
  assert.match(String(blankId.structuredContent?.id), /^proc_/);
  await call("process", { action: "wait", id: blankId.structuredContent?.id });

  // 2. wait timeout leaves the background process running so a subsequent wait or kill succeeds.
  const slow = await call("process", {
    action: "start",
    id: "slow-job",
    command: `${nodeBin} -e 'console.log("BOOTING"); setTimeout(() => { console.log("FINISHED"); }, 250)'`,
  });
  assert.equal(slow.structuredContent?.id, "slow-job");

  const timed = await call("process", { action: "wait", id: "slow-job", timeoutSec: 0.05 });
  assert.equal(timed.isError, undefined);
  assert.equal(timed.structuredContent?.running, true);
  assert.equal(timed.structuredContent?.exitCode, null);
  assert.equal(timed.structuredContent?.timedOut, true);
  assert.match((timed.content[0] as { text: string }).text, /^\[timedOut after 0\.05s, process slow-job running .*wait.*timeoutSec/);

  // Second wait with timeoutSec: 0 (unlimited) completes cleanly.
  const finished = await call("process", { action: "wait", id: "slow-job", timeoutSec: 0 });
  assert.equal(finished.structuredContent?.running, false);
  assert.equal(finished.structuredContent?.exitCode, 0);
  assert.equal(finished.structuredContent?.timedOut, false);
  assert.equal(finished.structuredContent?.output, "BOOTING\nFINISHED\n");

  // Unknown id and caller abort fail cleanly.
  const unknown = await call("process", { action: "wait", id: "no-such-proc" });
  assert.equal(unknown.isError, true);
  assert.match((unknown.content[0] as { text: string }).text, /Process not found: no-such-proc/);

  await call("process", { action: "start", id: "abort-job", command: "sleep 10" });
  const ac = new AbortController();
  setTimeout(() => ac.abort(new Error("caller aborted wait")), 30);
  const aborted = await call("process", { action: "wait", id: "abort-job", timeoutSec: 5 }, ac.signal);
  assert.equal(aborted.isError, true);
  assert.match((aborted.content[0] as { text: string }).text, /caller aborted wait/);
  await call("process", { action: "kill", id: "abort-job" });
});

test("process run and wait return full retained output (legacy tailChars ignored) while log keeps head + tail", async (t) => {
  const nodeBin = JSON.stringify(process.execPath);
  const { call } = await fixture(t, { processRetentionChars: 10000, processLogTailChars: 120 });

  const emitCmd = `${nodeBin} -e 'process.stdout.write("SUMMARY_HEAD_MARKER\\n" + "M".repeat(400) + "\\nFINAL_TAIL_MARKER\\n")'`;
  const totalLen = "SUMMARY_HEAD_MARKER\n".length + 400 + "\nFINAL_TAIL_MARKER\n".length;

  // 1. run returns full retained output for d1 Shield, even when a legacy caller passes tailChars.
  for (const params of [{}, { tailChars: 120 }]) {
    const fullRun = await call("process", { action: "run", command: emitCmd, ...params });
    assert.equal(fullRun.structuredContent?.truncated, false);
    assert.equal((fullRun.structuredContent?.output as string).length, totalLen);
  }

  // 2. Background start + wait (full, legacy tailChars ignored) + log (uses processLogTailChars=120).
  await call("process", { action: "start", id: "head-tail-job", command: emitCmd });
  for (const params of [{}, { tailChars: 120 }]) {
    const fullWait = await call("process", { action: "wait", id: "head-tail-job", ...params });
    assert.equal(fullWait.structuredContent?.truncated, false);
    assert.equal((fullWait.structuredContent?.output as string).length, totalLen);
  }

  const slicedLog = await call("process", { action: "log", id: "head-tail-job" });
  const logOut = slicedLog.structuredContent?.output as string;
  assert.equal(slicedLog.structuredContent?.truncated, true);
  assert.ok(logOut.length <= 120);
  assert.ok(logOut.startsWith("SUMMARY_HEAD_MARKER"), logOut);
  assert.ok(logOut.endsWith("FINAL_TAIL_MARKER\n"), logOut);
  assert.match(logOut, /\n\.\.\. \[truncated \d+ chars\] \.\.\.\n/);
});

test("process never advertises tailChars and strips harness API keys from child shells", async (t) => {
  const { call } = await fixture(t);
  const tools = createBuiltinTools(defaultConfig(), new ProcessManager());
  const schema = tools.find(({ name }) => name === "process")!.parameters as { properties: Record<string, unknown> };
  assert.equal("tailChars" in schema.properties, false);

  const saved = { CODEX_LB_API_KEY: process.env.CODEX_LB_API_KEY, OODA_KEEP_ME: process.env.OODA_KEEP_ME };
  t.after(() => {
    for (const [key, value] of Object.entries(saved)) value === undefined ? delete process.env[key] : process.env[key] = value;
  });
  Object.assign(process.env, { CODEX_LB_API_KEY: "sk-harness-secret", OODA_KEEP_ME: "kept" });
  const run = await call("process", { action: "run", command: "env" });
  assert.doesNotMatch(String(run.structuredContent?.output), /^CODEX_LB_API_KEY=|sk-harness-secret/m);
  assert.match(String(run.structuredContent?.output), /OODA_KEEP_ME=kept/);
  await call("process", { action: "start", id: "env-job", command: "env" });
  const waited = await call("process", { action: "wait", id: "env-job", timeoutSec: 5 });
  assert.doesNotMatch(String(waited.structuredContent?.output), /sk-harness-secret/);
  assert.match(String(waited.structuredContent?.output), /OODA_KEEP_ME=kept/);
});
