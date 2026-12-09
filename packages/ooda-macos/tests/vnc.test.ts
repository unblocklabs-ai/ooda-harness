import assert from "node:assert/strict";
import { createDecipheriv, createHash, randomBytes } from "node:crypto";
import { spawn } from "node:child_process";
import { chmod, mkdtemp, rm, symlink, writeFile } from "node:fs/promises";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { describe, it, type TestContext } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import zlib from "node:zlib";
import { resolveMacosConfig, resolveVncConfig, type MacosVncConfig } from "../src/config.ts";
import { PeekabooDriver, PeekabooError, unionDisplayBounds } from "../src/driver.ts";
import {
  KEYSYM,
  MAX_CUT_TEXT_BYTES,
  MAX_FB_DIMENSION,
  MAX_REASON_BYTES,
  VncClient,
  desEncryptBlock,
  encodePng,
  isLoopbackHost,
  modifierKeysym,
  parseChord,
  readPasswordFile,
  vncAuthKey,
  vncAuthResponse,
  type VncClientOptions,
} from "../src/vnc.ts";

/** Independent DES-ECB oracle: single DES is 3DES-EDE with the key repeated three times. */
function desDecrypt(key: Uint8Array, data: Uint8Array): Buffer {
  const decipher = createDecipheriv("des-ede3-ecb", Buffer.concat([key, key, key]), null);
  decipher.setAutoPadding(false);
  return Buffer.concat([decipher.update(data), decipher.final()]);
}

// ---------------------------------------------------------------------------------------------
// Independent helpers (deliberately not reusing src/vnc.ts math where a server must verify it)
// ---------------------------------------------------------------------------------------------

/** RFC 2409 Oakley Group 2 (1024-bit MODP) prime, as used by Apple screensharingd for ARD type 30. */
const OAKLEY_GROUP2_PRIME = Buffer.from(
  "FFFFFFFFFFFFFFFFC90FDAA22168C234C4C6628B80DC1CD129024E088A67CC74020BBEA63B139B22514A08798E3404DD" +
  "EF9519B3CD3A431B302B0A6DF25F14374FE1356D6D51C245E485B576625E7EC6F44C42E9A637ED6B0BFF5CB6F406B7ED" +
  "EE386BFB5A899FA5AE9F24117C4B1FE649286651ECE65381FFFFFFFFFFFFFFFF",
  "hex",
);

function big(buf: Buffer): bigint {
  return BigInt(`0x${buf.toString("hex")}`);
}

function bigBuf(n: bigint, len: number): Buffer {
  const hex = n.toString(16).padStart(len * 2, "0");
  return Buffer.from(hex, "hex");
}

function powMod(b: bigint, e: bigint, m: bigint): bigint {
  let r = 1n;
  b %= m;
  for (; e > 0n; e >>= 1n, b = (b * b) % m) if (e & 1n) r = (r * b) % m;
  return r;
}

function u16(n: number): Buffer { const b = Buffer.alloc(2); b.writeUInt16BE(n); return b; }
function u32(n: number): Buffer { const b = Buffer.alloc(4); b.writeUInt32BE(n); return b; }
function s32(n: number): Buffer { const b = Buffer.alloc(4); b.writeInt32BE(n); return b; }
function lenStr(s: string): Buffer { const b = Buffer.from(s, "utf8"); return Buffer.concat([u32(b.length), b]); }

type RGB = [number, number, number];

/** Pixels in the client-requested format: 32bpp little-endian, rShift 16, gShift 8, bShift 0 => bytes B,G,R,X. */
function bgrx(pixels: RGB[]): Buffer {
  const out = Buffer.alloc(pixels.length * 4);
  pixels.forEach(([r, g, b], i) => { out[i * 4] = b; out[i * 4 + 1] = g; out[i * 4 + 2] = r; out[i * 4 + 3] = 0; });
  return out;
}

function rectHeader(x: number, y: number, w: number, h: number, encoding: number): Buffer {
  return Buffer.concat([u16(x), u16(y), u16(w), u16(h), s32(encoding)]);
}

function fbUpdate(rects: Buffer[]): Buffer {
  return Buffer.concat([Buffer.from([0, 0]), u16(rects.length), ...rects]);
}

function region(fn: (x: number, y: number) => RGB, x0: number, y0: number, w: number, h: number): RGB[] {
  const out: RGB[] = [];
  for (let y = y0; y < y0 + h; y += 1) for (let x = x0; x < x0 + w; x += 1) out.push(fn(x, y));
  return out;
}

/** Minimal PNG decoder (8-bit RGBA, filter 0) that validates every chunk CRC. */
function decodePng(png: Buffer): { width: number; height: number; pixel: (x: number, y: number) => [number, number, number, number] } {
  assert.deepEqual(png.subarray(0, 8), Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]));
  let off = 8;
  let width = 0;
  let height = 0;
  const idat: Buffer[] = [];
  let sawEnd = false;
  while (off < png.length) {
    const len = png.readUInt32BE(off);
    const type = png.subarray(off + 4, off + 8).toString("latin1");
    const data = png.subarray(off + 8, off + 8 + len);
    const crc = png.readUInt32BE(off + 8 + len);
    assert.equal(zlib.crc32(png.subarray(off + 4, off + 8 + len)) >>> 0, crc, `CRC of ${type}`);
    if (type === "IHDR") {
      width = data.readUInt32BE(0);
      height = data.readUInt32BE(4);
      assert.deepEqual([...data.subarray(8, 13)], [8, 6, 0, 0, 0]);
    } else if (type === "IDAT") idat.push(data);
    else if (type === "IEND") sawEnd = true;
    off += 12 + len;
  }
  assert.ok(sawEnd);
  const raw = zlib.inflateSync(Buffer.concat(idat));
  assert.equal(raw.length, (width * 4 + 1) * height);
  for (let y = 0; y < height; y += 1) assert.equal(raw[y * (width * 4 + 1)], 0);
  return {
    width,
    height,
    pixel: (x, y) => {
      const i = y * (width * 4 + 1) + 1 + x * 4;
      return [raw[i], raw[i + 1], raw[i + 2], raw[i + 3]];
    },
  };
}

class TestReader {
  private buf = Buffer.alloc(0);
  private waiter?: () => void;
  private closed = false;
  constructor(sock: net.Socket) {
    sock.on("data", (c: Buffer) => { this.buf = Buffer.concat([this.buf, c]); this.waiter?.(); });
    sock.on("close", () => { this.closed = true; this.waiter?.(); });
    sock.on("error", () => undefined);
  }
  async read(n: number): Promise<Buffer> {
    while (this.buf.length < n) {
      if (this.closed) throw new Error("client closed");
      await new Promise<void>((resolve) => { this.waiter = resolve; });
      this.waiter = undefined;
    }
    const out = this.buf.subarray(0, n);
    this.buf = this.buf.subarray(n);
    return out;
  }
  async u8() { return (await this.read(1))[0]; }
  async u16() { return (await this.read(2)).readUInt16BE(0); }
  async u32() { return (await this.read(4)).readUInt32BE(0); }
}

type RfbEvent =
  | { type: "key"; down: boolean; key: number }
  | { type: "pointer"; mask: number; x: number; y: number };

interface Session {
  clientVersion?: string;
  chosenType?: number;
  username?: string;
  password?: string;
  sharedFlag?: number;
  pixelFormat?: Buffer;
  encodings?: number[];
  requests: Array<{ incremental: number; x: number; y: number; w: number; h: number }>;
  events: RfbEvent[];
  closed: Promise<void>;
  deflate: zlib.Deflate;
}

interface MockOptions {
  banner?: string;
  securityTypes?: number[];
  expectUsername?: string;
  expectPassword?: string;
  failReason?: string;
  refuseReason?: string;
  silent?: boolean;
  width?: number;
  height?: number;
  keyLen?: number;
  /** Override the ServerInit desktop-name length field (the name bytes themselves are not sent). */
  desktopNameLength?: number;
  onUpdateRequest?: (session: Session, n: number, sock: net.Socket) => Promise<void> | void;
}

/** Persistent per-connection zlib stream, sync-flushed per rectangle (RFC 6143 §7.7.2). */
function deflateChunk(deflate: zlib.Deflate, data: Buffer): Promise<Buffer> {
  return new Promise((resolve) => {
    const chunks: Buffer[] = [];
    const onData = (c: Buffer) => chunks.push(c);
    deflate.on("data", onData);
    deflate.write(data);
    deflate.flush(zlib.constants.Z_SYNC_FLUSH, () => setImmediate(() => {
      deflate.off("data", onData);
      resolve(Buffer.concat(chunks));
    }));
  });
}

async function zlibRect(session: Session, x: number, y: number, w: number, h: number, pixels: Buffer): Promise<Buffer> {
  const compressed = await deflateChunk(session.deflate, pixels);
  return Buffer.concat([rectHeader(x, y, w, h, 6), u32(compressed.length), compressed]);
}

class MockRfbServer {
  readonly sessions: Session[] = [];
  private readonly sockets = new Set<net.Socket>();
  private readonly server: net.Server;
  private readonly opts: MockOptions;
  port = 0;

  constructor(opts: MockOptions = {}) {
    this.opts = opts;
    this.server = net.createServer((sock) => {
      this.sockets.add(sock);
      let markClosed = () => {};
      const session: Session = {
        requests: [],
        events: [],
        closed: new Promise<void>((resolve) => { markClosed = resolve; }),
        deflate: zlib.createDeflate(),
      };
      sock.on("close", () => { this.sockets.delete(sock); session.deflate.close(); markClosed(); });
      this.sessions.push(session);
      this.serve(sock, session).catch(() => sock.destroy());
    });
  }

  async start(): Promise<this> {
    await new Promise<void>((resolve) => this.server.listen(0, "127.0.0.1", resolve));
    this.port = (this.server.address() as net.AddressInfo).port;
    return this;
  }

  async stop(): Promise<void> {
    for (const s of this.sockets) s.destroy();
    await new Promise<void>((resolve) => this.server.close(() => resolve()));
  }

  async waitForEvents(session: Session, n: number): Promise<RfbEvent[]> {
    for (let i = 0; i < 400 && session.events.length < n; i += 1) await delay(5);
    assert.ok(session.events.length >= n, `expected ${n} events, got ${session.events.length}`);
    return session.events.splice(0, session.events.length);
  }

  private async serve(sock: net.Socket, s: Session): Promise<void> {
    const o = this.opts;
    if (o.silent) return;
    const r = new TestReader(sock);
    sock.write(o.banner ?? "RFB 003.889\n");
    s.clientVersion = (await r.read(12)).toString("latin1");
    if (o.refuseReason) {
      sock.end(Buffer.concat([Buffer.from([0]), lenStr(o.refuseReason)]));
      return;
    }
    const types = o.securityTypes ?? [30, 2];
    sock.write(Buffer.from([types.length, ...types]));
    s.chosenType = await r.u8();
    let ok = true;
    if (s.chosenType === 30) {
      const keyLen = o.keyLen ?? 128;
      const prime = keyLen === 128 ? OAKLEY_GROUP2_PRIME : Buffer.concat([Buffer.from([0xff]), randomBytes(keyLen - 2), Buffer.from([0xff])]);
      const p = big(prime);
      const priv = big(randomBytes(32)) + 2n;
      const serverPub = bigBuf(powMod(2n, priv, p), keyLen);
      sock.write(Buffer.concat([u16(2), u16(keyLen), prime, serverPub]));
      const encrypted = await r.read(128);
      const clientPub = await r.read(keyLen);
      const shared = bigBuf(powMod(big(clientPub), priv, p), keyLen);
      const key = createHash("md5").update(shared).digest();
      const decipher = createDecipheriv("aes-128-ecb", key, null);
      decipher.setAutoPadding(false);
      const plain = Buffer.concat([decipher.update(encrypted), decipher.final()]);
      s.username = plain.subarray(0, plain.indexOf(0)).toString("utf8");
      s.password = plain.subarray(64, plain.indexOf(0, 64)).toString("utf8");
      ok = s.username === o.expectUsername && s.password === o.expectPassword;
    } else if (s.chosenType === 2) {
      const challenge = randomBytes(16);
      sock.write(challenge);
      const response = await r.read(16);
      const key = vncAuthKey(o.expectPassword ?? "");
      ok = desDecrypt(key, response).equals(challenge);
      s.password = ok ? o.expectPassword : undefined;
    }
    if (!ok || o.failReason) {
      sock.end(Buffer.concat([u32(1), lenStr(o.failReason ?? "Authentication failed")]));
      return;
    }
    sock.write(u32(0));
    s.sharedFlag = await r.u8();
    const width = o.width ?? 4;
    const height = o.height ?? 3;
    const serverPf = Buffer.from([32, 24, 0, 1, 0, 255, 0, 255, 0, 255, 16, 8, 0, 0, 0, 0]);
    if (o.desktopNameLength !== undefined) {
      sock.write(Buffer.concat([u16(width), u16(height), serverPf, u32(o.desktopNameLength)]));
      return;
    }
    sock.write(Buffer.concat([u16(width), u16(height), serverPf, lenStr("Mock Mac mini")]));
    for (;;) {
      const type = await r.u8();
      if (type === 0) {
        await r.read(3);
        s.pixelFormat = Buffer.from(await r.read(16));
      } else if (type === 2) {
        await r.read(1);
        const n = await r.u16();
        const encs = await r.read(n * 4);
        s.encodings = Array.from({ length: n }, (_, i) => encs.readInt32BE(i * 4));
      } else if (type === 3) {
        const req = await r.read(9);
        s.requests.push({ incremental: req[0], x: req.readUInt16BE(1), y: req.readUInt16BE(3), w: req.readUInt16BE(5), h: req.readUInt16BE(7) });
        await o.onUpdateRequest?.(s, s.requests.length, sock);
      } else if (type === 4) {
        const ev = await r.read(7);
        s.events.push({ type: "key", down: ev[0] === 1, key: ev.readUInt32BE(3) });
      } else if (type === 5) {
        const ev = await r.read(5);
        s.events.push({ type: "pointer", mask: ev[0], x: ev.readUInt16BE(1), y: ev.readUInt16BE(3) });
      } else {
        throw new Error(`mock: unexpected client message ${type}`);
      }
    }
  }
}

async function canConnectMappedLoopback(): Promise<boolean> {
  const probe = net.createServer((sock) => sock.destroy());
  await new Promise<void>((resolve) => probe.listen(0, "127.0.0.1", resolve));
  const { port } = probe.address() as net.AddressInfo;
  try {
    return await new Promise<boolean>((resolve) => {
      const sock = net.connect({ host: "::ffff:127.0.0.1", port });
      const timer = setTimeout(() => { sock.destroy(); resolve(false); }, 2_000);
      sock.once("connect", () => { clearTimeout(timer); sock.destroy(); resolve(true); });
      sock.once("error", () => { clearTimeout(timer); resolve(false); });
    });
  } finally {
    await new Promise<void>((resolve) => probe.close(() => resolve()));
  }
}

function vncConfig(port: number, overrides: Partial<MacosVncConfig> = {}): MacosVncConfig {
  return { ...resolveVncConfig({ enabled: true, port, timeoutMs: 5_000, idleDisconnectMs: 0 }), ...overrides };
}

async function startServer(t: TestContext, opts: MockOptions): Promise<MockRfbServer> {
  const server = await new MockRfbServer(opts).start();
  t.after(() => server.stop());
  return server;
}

function makeClient(t: TestContext, config: MacosVncConfig, options: VncClientOptions = {}): VncClient {
  const client = new VncClient(config, options);
  t.after(() => client.dispose());
  return client;
}

const solid = (rgb: RGB) => () => rgb;
const base = (x: number, y: number): RGB => [10 + x * 50, 20 + y * 60, 250 - x * 40 - y * 10];

/** Full-screen Raw update for any request. */
function rawResponder(fn: (x: number, y: number) => RGB) {
  return (s: Session, _n: number, sock: net.Socket) => {
    const w = s.requests.at(-1)!.w;
    const h = s.requests.at(-1)!.h;
    sock.write(fbUpdate([Buffer.concat([rectHeader(0, 0, w, h, 0), bgrx(region(fn, 0, 0, w, h))])]));
  };
}

// ---------------------------------------------------------------------------------------------

describe("Screen Sharing (RFB 3.8) authentication", () => {
  it("authenticates with Apple ARD type 30 (1024-bit DH + MD5 + AES-128-ECB); server decrypts exact credentials", async (t) => {
    const server = await startServer(t, {
      expectUsername: "ooda-operator",
      expectPassword: "P@ss!123 ünïcødé",
      onUpdateRequest: rawResponder(solid([1, 2, 3])),
    });
    // Credentials resolved from the injected environment (usernameEnv/passwordEnv), never from config literals.
    const client = makeClient(t, vncConfig(server.port), {
      env: { MACOS_VNC_USERNAME: "ooda-operator", MACOS_VNC_PASSWORD: "P@ss!123 ünïcødé" },
    });
    const shot = await client.captureScreen();
    const s = server.sessions[0];
    assert.equal(s.clientVersion, "RFB 003.008\n");
    assert.equal(s.chosenType, 30);
    assert.equal(s.username, "ooda-operator");
    assert.equal(s.password, "P@ss!123 ünïcødé");
    assert.equal(s.sharedFlag, 1);
    assert.equal(shot.frame.source, "vnc");
    assert.equal(client.connected, true);
  });

  it("rejects out-of-range ARD key lengths as a protocol error", async (t) => {
    const server = await startServer(t, { keyLen: 32, expectUsername: "u", expectPassword: "p" });
    const client = makeClient(t, vncConfig(server.port, { username: "u", password: "p" }));
    await assert.rejects(client.captureScreen(), (err: unknown) => err instanceof PeekabooError && err.code === "VNC_PROTOCOL_ERROR");
  });

  it("pure-TS DES matches FIPS test vectors and node:crypto", () => {
    const vectors: Array<[string, string, string]> = [
      ["133457799BBCDFF1", "0123456789ABCDEF", "85E813540F0AB405"],
      ["0E329232EA6D0D73", "8787878787878787", "0000000000000000"],
    ];
    for (const [key, pt, ct] of vectors) {
      const enc = desEncryptBlock(Buffer.from(key, "hex"), Buffer.from(pt, "hex"));
      assert.equal(enc.toString("hex").toUpperCase(), ct);
      assert.equal(desDecrypt(Buffer.from(key, "hex"), enc).toString("hex").toUpperCase(), pt);
    }
    // RFB VNC auth: per-byte bit-reversed key, both 8-byte halves encrypted.
    assert.deepEqual([...vncAuthKey("ab")], [0x86, 0x46, 0, 0, 0, 0, 0, 0]);
    const challenge = Buffer.from("00112233445566778899aabbccddeeff", "hex");
    const resp = vncAuthResponse("secret12XYZ", challenge);
    const key = vncAuthKey("secret12");
    assert.deepEqual(desDecrypt(key, resp), challenge);
  });

  it("authenticates with standard VNC type 2 from an owner-only passwordFile (trailing CRLF stripped)", async (t) => {
    const dir = await mkdtemp(path.join(os.tmpdir(), "ooda-vnc-pw-"));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const file = path.join(dir, "vnc-password");
    await writeFile(file, "hunter22\r\n");
    await chmod(file, 0o600);
    const server = await startServer(t, { securityTypes: [2], expectPassword: "hunter22", onUpdateRequest: rawResponder(solid([9, 9, 9])) });
    const client = makeClient(t, vncConfig(server.port, { passwordFile: file }), { env: {} });
    await client.captureScreen();
    assert.equal(server.sessions[0].chosenType, 2);
    assert.equal(server.sessions[0].password, "hunter22");
  });

  it("auth=auto prefers ARD only when a username is available and falls back to VNC type 2", async (t) => {
    const server = await startServer(t, { securityTypes: [30, 2], expectPassword: "pw", onUpdateRequest: rawResponder(solid([0, 0, 0])) });
    const client = makeClient(t, vncConfig(server.port, { auth: "vnc", password: "pw" }));
    await client.captureScreen();
    assert.equal(server.sessions[0].chosenType, 2);
  });

  it("surfaces count=0 refusal reasons cleanly", async (t) => {
    const server = await startServer(t, { refuseReason: "Too many security failures" });
    const client = makeClient(t, vncConfig(server.port, { password: "pw" }));
    await assert.rejects(client.captureScreen(), (err: unknown) =>
      err instanceof PeekabooError && err.code === "VNC_HANDSHAKE_FAILED" && /Too many security failures/.test(err.message));
  });
});

describe("Screen Sharing framebuffer capture", () => {
  it("encodes stored PNGs without changing RGBA pixels or dimensions", async () => {
    const width = 128;
    const height = 129;
    const rgba = Buffer.from(Array.from({ length: width * height * 4 }, (_, i) => i % 256));
    const stored = await encodePng(rgba, width, height, { level: 0 });
    const compressed = await encodePng(rgba, width, height);
    assert.ok(stored.length > rgba.length && compressed.length < rgba.length);
    const decoded = decodePng(stored);
    assert.deepEqual([decoded.width, decoded.height], [width, height]);
    for (let y = 0; y < height; y++) {
      for (let x = 0; x < width; x++) {
        const offset = (y * width + x) * 4;
        assert.deepEqual(decoded.pixel(x, y), [...rgba.subarray(offset, offset + 4)]);
      }
    }
  });

  it("decodes Raw, CopyRect, persistent Zlib, skips Bell/ServerCutText, and handles DesktopSize resize", async (t) => {
    const base2 = (x: number, y: number): RGB => [200 - x * 30, 5 + x * 7 + y * 3, 17 + y * 40];
    const server = await startServer(t, {
      securityTypes: [2],
      expectPassword: "pw",
      async onUpdateRequest(s, n, sock) {
        if (n === 1) {
          // Rows 0-1 Raw; row 2 left half via CopyRect from (0,0); row 2 right half via two Zlib rects on ONE stream.
          const rects = [
            Buffer.concat([rectHeader(0, 0, 4, 2, 0), bgrx(region(base, 0, 0, 4, 2))]),
            Buffer.concat([rectHeader(0, 2, 2, 1, 1), u16(0), u16(0)]),
            await zlibRect(s, 2, 2, 1, 1, bgrx(region(base, 2, 2, 1, 1))),
            await zlibRect(s, 3, 2, 1, 1, bgrx(region(base, 3, 2, 1, 1))),
          ];
          sock.write(fbUpdate(rects));
        } else if (n === 2) {
          // Unsolicited Bell + clipboard, then a resize-only update.
          sock.write(Buffer.concat([Buffer.from([2]), Buffer.from([3, 0, 0, 0]), lenStr("clipboard text"),
            fbUpdate([rectHeader(0, 0, 6, 4, -223)])]));
        } else {
          sock.write(fbUpdate([await zlibRect(s, 0, 0, 6, 4, bgrx(region(base2, 0, 0, 6, 4)))]));
        }
      },
    });
    const client = makeClient(t, vncConfig(server.port, { password: "pw", auth: "vnc" }));

    const first = await client.captureScreen();
    const s = server.sessions[0];
    assert.deepEqual(s.pixelFormat, Buffer.from([32, 24, 0, 1, 0, 255, 0, 255, 0, 255, 16, 8, 0, 0, 0, 0]));
    assert.deepEqual(s.encodings, [0, 1, 6, -223]);
    assert.equal(first.mimeType, "image/png");
    assert.deepEqual([first.frame.imageWidth, first.frame.imageHeight], [4, 3]);
    assert.deepEqual(first.frame.logicalBounds, { x: 0, y: 0, width: 4, height: 3 });
    assert.equal(first.frame.mode, "screen");
    assert.equal(first.frame.composited, true);
    const png1 = decodePng(first.bytes);
    assert.deepEqual([png1.width, png1.height], [4, 3]);
    for (let y = 0; y < 3; y += 1) {
      for (let x = 0; x < 4; x += 1) {
        const expected = y === 2 && x < 2 ? base(x, 0) : base(x, y);
        assert.deepEqual(png1.pixel(x, y), [...expected, 255], `pixel ${x},${y}`);
      }
    }
    // R != B everywhere, so a missing BGRA->RGBA swap would fail above. Spot-check explicitly:
    assert.deepEqual(png1.pixel(0, 0), [10, 20, 250, 255]);

    const second = await client.captureScreen();
    assert.deepEqual(s.requests.map((r) => [r.incremental, r.w, r.h]), [[0, 4, 3], [0, 4, 3], [0, 6, 4]]);
    assert.deepEqual([second.frame.imageWidth, second.frame.imageHeight], [6, 4]);
    assert.deepEqual(client.framebufferSize, { width: 6, height: 4 });
    const png2 = decodePng(second.bytes);
    for (let y = 0; y < 4; y += 1) for (let x = 0; x < 6; x += 1) assert.deepEqual(png2.pixel(x, y), [...base2(x, y), 255]);
  });

  it("maps Retina framebuffer pixels to logical points and crops regions in memory", async (t) => {
    const server = await startServer(t, { securityTypes: [2], expectPassword: "pw", onUpdateRequest: rawResponder(base) });
    const client = makeClient(t, vncConfig(server.port, { password: "pw" }), {
      // 4x3 framebuffer shown as a 2x1.5-point display at (100, 50) => scale factor 2.
      resolveDisplay: async () => ({ bounds: { x: 100, y: 50, width: 2, height: 1.5 }, scaleFactor: 2 }),
    });
    const full = await client.captureScreen();
    assert.deepEqual(full.frame.logicalBounds, { x: 100, y: 50, width: 2, height: 1.5 });
    assert.equal(full.frame.scaleFactor, 2);

    const crop = await client.captureScreen({ region: { x: 100.5, y: 50, width: 1, height: 1 } });
    assert.equal(crop.frame.mode, "region");
    assert.deepEqual(crop.frame.logicalBounds, { x: 100.5, y: 50, width: 1, height: 1 });
    const png = decodePng(crop.bytes);
    assert.deepEqual([png.width, png.height], [2, 2]);
    assert.deepEqual(png.pixel(0, 0), [...base(1, 0), 255]);
    assert.deepEqual(png.pixel(1, 1), [...base(2, 1), 255]);
    await assert.rejects(client.captureScreen({ region: { x: 900, y: 900, width: 5, height: 5 } }), /outside the Screen Sharing display/);
    assert.equal(client.connected, true, "a bad region must not tear down the session");
    assert.equal(server.sessions.length, 1);

    const s = server.sessions[0];
    await client.click(101, 50.5);
    assert.deepEqual(await server.waitForEvents(s, 3), [
      { type: "pointer", mask: 0, x: 2, y: 1 },
      { type: "pointer", mask: 1, x: 2, y: 1 },
      { type: "pointer", mask: 0, x: 2, y: 1 },
    ]);
  });
});

describe("Screen Sharing pointer & keyboard input", () => {
  it("sends click, double-click, right-click, drag, and scroll PointerEvents", async (t) => {
    const server = await startServer(t, { securityTypes: [2], expectPassword: "pw", width: 100, height: 80 });
    const client = makeClient(t, vncConfig(server.port, { password: "pw" }));
    await client.click(10, 20);
    const s = server.sessions[0];
    const p = (mask: number, x: number, y: number) => ({ type: "pointer", mask, x, y });
    assert.deepEqual(await server.waitForEvents(s, 3), [p(0, 10, 20), p(1, 10, 20), p(0, 10, 20)]);

    await client.click(30, 40, { count: 2 });
    assert.deepEqual(await server.waitForEvents(s, 5), [p(0, 30, 40), p(1, 30, 40), p(0, 30, 40), p(1, 30, 40), p(0, 30, 40)]);

    await client.click(5, 6, { button: "right" });
    assert.deepEqual(await server.waitForEvents(s, 3), [p(0, 5, 6), p(4, 5, 6), p(0, 5, 6)]);

    await client.drag(0, 0, 20, 10, { steps: 2 });
    assert.deepEqual(await server.waitForEvents(s, 5), [p(0, 0, 0), p(1, 0, 0), p(1, 10, 5), p(1, 20, 10), p(0, 20, 10)]);

    await client.scroll(50, 60, "down", 2);
    assert.deepEqual(await server.waitForEvents(s, 5), [p(0, 50, 60), p(16, 50, 60), p(0, 50, 60), p(16, 50, 60), p(0, 50, 60)]);
    await client.scroll(undefined, undefined, "up", 1);
    assert.deepEqual(await server.waitForEvents(s, 3), [p(0, 50, 60), p(8, 50, 60), p(0, 50, 60)]);

    // Clamped into the framebuffer. Apple screensharingd: Command is XK_Alt_L (0xffe9).
    await client.click(5000, -10, { modifiers: ["cmd"] });
    assert.deepEqual(await server.waitForEvents(s, 5), [
      p(0, 99, 0),
      { type: "key", down: true, key: 0xffe9 },
      p(1, 99, 0),
      p(0, 99, 0),
      { type: "key", down: false, key: 0xffe9 },
    ]);
    // ...and Option is XK_Meta_L (0xffe7).
    await client.click(1, 1, { modifiers: ["opt"] });
    const optEvents = await server.waitForEvents(s, 5);
    assert.deepEqual([optEvents[1], optEvents[4]], [{ type: "key", down: true, key: 0xffe7 }, { type: "key", down: false, key: 0xffe7 }]);
  });

  it("vnc.keyMapping='x11' sends standard X11 modifiers (Meta_L = Command, Alt_L = Option)", async (t) => {
    const server = await startServer(t, { securityTypes: [2], expectPassword: "pw", width: 100, height: 80 });
    const client = makeClient(t, vncConfig(server.port, { password: "pw", keyMapping: "x11" }));
    await client.click(1, 2, { modifiers: ["cmd", "alt"] });
    const s = server.sessions[0];
    const events = await server.waitForEvents(s, 7);
    assert.deepEqual(events.filter((e) => e.type === "key"), [
      { type: "key", down: true, key: 0xffe7 },
      { type: "key", down: true, key: 0xffe9 },
      { type: "key", down: false, key: 0xffe9 },
      { type: "key", down: false, key: 0xffe7 },
    ]);
    await client.key(["cmd+c"]);
    assert.deepEqual(await server.waitForEvents(s, 4), [
      { type: "key", down: true, key: 0xffe7 }, { type: "key", down: true, key: 0x63 },
      { type: "key", down: false, key: 0x63 }, { type: "key", down: false, key: 0xffe7 },
    ]);
  });

  it("types shifted password characters and presses cmd+a / return with X11 keysyms", async (t) => {
    const server = await startServer(t, { securityTypes: [2], expectPassword: "pw" });
    const client = makeClient(t, vncConfig(server.port, { password: "pw" }));
    await client.type("P@ss!123");
    const s = server.sessions[0];
    const k = (down: boolean, key: number) => ({ type: "key", down, key });
    const SHIFT = 0xffe1;
    const press = (key: number) => [k(true, key), k(false, key)];
    const shifted = (key: number) => [k(true, SHIFT), ...press(key), k(false, SHIFT)];
    const expected = [
      ...shifted(0x50), ...shifted(0x40), ...press(0x73), ...press(0x73), ...shifted(0x21), ...press(0x31), ...press(0x32), ...press(0x33),
    ];
    assert.deepEqual(await server.waitForEvents(s, expected.length), expected);

    await client.key(["cmd+a", "return"]);
    // Apple screensharingd: Command = XK_Alt_L (0xffe9).
    assert.deepEqual(await server.waitForEvents(s, 6), [k(true, 0xffe9), k(true, 0x61), k(false, 0x61), k(false, 0xffe9), ...press(0xff0d)]);

    await client.type("a\r\nb\t");
    assert.deepEqual(await server.waitForEvents(s, 6), [...press(0x61), ...press(0xff0d), ...press(0x62), ...press(0xff09)]);
  });

  it("maps modifiers per server convention: apple (default) vs x11", () => {
    const CMD_APPLE = KEYSYM.Alt_L; // 0xffe9: Command on Apple screensharingd
    const OPT_APPLE = KEYSYM.Meta_L; // 0xffe7: Option on Apple screensharingd
    assert.equal(CMD_APPLE, 0xffe9);
    assert.equal(OPT_APPLE, 0xffe7);
    for (const name of ["cmd", "command", "super", "CMD"]) {
      assert.equal(modifierKeysym(name), CMD_APPLE, name);
      assert.equal(modifierKeysym(name, "apple"), CMD_APPLE, name);
      assert.equal(modifierKeysym(name, "x11"), KEYSYM.Meta_L, name);
    }
    for (const name of ["alt", "opt", "option"]) {
      assert.equal(modifierKeysym(name), OPT_APPLE, name);
      assert.equal(modifierKeysym(name, "x11"), KEYSYM.Alt_L, name);
    }
    assert.equal(modifierKeysym("meta"), OPT_APPLE);
    assert.equal(modifierKeysym("meta", "x11"), KEYSYM.Meta_L);
    assert.equal(modifierKeysym("ctrl", "x11"), modifierKeysym("ctrl"));
    assert.equal(modifierKeysym("toString"), undefined, "no prototype lookups");
    assert.deepEqual(parseChord("cmd+shift+4", "x11"), { modifiers: [0xffe7, 0xffe1], key: 0x34 });
    assert.deepEqual(parseChord("ctrl+opt+Delete", "x11"), { modifiers: [0xffe3, 0xffe9], key: 0xffff });
    assert.deepEqual(parseChord("cmd+option", "apple"), { modifiers: [0xffe9, 0xffe7] });
    assert.throws(() => parseChord("constructor"), /Unknown key/);
  });

  it("parses the complete chord vocabulary", () => {
    assert.deepEqual(parseChord("cmd+shift+4"), { modifiers: [0xffe9, 0xffe1], key: 0x34 });
    assert.deepEqual(parseChord("ctrl+opt+Delete"), { modifiers: [0xffe3, 0xffe7], key: 0xffff });
    assert.deepEqual(parseChord("alt+tab"), { modifiers: [0xffe7], key: 0xff09 });
    assert.deepEqual(parseChord("Escape"), { modifiers: [], key: 0xff1b });
    assert.deepEqual(parseChord("backspace"), { modifiers: [], key: 0xff08 });
    assert.deepEqual(parseChord("cmd++"), { modifiers: [0xffe9, 0xffe1], key: 0x2b });
    assert.deepEqual(parseChord("cmd+A"), { modifiers: [0xffe9], key: 0x61 });
    assert.deepEqual(parseChord("shift+?"), { modifiers: [0xffe1], key: 0x3f });
    assert.deepEqual(["left", "up", "right", "down"].map((d) => parseChord(d).key), [0xff51, 0xff52, 0xff53, 0xff54]);
    assert.deepEqual(["home", "end", "page_up", "PageDown"].map((d) => parseChord(d).key), [0xff50, 0xff57, 0xff55, 0xff56]);
    assert.deepEqual(["F1", "f12"].map((d) => parseChord(d).key), [0xffbe, 0xffc9]);
    assert.deepEqual(parseChord("shift"), { modifiers: [0xffe1] });
    assert.throws(() => parseChord("hyper+x"), /Unknown modifier/);
    assert.throws(() => parseChord("cmd+nosuchkey"), /Unknown key/);
  });
});

describe("Screen Sharing security & lifecycle", () => {
  it("refuses non-loopback hosts unless allowRemoteHost is true", async (t) => {
    assert.deepEqual(["127.0.0.1", "::1", "[::1]", "localhost", "LOCALHOST"].map(isLoopbackHost), [true, true, true, true, true]);
    assert.deepEqual(["10.0.0.5", "127.0.0.2", "::ffff:127.0.0.1", "mac.local", "0.0.0.0"].map(isLoopbackHost), [false, false, false, false, false]);

    const remote = makeClient(t, vncConfig(5900, { host: "10.255.255.1", password: "pw" }));
    await assert.rejects(remote.captureScreen(), (err: unknown) => err instanceof PeekabooError && err.code === "VNC_HOST_REJECTED");

    const server = await startServer(t, { securityTypes: [2], expectPassword: "pw", onUpdateRequest: rawResponder(solid([1, 1, 1])) });
    const mapped = vncConfig(server.port, { host: "::ffff:127.0.0.1", password: "pw" });
    await assert.rejects(makeClient(t, mapped).captureScreen(), /VNC_HOST_REJECTED|Refusing Screen Sharing host/);
    // Probe IPv4-mapped IPv6 connectivity against a throwaway listener (never the mock under test), so the skip
    // decision does not depend on parsing error text and a real client failure still fails the test.
    if (!(await canConnectMappedLoopback())) {
      t.diagnostic("IPv4-mapped IPv6 sockets unavailable on this host; skipped the allowRemoteHost connect assertion");
      return;
    }
    const allowed = makeClient(t, { ...mapped, allowRemoteHost: true });
    const shot = await allowed.captureScreen();
    assert.equal(shot.frame.source, "vnc");
    assert.equal(server.sessions.length, 1);
  });

  it("refuses symlinked, group/world-accessible, and non-regular passwordFiles", { skip: process.platform === "win32" }, async (t) => {
    const dir = await mkdtemp(path.join(os.tmpdir(), "ooda-vnc-pwfile-"));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const good = path.join(dir, "good");
    await writeFile(good, "s3cret\n");
    await chmod(good, 0o600);
    assert.equal(readPasswordFile(good), "s3cret");

    const link = path.join(dir, "link");
    await symlink(good, link);
    const worldWritable = path.join(dir, "world");
    await writeFile(worldWritable, "s3cret");
    await chmod(worldWritable, 0o666);
    const groupReadable = path.join(dir, "group");
    await writeFile(groupReadable, "s3cret");
    await chmod(groupReadable, 0o640);

    const insecure = (problem: RegExp) => (err: unknown) =>
      err instanceof PeekabooError && err.code === "VNC_PASSWORD_FILE_INSECURE" && problem.test(err.message) && !err.message.includes("s3cret");
    assert.throws(() => readPasswordFile(link), insecure(/symlink/));
    assert.throws(() => readPasswordFile(worldWritable), insecure(/group\/other/));
    assert.throws(() => readPasswordFile(groupReadable), insecure(/group\/other/));
    assert.throws(() => readPasswordFile(dir), insecure(/regular file/));
    assert.throws(() => readPasswordFile(path.join(dir, "missing")), insecure(/cannot stat/));

    // The client refuses before ever connecting.
    const client = makeClient(t, vncConfig(1, { passwordFile: link }));
    await assert.rejects(client.captureScreen(), insecure(/symlink/));
  });

  it("never leaks the password in auth-failure errors, even when the server echoes it", async (t) => {
    const secret = "Tr0ub4dor&3-horse";
    const server = await startServer(t, {
      expectUsername: "admin",
      expectPassword: secret,
      failReason: `Authentication failed for password ${secret}`,
    });
    const client = makeClient(t, vncConfig(server.port, { username: "admin" }), { env: { MACOS_VNC_PASSWORD: secret } });
    const err = await client.captureScreen().then(() => undefined, (e: unknown) => e);
    assert.ok(err instanceof PeekabooError);
    assert.equal(err.code, "VNC_AUTH_FAILED");
    assert.match(err.message, /Authentication failed for password \[redacted\]/);
    for (const text of [err.message, String(err.stack), JSON.stringify(err), String(err.cause ?? "")]) {
      assert.ok(!text.includes(secret), "password leaked");
    }
    assert.equal(server.sessions[0].password, secret, "server did receive the real password");
    assert.equal(client.connected, false);
  });

  it("times out and aborts cleanly, closing the socket", async (t) => {
    const server = await startServer(t, { silent: true });
    const timed = makeClient(t, vncConfig(server.port, { password: "pw", timeoutMs: 150 }));
    const started = Date.now();
    await assert.rejects(timed.captureScreen(), (err: unknown) => err instanceof PeekabooError && err.code === "VNC_TIMEOUT");
    assert.ok(Date.now() - started < 2_000);
    await server.sessions[0].closed;

    const aborting = makeClient(t, vncConfig(server.port, { password: "pw", timeoutMs: 0 }));
    const ac = new AbortController();
    setTimeout(() => ac.abort(new Error("operator cancelled")), 50);
    await assert.rejects(aborting.click(1, 1, {}, ac.signal), /operator cancelled/);
    await server.sessions[1].closed;
    assert.equal(aborting.connected, false);

    const pre = new AbortController();
    pre.abort(new Error("already aborted"));
    await assert.rejects(aborting.captureScreen({}, pre.signal), /already aborted/);
    assert.equal(server.sessions.length, 2, "no connection attempted for a pre-aborted signal");
  });

  it("disconnects after idleDisconnectMs, reconnects lazily, and dispose() closes the session", async (t) => {
    const server = await startServer(t, { securityTypes: [2], expectPassword: "pw", onUpdateRequest: rawResponder(solid([7, 8, 9])) });
    const client = makeClient(t, vncConfig(server.port, { password: "pw", idleDisconnectMs: 60 }));
    await client.captureScreen();
    assert.equal(client.connected, true);
    await server.sessions[0].closed;
    assert.equal(client.connected, false);
    await client.captureScreen();
    assert.equal(server.sessions.length, 2);
    await client.dispose();
    await server.sessions[1].closed;
    assert.equal(client.connected, false);
  });

  it("serializes concurrent operations on one session", async (t) => {
    const server = await startServer(t, { securityTypes: [2], expectPassword: "pw", onUpdateRequest: rawResponder(base) });
    const client = makeClient(t, vncConfig(server.port, { password: "pw" }));
    const [a, , b] = await Promise.all([client.captureScreen(), client.click(1, 1), client.captureScreen()]);
    assert.equal(server.sessions.length, 1);
    assert.deepEqual(decodePng(a.bytes).pixel(3, 2), decodePng(b.bytes).pixel(3, 2));
  });
});

describe("PeekabooDriver Screen Sharing routing", () => {
  function driverConfig(port: number, vnc: Record<string, unknown>, extra: Record<string, unknown> = {}) {
    return resolveMacosConfig({
      peekabooPath: path.join(os.tmpdir(), "ooda-no-such-peekaboo"),
      remoteMode: "bridge",
      screenshotFormat: "png",
      screenshotMaxDim: 0,
      commandTimeoutMs: 5_000,
      ...extra,
      vnc: { enabled: true, port, password: "pw", auth: "vnc", idleDisconnectMs: 0, ...vnc },
    });
  }

  it("routes capture and input through VNC in mode=always and supports pasteViaType + dispose", async (t) => {
    const server = await startServer(t, { securityTypes: [2], expectPassword: "pw", width: 8, height: 6, onUpdateRequest: rawResponder(base) });
    const driver = new PeekabooDriver(driverConfig(server.port, { mode: "always" }));
    t.after(() => driver.dispose());
    assert.ok(driver.vnc);
    const shot = await driver.captureFrame({ mode: "frontmost" });
    assert.equal(shot.frame.source, "vnc");
    assert.deepEqual([shot.frame.imageWidth, shot.frame.imageHeight], [8, 6]);

    await driver.clickGlobal({ x: 3, y: 4, button: "left", count: 1 });
    // Typed paste only when explicitly routed over Screen Sharing (protected prompt / via:'vnc'); a plain paste in
    // mode "always" keeps the clipboard path (not exercised here so the test never touches the real clipboard).
    await driver.pasteText("Ab", undefined, { via: "vnc" });
    const s = server.sessions[0];
    const events = await server.waitForEvents(s, 3 + 6);
    assert.deepEqual(events.slice(0, 3).map((e) => e.type === "pointer" && [e.mask, e.x, e.y]), [[0, 3, 4], [1, 3, 4], [0, 3, 4]]);
    assert.deepEqual(events.slice(3).map((e) => e.type === "key" && [e.down, e.key]), [
      [true, 0xffe1], [true, 0x41], [false, 0x41], [false, 0xffe1], [true, 0x62], [false, 0x62],
    ]);
    await driver.dispose();
    await s.closed;
  });

  it("explicit via='vnc' throws VNC_DISABLED when the transport is not enabled", async () => {
    const driver = new PeekabooDriver(resolveMacosConfig({}));
    assert.equal(driver.vnc, undefined);
    await assert.rejects(driver.clickGlobal({ x: 1, y: 1, via: "vnc" }), (err: unknown) =>
      err instanceof PeekabooError && err.code === "VNC_DISABLED" && err.mutationDispatched === false);
    await driver.dispose();
  });

  it("falls back to VNC for offscreen/unshareable windows in mode=fallback", async (t) => {
    const dir = await mkdtemp(path.join(os.tmpdir(), "ooda-pb-vnc-"));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const stub = path.join(dir, "peekaboo");
    await writeFile(stub, `#!/usr/bin/env node
const args = process.argv.slice(2);
if (args[0] === "window" && args[1] === "list") {
  console.log(JSON.stringify({ success: true, data: { windows: [{ window_id: 7, layer: 0, is_on_screen: false, bounds: { x: 0, y: 900, width: 400, height: 300 } }] } }));
} else {
  console.error("unexpected: " + args.join(" "));
  process.exit(1);
}
`, { mode: 0o755 });
    const server = await startServer(t, { securityTypes: [2], expectPassword: "pw", onUpdateRequest: rawResponder(base) });
    const driver = new PeekabooDriver({ ...driverConfig(server.port, { mode: "fallback" }), peekabooPath: stub });
    t.after(() => driver.dispose());
    const shot = await driver.captureFrame({ app: "SecurityAgent" });
    assert.equal(shot.frame.source, "vnc");
    assert.equal(shot.frame.mode, "screen");
    // Peekaboo itself is still preferred when the caller opts out.
    await assert.rejects(driver.captureFrame({ app: "SecurityAgent", via: "peekaboo" }));
  });

  it("converts VNC PNG to JPEG and downscales with sips on macOS", { skip: process.platform !== "darwin" }, async (t) => {
    const server = await startServer(t, { securityTypes: [2], expectPassword: "pw", width: 64, height: 48, onUpdateRequest: rawResponder(base) });
    const driver = new PeekabooDriver(driverConfig(server.port, { mode: "always" }, { screenshotFormat: "jpg", screenshotMaxDim: 32 }));
    t.after(() => driver.dispose());
    const shot = await driver.captureFrame({});
    assert.equal(shot.mimeType, "image/jpeg");
    assert.deepEqual([shot.bytes[0], shot.bytes[1]], [0xff, 0xd8]);
    assert.deepEqual([shot.frame.imageWidth, shot.frame.imageHeight], [32, 24]);
    assert.deepEqual(shot.frame.logicalBounds, { x: 0, y: 0, width: 64, height: 48 });
  });

  it("returns a compressed lossless VNC frame when sips fails", { skip: process.platform !== "darwin" }, async (t) => {
    const width = 64;
    const height = 48;
    const rgb: RGB = [44, 55, 66];
    const server = await startServer(t, { securityTypes: [2], expectPassword: "pw", width, height, onUpdateRequest: rawResponder(solid(rgb)) });
    // sips reports its input and output paths on stdout, exceeding the auxiliary subprocess budget.
    const driver = new PeekabooDriver(driverConfig(server.port, { mode: "always" }, {
      screenshotFormat: "jpg", screenshotMaxDim: 32, maxBufferBytes: 1,
    }));
    t.after(() => driver.dispose());
    const shot = await driver.captureFrame({});
    assert.equal(shot.mimeType, "image/png");
    assert.deepEqual([shot.frame.imageWidth, shot.frame.imageHeight], [width, height]);
    assert.deepEqual(shot.frame.logicalBounds, { x: 0, y: 0, width, height });
    assert.ok(shot.bytes.length < width * height, "returned PNG must be compressed");
    const png = decodePng(shot.bytes);
    assert.deepEqual([png.width, png.height], [width, height]);
    for (let y = 0; y < height; y++) for (let x = 0; x < width; x++) assert.deepEqual(png.pixel(x, y), [...rgb, 255]);
  });
});

describe("Screen Sharing refresh completeness, zlib robustness & multi-monitor mapping", () => {
  const top = (rgb: RGB) => bgrx(region(solid(rgb), 0, 0, 4, 2));
  const bottom = (rgb: RGB) => bgrx(region(solid(rgb), 0, 2, 4, 2));
  const assertSolid = (png: ReturnType<typeof decodePng>, rows: [number, number], rgb: RGB) => {
    for (let y = rows[0]; y < rows[1]; y += 1) for (let x = 0; x < 4; x += 1) assert.deepEqual(png.pixel(x, y), [...rgb, 255], `pixel ${x},${y}`);
  };

  it("combines a full refresh split across two FramebufferUpdate messages without lagging the next capture", async (t) => {
    const colors: Array<[RGB, RGB]> = [[[200, 10, 10], [10, 200, 10]], [[10, 10, 200], [250, 250, 0]]];
    const server = await startServer(t, {
      securityTypes: [2],
      expectPassword: "pw",
      width: 4,
      height: 4,
      onUpdateRequest(_s, n, sock) {
        const [a, b] = colors[Math.min(n, colors.length) - 1];
        // A zero-rect update (ignored), then the top half now and the bottom half in a separate message later.
        sock.write(fbUpdate([]));
        sock.write(fbUpdate([Buffer.concat([rectHeader(0, 0, 4, 2, 0), top(a)])]));
        setTimeout(() => sock.write(fbUpdate([Buffer.concat([rectHeader(0, 2, 4, 2, 0), bottom(b)])])), 40);
      },
    });
    const client = makeClient(t, vncConfig(server.port, { password: "pw" }));
    const first = decodePng((await client.captureScreen()).bytes);
    assertSolid(first, [0, 2], colors[0][0]);
    assertSolid(first, [2, 4], colors[0][1]);
    // The second capture must show the second refresh in full, not the first refresh's late bottom half.
    const second = decodePng((await client.captureScreen()).bytes);
    assertSolid(second, [0, 2], colors[1][0]);
    assertSolid(second, [2, 4], colors[1][1]);
    assert.deepEqual(server.sessions[0].requests.map((r) => [r.incremental, r.x, r.y, r.w, r.h]), [[0, 0, 0, 4, 4], [0, 0, 0, 4, 4]]);
  });

  it("re-requests only the still-uncovered area when the server stops short of a full refresh", async (t) => {
    const server = await startServer(t, {
      securityTypes: [2],
      expectPassword: "pw",
      width: 4,
      height: 4,
      onUpdateRequest(s, _n, sock) {
        const req = s.requests.at(-1)!;
        if (req.h === 4) sock.write(fbUpdate([Buffer.concat([rectHeader(0, 0, 4, 2, 0), top([1, 2, 3])])]));
        else sock.write(fbUpdate([Buffer.concat([rectHeader(req.x, req.y, req.w, req.h, 0), bottom([4, 5, 6])])]));
      },
    });
    const client = makeClient(t, vncConfig(server.port, { password: "pw" }));
    const png = decodePng((await client.captureScreen()).bytes);
    assertSolid(png, [0, 2], [1, 2, 3]);
    assertSolid(png, [2, 4], [4, 5, 6]);
    assert.deepEqual(server.sessions[0].requests.map((r) => [r.incremental, r.x, r.y, r.w, r.h]), [[0, 0, 0, 4, 4], [0, 0, 2, 4, 2]]);
  });

  it("fails cleanly (no uncaught Z_DATA_ERROR) on valid zlib data followed by trailing garbage, then reconnects", async (t) => {
    const uncaught: unknown[] = [];
    const onUncaught = (err: unknown) => uncaught.push(err);
    process.on("uncaughtException", onUncaught);
    t.after(() => process.off("uncaughtException", onUncaught));
    const server = await startServer(t, {
      securityTypes: [2],
      expectPassword: "pw",
      async onUpdateRequest(s, _n, sock) {
        const pixels = bgrx(region(base, 0, 0, 4, 3));
        if (server.sessions.indexOf(s) === 0) {
          const valid = await deflateChunk(s.deflate, pixels);
          // 0xff after a sync flush = BFINAL + reserved block type 3 => Z_DATA_ERROR once zlib reaches it.
          const data = Buffer.concat([valid, Buffer.alloc(16, 0xff)]);
          sock.write(fbUpdate([Buffer.concat([rectHeader(0, 0, 4, 3, 6), u32(data.length), data])]));
        } else {
          sock.write(fbUpdate([await zlibRect(s, 0, 0, 4, 3, pixels)]));
        }
      },
    });
    const client = makeClient(t, vncConfig(server.port, { password: "pw" }));
    await assert.rejects(client.captureScreen(), (err: unknown) =>
      err instanceof PeekabooError && err.code === "VNC_PROTOCOL_ERROR" && /zlib/.test(err.message));
    await delay(50); // Let any late zlib 'error' event fire.
    assert.deepEqual(uncaught, []);
    assert.equal(client.connected, false);
    await server.sessions[0].closed;
    const png = decodePng((await client.captureScreen()).bytes);
    assert.deepEqual(png.pixel(3, 2), [...base(3, 2), 255]);
    assert.equal(server.sessions.length, 2);
  });

  it("caches the display mapping only after resolveDisplay succeeds (no sticky identity fallback)", async (t) => {
    const server = await startServer(t, { securityTypes: [2], expectPassword: "pw", onUpdateRequest: rawResponder(base) });
    let calls = 0;
    const client = makeClient(t, vncConfig(server.port, { password: "pw" }), {
      resolveDisplay: async () => {
        calls += 1;
        if (calls === 1) throw new Error("screen list transiently failed");
        return { bounds: { x: 100, y: 50, width: 2, height: 1.5 } };
      },
    });
    assert.deepEqual((await client.captureScreen()).frame.logicalBounds, { x: 0, y: 0, width: 4, height: 3 });
    assert.deepEqual((await client.captureScreen()).frame.logicalBounds, { x: 100, y: 50, width: 2, height: 1.5 });
    await client.captureScreen();
    assert.equal(calls, 2, "a successful mapping is cached for the session");
  });

  it("maps a multi-monitor framebuffer onto the union of ALL displays (negative origins included)", async (t) => {
    assert.deepEqual(unionDisplayBounds([
      { index: 0, isPrimary: true, scaleFactor: 2, bounds: { x: 0, y: 0, width: 1512, height: 982 } },
      { index: 1, isPrimary: false, scaleFactor: 1, bounds: { x: -1920, y: -98, width: 1920, height: 1080 } },
    ]), { bounds: { x: -1920, y: -98, width: 3432, height: 1080 }, scaleFactor: 2 });
    assert.equal(unionDisplayBounds([]), undefined);

    const dir = await mkdtemp(path.join(os.tmpdir(), "ooda-pb-screens-"));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const stub = path.join(dir, "peekaboo");
    // Primary 4x3 at the origin plus a 4x3 display to its LEFT: the shared framebuffer (16x6 px) is their 8x3 union @2x.
    await writeFile(stub, `#!/usr/bin/env node
const args = process.argv.slice(2);
if (args[0] === "screen" && args[1] === "list") {
  console.log(JSON.stringify({ success: true, data: { screens: [
    { index: 0, isPrimary: true, scaleFactor: 2, bounds: { x: 0, y: 0, width: 4, height: 3 } },
    { index: 1, isPrimary: false, scaleFactor: 2, bounds: { x: -4, y: 0, width: 4, height: 3 } },
  ] } }));
} else {
  console.error("unexpected: " + args.join(" "));
  process.exit(1);
}
`, { mode: 0o755 });
    const server = await startServer(t, { securityTypes: [2], expectPassword: "pw", width: 16, height: 6, onUpdateRequest: rawResponder(base) });
    const driver = new PeekabooDriver(resolveMacosConfig({
      peekabooPath: stub,
      remoteMode: "bridge",
      screenshotFormat: "png",
      screenshotMaxDim: 0,
      vnc: { enabled: true, mode: "always", port: server.port, password: "pw", auth: "vnc", idleDisconnectMs: 0 },
    }));
    t.after(() => driver.dispose());
    const shot = await driver.captureFrame({});
    assert.deepEqual(shot.frame.logicalBounds, { x: -4, y: 0, width: 8, height: 3 });
    assert.equal(shot.frame.scaleFactor, 2);
    // A point on the LEFT (secondary) display lands in the left half of the framebuffer.
    await driver.clickGlobal({ x: -3, y: 1 });
    const events = await server.waitForEvents(server.sessions[0], 3);
    assert.deepEqual(events[0], { type: "pointer", mask: 0, x: 2, y: 2 });
  });
});

describe("Screen Sharing hardening: wire caps, dispose latch, unref, dispatch accounting", () => {
  const quick = async (promise: Promise<unknown>, code: string, pattern: RegExp) => {
    const started = Date.now();
    await assert.rejects(promise, (err: unknown) => err instanceof PeekabooError && err.code === code && pattern.test(err.message));
    assert.ok(Date.now() - started < 2_000, "rejected promptly, without buffering the claimed payload");
  };

  it("caps server-supplied lengths: desktop name, framebuffer size, ServerCutText, Zlib rectangles", async (t) => {
    const name = await startServer(t, { securityTypes: [2], expectPassword: "pw", desktopNameLength: MAX_REASON_BYTES + 1 });
    await quick(makeClient(t, vncConfig(name.port, { password: "pw" })).captureScreen(), "VNC_PROTOCOL_ERROR", /desktop name length/);

    const huge = await startServer(t, { securityTypes: [2], expectPassword: "pw", width: MAX_FB_DIMENSION + 1, height: 2 });
    await quick(makeClient(t, vncConfig(huge.port, { password: "pw" })).captureScreen(), "VNC_PROTOCOL_ERROR", /framebuffer size/);

    const cut = await startServer(t, {
      securityTypes: [2],
      expectPassword: "pw",
      onUpdateRequest: (_s, _n, sock) => { sock.write(Buffer.concat([Buffer.from([3, 0, 0, 0]), u32(MAX_CUT_TEXT_BYTES + 1)])); },
    });
    await quick(makeClient(t, vncConfig(cut.port, { password: "pw" })).captureScreen(), "VNC_PROTOCOL_ERROR", /ServerCutText length/);

    const zl = await startServer(t, {
      securityTypes: [2],
      expectPassword: "pw",
      onUpdateRequest: (_s, _n, sock) => { sock.write(fbUpdate([Buffer.concat([rectHeader(0, 0, 4, 3, 6), u32(0xffff_fff0)])])); },
    });
    await quick(makeClient(t, vncConfig(zl.port, { password: "pw" })).captureScreen(), "VNC_PROTOCOL_ERROR", /compressed bytes/);
  });

  it("dispose() latches: queued and later operations reject with VNC_DISPOSED and never reconnect", async (t) => {
    const server = await startServer(t, { securityTypes: [2], expectPassword: "pw", onUpdateRequest: rawResponder(base) });
    const client = makeClient(t, vncConfig(server.port, { password: "pw" }));
    await client.captureScreen();
    const queued = [client.captureScreen(), client.click(1, 1)];
    await client.dispose();
    for (const p of [...queued, client.captureScreen(), client.key(["Return"])]) {
      await assert.rejects(p, (err: unknown) => err instanceof PeekabooError && err.code === "VNC_DISPOSED");
    }
    assert.equal(client.isDisposed, true);
    await server.sessions[0].closed;
    await delay(30);
    assert.equal(server.sessions.length, 1, "no reconnect after dispose");

    // The driver swaps in a fresh client so the transport works again after a service stop/start.
    const driver = new PeekabooDriver(resolveMacosConfig({
      remoteMode: "bridge",
      screenshotFormat: "png",
      screenshotMaxDim: 0,
      vnc: { enabled: true, mode: "always", port: server.port, password: "pw", auth: "vnc", idleDisconnectMs: 0 },
    }));
    t.after(() => driver.dispose());
    const before = driver.vnc!;
    await driver.dispose();
    assert.equal(before.isDisposed, true);
    assert.notEqual(driver.vnc, before);
    assert.equal(driver.vnc!.isDisposed, false);
  });

  it("an idle session (idle timer + socket) never keeps the process alive", async (t) => {
    const server = await startServer(t, { securityTypes: [2], expectPassword: "pw", onUpdateRequest: rawResponder(base) });
    const src = (file: string) => new URL(`../src/${file}`, import.meta.url).href;
    const code = `
      import { resolveVncConfig } from ${JSON.stringify(src("config.ts"))};
      import { VncClient } from ${JSON.stringify(src("vnc.ts"))};
      const client = new VncClient(resolveVncConfig({ enabled: true, port: ${server.port}, password: "pw", auth: "vnc", idleDisconnectMs: 600000 }));
      const shot = await client.captureScreen();
      console.log("captured " + shot.frame.imageWidth + "x" + shot.frame.imageHeight + " connected=" + client.connected);
    `;
    const child = spawn(process.execPath, ["--no-warnings", "--input-type=module", "-e", code], { stdio: ["ignore", "pipe", "pipe"] });
    let out = "";
    let err = "";
    child.stdout.on("data", (c: Buffer) => { out += c; });
    child.stderr.on("data", (c: Buffer) => { err += c; });
    const killer = setTimeout(() => child.kill("SIGKILL"), 10_000);
    const [exitCode, sig] = await new Promise<[number | null, NodeJS.Signals | null]>((resolve) => child.once("close", (c, s) => resolve([c, s])));
    clearTimeout(killer);
    assert.equal(sig, null, `child hung on an idle Screen Sharing session (killed); stderr: ${err}`);
    assert.equal(exitCode, 0, err);
    assert.match(out, /captured 4x3 connected=true/);
  });

  it("reports mutationDispatched/retrySafe accurately when an input op times out or is aborted", async (t) => {
    const server = await startServer(t, { securityTypes: [2], expectPassword: "pw", width: 100, height: 80 });
    const client = makeClient(t, vncConfig(server.port, { password: "pw", timeoutMs: 250 }));
    await client.click(1, 1);
    await assert.rejects(client.drag(0, 0, 50, 50, { durationMs: 5_000 }), (err: unknown) =>
      err instanceof PeekabooError && err.code === "VNC_TIMEOUT" && err.mutationDispatched === true && err.retrySafe === false);

    const ac = new AbortController();
    setTimeout(() => ac.abort(new Error("operator stop")), 100);
    const loose = makeClient(t, vncConfig(server.port, { password: "pw", timeoutMs: 0 }));
    await assert.rejects(loose.drag(0, 0, 50, 50, { durationMs: 5_000 }, ac.signal), (err: unknown) =>
      err instanceof PeekabooError && err.code === "VNC_ABORTED" && /operator stop/.test(err.message) && err.mutationDispatched === true && err.retrySafe === false);

    // Nothing sent yet (server never answers the handshake): an abort stays retry-safe.
    const silent = await startServer(t, { silent: true });
    const pending = makeClient(t, vncConfig(silent.port, { password: "pw", timeoutMs: 150 }));
    await assert.rejects(pending.click(1, 1), (err: unknown) =>
      err instanceof PeekabooError && err.code === "VNC_TIMEOUT" && err.mutationDispatched === false && err.retrySafe === true);
  });

  it("drag() defaults to a 150ms motion when durationMs is omitted", async (t) => {
    const server = await startServer(t, { securityTypes: [2], expectPassword: "pw", width: 100, height: 80 });
    const client = makeClient(t, vncConfig(server.port, { password: "pw" }));
    await client.click(1, 1);
    const started = performance.now();
    await client.drag(0, 0, 10, 10);
    assert.ok(performance.now() - started >= 140, "drag paced over ~150ms");
    const started0 = performance.now();
    await client.drag(0, 0, 10, 10, { durationMs: 0 });
    assert.ok(performance.now() - started0 < 140, "explicit 0 keeps an instant drag");
  });
});
