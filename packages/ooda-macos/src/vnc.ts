/**
 * Zero-dependency Apple Screen Sharing / RFB 3.8 client (RFC 6143) for the opt-in localhost
 * `vnc` transport. Supports Apple ARD auth (security type 30: DH + MD5 + AES-128-ECB) and
 * standard VNC auth (security type 2: DES challenge/response, implemented in pure TS so it
 * works on OpenSSL 3 without the legacy provider).
 *
 * Credentials are never included in errors, logs, or thrown stacks, and credential buffers
 * are zeroed after use.
 */
import { createCipheriv, createHash, randomBytes } from "node:crypto";
import { closeSync, constants as fsConstants, fstatSync, lstatSync, openSync, readFileSync } from "node:fs";
import net from "node:net";
import os from "node:os";
import { promisify } from "node:util";
import zlib from "node:zlib";
import type { MacosVncConfig, VncKeyMapping } from "./config.ts";
import { sleep, startDeadline } from "./deadline.ts";
import type { CapturedScreen, LogicalBounds } from "./driver.ts";
import { PeekabooError } from "./errors.ts";

type ErrorInfo = { retrySafe?: boolean; mutationDispatched?: boolean };

function vncError(message: string, code: string, info: ErrorInfo = {}): PeekabooError {
  return new PeekabooError(message, { code, retrySafe: true, mutationDispatched: false, ...info });
}

function protocolError(message: string): PeekabooError {
  return vncError(`Screen Sharing protocol error: ${message}`, "VNC_PROTOCOL_ERROR", { retrySafe: false });
}

// Caps on server-supplied wire lengths so a hostile/broken server cannot make us buffer unbounded data.
/** Max bytes for server text (failure reasons, desktop name). */
export const MAX_REASON_BYTES = 64 * 1024;
/** Max bytes for a ServerCutText payload (skipped, never stored). */
export const MAX_CUT_TEXT_BYTES = 16 * 1024 * 1024;
/** Max framebuffer width/height accepted from ServerInit or DesktopSize. */
export const MAX_FB_DIMENSION = 16_384;
/** Max compressed bytes for one Zlib rectangle of w x h pixels (2x worst-case expansion plus slack). */
export function maxZlibBytes(w: number, h: number): number {
  return w * h * 4 * 2 + 65_536;
}

/** Grace period for the remainder of a full refresh the server split across several FramebufferUpdate messages. */
const SPLIT_UPDATE_GRACE_MS = 200;
/** Max explicit re-requests for still-uncovered pixels before a refresh is declared broken. */
const MAX_REFRESH_REREQUESTS = 16;
/** Native setTimeout limit; longer idle timers re-arm in chunks. */
const MAX_TIMER_MS = 2_147_483_647;

/** Unref'd (chunked) timer so an idle Screen Sharing session never keeps the process alive on its own. */
function startUnrefTimer(ms: number, onExpire: () => void): () => void {
  const deadline = Date.now() + ms;
  let timer: NodeJS.Timeout;
  const arm = (remaining: number) => {
    timer = setTimeout(() => {
      const left = deadline - Date.now();
      if (left > 0) arm(left);
      else onExpire();
    }, Math.min(MAX_TIMER_MS, Math.max(0, remaining)));
    timer.unref();
  };
  arm(ms);
  return () => clearTimeout(timer);
}

// ---------------------------------------------------------------------------------------------
// Security helpers
// ---------------------------------------------------------------------------------------------

/** Only these literal hosts are considered loopback; everything else needs `allowRemoteHost: true`. */
export function isLoopbackHost(host: string): boolean {
  const h = host.trim().toLowerCase().replace(/^\[(.*)\]$/u, "$1");
  return h === "127.0.0.1" || h === "::1" || h === "localhost";
}

function isLoopbackAddress(address: string | undefined): boolean {
  if (!address) return false;
  const a = address.toLowerCase().replace(/^::ffff:/u, "");
  return a === "::1" || /^127\.\d{1,3}\.\d{1,3}\.\d{1,3}$/u.test(a);
}

function passwordFileError(filePath: string, problem: string): PeekabooError {
  return vncError(`Refusing Screen Sharing passwordFile ${JSON.stringify(filePath)}: ${problem}`, "VNC_PASSWORD_FILE_INSECURE", {
    retrySafe: false,
  });
}

/**
 * Read an owner-only password file. Refuses symlinks, non-regular files, files owned by another
 * user, and any group/other permission bits (`mode & 0o077` must be 0). Strips trailing CR/LF only.
 */
export function readPasswordFile(filePath: string): string {
  let before;
  try {
    before = lstatSync(filePath);
  } catch (err) {
    throw passwordFileError(filePath, `cannot stat (${(err as NodeJS.ErrnoException).code ?? "error"})`);
  }
  if (before.isSymbolicLink()) throw passwordFileError(filePath, "symlinks are not allowed");
  if (!before.isFile()) throw passwordFileError(filePath, "not a regular file");
  if (process.platform !== "win32") {
    const uid = process.getuid?.();
    if (uid !== undefined && before.uid !== uid) throw passwordFileError(filePath, "not owned by the current user");
    if ((before.mode & 0o077) !== 0) {
      throw passwordFileError(filePath, `permissions ${(before.mode & 0o777).toString(8)} allow group/other access (chmod 600)`);
    }
  }
  let fd: number;
  try {
    fd = openSync(filePath, fsConstants.O_RDONLY | (fsConstants.O_NOFOLLOW ?? 0));
  } catch (err) {
    throw passwordFileError(filePath, `cannot open (${(err as NodeJS.ErrnoException).code ?? "error"})`);
  }
  try {
    const opened = fstatSync(fd);
    if (!opened.isFile() || opened.ino !== before.ino || opened.dev !== before.dev) {
      throw passwordFileError(filePath, "file changed while opening");
    }
    return readFileSync(fd, "utf8").replace(/[\r\n]+$/u, "");
  } finally {
    closeSync(fd);
  }
}

export interface VncCredentials {
  username?: string;
  password?: string;
}

function nonEmpty(value: string | undefined): string | undefined {
  return value !== undefined && value.length > 0 ? value : undefined;
}

/** Resolve credentials. Username: explicit > env[usernameEnv] > os.userInfo(). Password: literal > passwordFile > env[passwordEnv]. */
export function resolveVncCredentials(config: MacosVncConfig, env: NodeJS.ProcessEnv = process.env): VncCredentials {
  let username = nonEmpty(config.username) ?? nonEmpty(env[config.usernameEnv]?.trim());
  if (!username) {
    try { username = nonEmpty(os.userInfo().username); } catch { /* No passwd entry (containers). */ }
  }
  const password = nonEmpty(config.password)
    ?? (config.passwordFile ? nonEmpty(readPasswordFile(config.passwordFile)) : undefined)
    ?? nonEmpty(env[config.passwordEnv]);
  return { ...(username ? { username } : {}), ...(password ? { password } : {}) };
}

/** Remove any echo of secret material from server-supplied text before it reaches an error message. */
function redact(text: string, secrets: Array<string | undefined>): string {
  let out = text;
  for (const secret of secrets) {
    if (secret && secret.length >= 1) out = out.split(secret).join("[redacted]");
  }
  return out.replace(/[\u0000-\u001f\u007f]+/gu, " ").trim();
}

// ---------------------------------------------------------------------------------------------
// Pure-TS DES (single block, ECB) for RFB VNC authentication (RFC 6143 §7.2.2)
// ---------------------------------------------------------------------------------------------

const IP = [
  58, 50, 42, 34, 26, 18, 10, 2, 60, 52, 44, 36, 28, 20, 12, 4,
  62, 54, 46, 38, 30, 22, 14, 6, 64, 56, 48, 40, 32, 24, 16, 8,
  57, 49, 41, 33, 25, 17, 9, 1, 59, 51, 43, 35, 27, 19, 11, 3,
  61, 53, 45, 37, 29, 21, 13, 5, 63, 55, 47, 39, 31, 23, 15, 7,
];
const FP = (() => {
  const inv = new Array<number>(64);
  IP.forEach((src, i) => { inv[src - 1] = i + 1; });
  return inv;
})();
const E = Array.from({ length: 48 }, (_, k) => ((4 * Math.floor(k / 6) + (k % 6) - 1 + 32) % 32) + 1);
const P = [16, 7, 20, 21, 29, 12, 28, 17, 1, 15, 23, 26, 5, 18, 31, 10, 2, 8, 24, 14, 32, 27, 3, 9, 19, 13, 30, 6, 22, 11, 4, 25];
const PC1 = [
  57, 49, 41, 33, 25, 17, 9, 1, 58, 50, 42, 34, 26, 18,
  10, 2, 59, 51, 43, 35, 27, 19, 11, 3, 60, 52, 44, 36,
  63, 55, 47, 39, 31, 23, 15, 7, 62, 54, 46, 38, 30, 22,
  14, 6, 61, 53, 45, 37, 29, 21, 13, 5, 28, 20, 12, 4,
];
const PC2 = [
  14, 17, 11, 24, 1, 5, 3, 28, 15, 6, 21, 10, 23, 19, 12, 4,
  26, 8, 16, 7, 27, 20, 13, 2, 41, 52, 31, 37, 47, 55, 30, 40,
  51, 45, 33, 48, 44, 49, 39, 56, 34, 53, 46, 42, 50, 36, 29, 32,
];
const SHIFTS = [1, 1, 2, 2, 2, 2, 2, 2, 1, 2, 2, 2, 2, 2, 2, 1];
const SBOX = [
  [14, 4, 13, 1, 2, 15, 11, 8, 3, 10, 6, 12, 5, 9, 0, 7, 0, 15, 7, 4, 14, 2, 13, 1, 10, 6, 12, 11, 9, 5, 3, 8,
    4, 1, 14, 8, 13, 6, 2, 11, 15, 12, 9, 7, 3, 10, 5, 0, 15, 12, 8, 2, 4, 9, 1, 7, 5, 11, 3, 14, 10, 0, 6, 13],
  [15, 1, 8, 14, 6, 11, 3, 4, 9, 7, 2, 13, 12, 0, 5, 10, 3, 13, 4, 7, 15, 2, 8, 14, 12, 0, 1, 10, 6, 9, 11, 5,
    0, 14, 7, 11, 10, 4, 13, 1, 5, 8, 12, 6, 9, 3, 2, 15, 13, 8, 10, 1, 3, 15, 4, 2, 11, 6, 7, 12, 0, 5, 14, 9],
  [10, 0, 9, 14, 6, 3, 15, 5, 1, 13, 12, 7, 11, 4, 2, 8, 13, 7, 0, 9, 3, 4, 6, 10, 2, 8, 5, 14, 12, 11, 15, 1,
    13, 6, 4, 9, 8, 15, 3, 0, 11, 1, 2, 12, 5, 10, 14, 7, 1, 10, 13, 0, 6, 9, 8, 7, 4, 15, 14, 3, 11, 5, 2, 12],
  [7, 13, 14, 3, 0, 6, 9, 10, 1, 2, 8, 5, 11, 12, 4, 15, 13, 8, 11, 5, 6, 15, 0, 3, 4, 7, 2, 12, 1, 10, 14, 9,
    10, 6, 9, 0, 12, 11, 7, 13, 15, 1, 3, 14, 5, 2, 8, 4, 3, 15, 0, 6, 10, 1, 13, 8, 9, 4, 5, 11, 12, 7, 2, 14],
  [2, 12, 4, 1, 7, 10, 11, 6, 8, 5, 3, 15, 13, 0, 14, 9, 14, 11, 2, 12, 4, 7, 13, 1, 5, 0, 15, 10, 3, 9, 8, 6,
    4, 2, 1, 11, 10, 13, 7, 8, 15, 9, 12, 5, 6, 3, 0, 14, 11, 8, 12, 7, 1, 14, 2, 13, 6, 15, 0, 9, 10, 4, 5, 3],
  [12, 1, 10, 15, 9, 2, 6, 8, 0, 13, 3, 4, 14, 7, 5, 11, 10, 15, 4, 2, 7, 12, 9, 5, 6, 1, 13, 14, 0, 11, 3, 8,
    9, 14, 15, 5, 2, 8, 12, 3, 7, 0, 4, 10, 1, 13, 11, 6, 4, 3, 2, 12, 9, 5, 15, 10, 11, 14, 1, 7, 6, 0, 8, 13],
  [4, 11, 2, 14, 15, 0, 8, 13, 3, 12, 9, 7, 5, 10, 6, 1, 13, 0, 11, 7, 4, 9, 1, 10, 14, 3, 5, 12, 2, 15, 8, 6,
    1, 4, 11, 13, 12, 3, 7, 14, 10, 15, 6, 8, 0, 5, 9, 2, 6, 11, 13, 8, 1, 4, 10, 7, 9, 5, 0, 15, 14, 2, 3, 12],
  [13, 2, 8, 4, 6, 15, 11, 1, 10, 9, 3, 14, 5, 0, 12, 7, 1, 15, 13, 8, 10, 3, 7, 4, 12, 5, 6, 11, 0, 14, 9, 2,
    7, 11, 4, 1, 9, 12, 14, 2, 0, 6, 10, 13, 15, 3, 5, 8, 2, 1, 14, 7, 4, 10, 8, 13, 15, 12, 9, 0, 3, 5, 6, 11],
];

function toBits(bytes: Uint8Array): number[] {
  const bits: number[] = [];
  for (const b of bytes) for (let i = 7; i >= 0; i -= 1) bits.push((b >> i) & 1);
  return bits;
}

function fromBits(bits: number[]): Buffer {
  const out = Buffer.alloc(bits.length / 8);
  bits.forEach((bit, i) => { if (bit) out[i >> 3] |= 0x80 >> (i & 7); });
  return out;
}

const permute = (bits: number[], table: number[]) => table.map((i) => bits[i - 1]);

function desSubkeys(key: Uint8Array): number[][] {
  if (key.length !== 8) throw new Error("DES key must be 8 bytes");
  const k = permute(toBits(key), PC1);
  let c = k.slice(0, 28);
  let d = k.slice(28);
  return SHIFTS.map((s) => {
    c = [...c.slice(s), ...c.slice(0, s)];
    d = [...d.slice(s), ...d.slice(0, s)];
    return permute([...c, ...d], PC2);
  });
}

function desFeistel(r: number[], subkey: number[]): number[] {
  const x = permute(r, E).map((bit, i) => bit ^ subkey[i]);
  const out: number[] = [];
  for (let s = 0; s < 8; s += 1) {
    const b = x.slice(s * 6, s * 6 + 6);
    const v = SBOX[s][((b[0] << 1) | b[5]) * 16 + ((b[1] << 3) | (b[2] << 2) | (b[3] << 1) | b[4])];
    out.push((v >> 3) & 1, (v >> 2) & 1, (v >> 1) & 1, v & 1);
  }
  return permute(out, P);
}

function desBlock(key: Uint8Array, block: Uint8Array, decrypt: boolean): Buffer {
  if (block.length !== 8) throw new Error("DES block must be 8 bytes");
  const subkeys = desSubkeys(key);
  const bits = permute(toBits(block), IP);
  let l = bits.slice(0, 32);
  let r = bits.slice(32);
  for (let round = 0; round < 16; round += 1) {
    const f = desFeistel(r, subkeys[decrypt ? 15 - round : round]);
    [l, r] = [r, l.map((bit, i) => bit ^ f[i])];
  }
  return fromBits(permute([...r, ...l], FP));
}

/** Standard single-block DES-ECB encryption (FIPS 46-3). */
export function desEncryptBlock(key: Uint8Array, block: Uint8Array): Buffer {
  return desBlock(key, block, false);
}

/** Standard single-block DES-ECB decryption (FIPS 46-3). */
export function desDecryptBlock(key: Uint8Array, block: Uint8Array): Buffer {
  return desBlock(key, block, true);
}

function reverseBits(byte: number): number {
  let r = 0;
  for (let i = 0; i < 8; i += 1) r = (r << 1) | ((byte >> i) & 1);
  return r;
}

/** RFB VNC-auth DES key: first 8 password bytes (zero-padded), each byte bit-reversed. */
export function vncAuthKey(password: string): Buffer {
  const raw = Buffer.from(password, "utf8");
  const key = Buffer.alloc(8);
  for (let i = 0; i < 8 && i < raw.length; i += 1) key[i] = reverseBits(raw[i]);
  raw.fill(0);
  return key;
}

/** RFB VNC-auth (type 2) response: DES-ECB encrypt both 8-byte halves of the 16-byte challenge. */
export function vncAuthResponse(password: string, challenge: Uint8Array): Buffer {
  if (challenge.length !== 16) throw protocolError("VNC challenge must be 16 bytes");
  const key = vncAuthKey(password);
  try {
    return Buffer.concat([desEncryptBlock(key, challenge.subarray(0, 8)), desEncryptBlock(key, challenge.subarray(8, 16))]);
  } finally {
    key.fill(0);
  }
}

// ---------------------------------------------------------------------------------------------
// Apple ARD (type 30): Diffie-Hellman + MD5 + AES-128-ECB
// ---------------------------------------------------------------------------------------------

/** Square-and-multiply modular exponentiation over BigInt (avoids OpenSSL 3 rejecting small/legacy DH groups). */
export function modPow(base: bigint, exponent: bigint, modulus: bigint): bigint {
  if (modulus <= 0n) throw new RangeError("modulus must be positive");
  if (modulus === 1n) return 0n;
  let result = 1n;
  let b = base % modulus;
  if (b < 0n) b += modulus;
  let e = exponent;
  while (e > 0n) {
    if (e & 1n) result = (result * b) % modulus;
    e >>= 1n;
    b = (b * b) % modulus;
  }
  return result;
}

export function bufferToBigInt(buf: Uint8Array): bigint {
  return buf.length ? BigInt(`0x${Buffer.from(buf.buffer, buf.byteOffset, buf.byteLength).toString("hex")}`) : 0n;
}

/** Big-endian, left-zero-padded to exactly `length` bytes. */
export function bigIntToBuffer(value: bigint, length: number): Buffer {
  let hex = value.toString(16);
  if (hex.length % 2) hex = `0${hex}`;
  const raw = Buffer.from(hex, "hex");
  if (raw.length > length) throw new RangeError("value does not fit in the requested length");
  const out = Buffer.alloc(length);
  raw.copy(out, length - raw.length);
  return out;
}

const ARD_FIELD_MAX = 63;

/** Build the 128-byte encrypted credential block + client public key for Apple ARD auth. */
export function ardAuthResponse(gen: number, prime: Uint8Array, serverPub: Uint8Array, username: string, password: string): Buffer {
  const keyLen = prime.length;
  if (keyLen < 64 || keyLen > 1024 || serverPub.length !== keyLen) throw protocolError(`invalid ARD key length ${keyLen}`);
  const p = bufferToBigInt(prime);
  const g = BigInt(gen);
  const ys = bufferToBigInt(serverPub);
  if (p < 5n || g < 2n || g >= p - 1n) throw protocolError("invalid ARD Diffie-Hellman parameters");
  if (ys <= 1n || ys >= p - 1n) throw protocolError("invalid ARD server public key");

  const user = Buffer.from(username, "utf8");
  const pass = Buffer.from(password, "utf8");
  const creds = randomBytes(128);
  let sharedBuf: Buffer | undefined;
  let aesKey: Buffer | undefined;
  try {
    if (user.length > ARD_FIELD_MAX || pass.length > ARD_FIELD_MAX) {
      throw vncError(`Apple ARD auth requires username and password of at most ${ARD_FIELD_MAX} UTF-8 bytes each`, "VNC_CREDENTIALS_INVALID", {
        retrySafe: false,
      });
    }
    // Private exponent uniformly in [2, p-2].
    const priv = (bufferToBigInt(randomBytes(keyLen + 8)) % (p - 3n)) + 2n;
    const clientPub = bigIntToBuffer(modPow(g, priv, p), keyLen);
    sharedBuf = bigIntToBuffer(modPow(ys, priv, p), keyLen);
    aesKey = createHash("md5").update(sharedBuf).digest();

    user.copy(creds, 0);
    creds[user.length] = 0;
    pass.copy(creds, 64);
    creds[64 + pass.length] = 0;

    const cipher = createCipheriv("aes-128-ecb", aesKey, null);
    cipher.setAutoPadding(false);
    const encrypted = Buffer.concat([cipher.update(creds), cipher.final()]);
    return Buffer.concat([encrypted, clientPub]);
  } finally {
    creds.fill(0);
    user.fill(0);
    pass.fill(0);
    sharedBuf?.fill(0);
    aesKey?.fill(0);
  }
}

// ---------------------------------------------------------------------------------------------
// PNG encoder (RGBA, zero deps)
// ---------------------------------------------------------------------------------------------

const PNG_SIGNATURE = Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]);

function pngChunk(type: string, data: Buffer): Buffer {
  const head = Buffer.alloc(8);
  head.writeUInt32BE(data.length, 0);
  head.write(type, 4, "latin1");
  const crc = Buffer.alloc(4);
  crc.writeUInt32BE(zlib.crc32(data, zlib.crc32(head.subarray(4))) >>> 0, 0);
  return Buffer.concat([head, data, crc]);
}

const deflateAsync = promisify(zlib.deflate);

/** Encode 8-bit RGBA pixels (row-major, width*height*4 bytes) as a PNG. Compression runs on the libuv threadpool. */
export async function encodePng(rgba: Uint8Array, width: number, height: number, { level = 6 }: { level?: number } = {}): Promise<Buffer> {
  if (width <= 0 || height <= 0 || rgba.length !== width * height * 4) throw new RangeError("invalid RGBA buffer dimensions");
  const stride = width * 4;
  const raw = Buffer.allocUnsafe((stride + 1) * height);
  for (let y = 0; y < height; y += 1) {
    const off = y * (stride + 1);
    raw[off] = 0; // filter: None
    raw.set(rgba.subarray(y * stride, (y + 1) * stride), off + 1);
  }
  const ihdr = Buffer.alloc(13);
  ihdr.writeUInt32BE(width, 0);
  ihdr.writeUInt32BE(height, 4);
  ihdr[8] = 8; // bit depth
  ihdr[9] = 6; // color type RGBA
  const idat = await deflateAsync(raw, { level });
  return Buffer.concat([
    PNG_SIGNATURE,
    pngChunk("IHDR", ihdr),
    pngChunk("IDAT", idat),
    pngChunk("IEND", Buffer.alloc(0)),
  ]);
}

/** Crop a little-endian BGRX (rShift 16, gShift 8, bShift 0) framebuffer into opaque RGBA. */
function cropToRgba(fb: Buffer, fbWidth: number, x0: number, y0: number, w: number, h: number): Buffer {
  const out = Buffer.allocUnsafe(w * h * 4);
  let o = 0;
  for (let y = y0; y < y0 + h; y += 1) {
    let i = (y * fbWidth + x0) * 4;
    for (let x = 0; x < w; x += 1, i += 4, o += 4) {
      out[o] = fb[i + 2];
      out[o + 1] = fb[i + 1];
      out[o + 2] = fb[i];
      out[o + 3] = 255;
    }
  }
  return out;
}

// ---------------------------------------------------------------------------------------------
// X11 keysyms
// ---------------------------------------------------------------------------------------------

export const KEYSYM = {
  BackSpace: 0xff08,
  Tab: 0xff09,
  Return: 0xff0d,
  Escape: 0xff1b,
  Delete: 0xffff,
  Home: 0xff50,
  Left: 0xff51,
  Up: 0xff52,
  Right: 0xff53,
  Down: 0xff54,
  PageUp: 0xff55,
  PageDown: 0xff56,
  End: 0xff57,
  Insert: 0xff63,
  F1: 0xffbe,
  Shift_L: 0xffe1,
  Control_L: 0xffe3,
  CapsLock: 0xffe5,
  Meta_L: 0xffe7,
  Alt_L: 0xffe9,
} as const;

/**
 * Modifier name -> keysym per server convention.
 *
 * Apple's built-in Screen Sharing server (screensharingd) maps XK_Alt_L (0xffe9) to Command and XK_Meta_L (0xffe7)
 * to Option (the convention used by TigerVNC, VNCviewGS, and macOS VNC clients talking to it). Standard X11 servers
 * use the opposite (Meta/Super = Command-like, Alt = Option-like).
 */
const MODIFIER_KEYSYMS: Record<VncKeyMapping, Record<string, number>> = {
  apple: {
    cmd: KEYSYM.Alt_L,
    command: KEYSYM.Alt_L,
    super: KEYSYM.Alt_L,
    ctrl: KEYSYM.Control_L,
    control: KEYSYM.Control_L,
    alt: KEYSYM.Meta_L,
    opt: KEYSYM.Meta_L,
    option: KEYSYM.Meta_L,
    meta: KEYSYM.Meta_L,
    shift: KEYSYM.Shift_L,
  },
  x11: {
    cmd: KEYSYM.Meta_L,
    command: KEYSYM.Meta_L,
    meta: KEYSYM.Meta_L,
    super: KEYSYM.Meta_L,
    ctrl: KEYSYM.Control_L,
    control: KEYSYM.Control_L,
    alt: KEYSYM.Alt_L,
    opt: KEYSYM.Alt_L,
    option: KEYSYM.Alt_L,
    shift: KEYSYM.Shift_L,
  },
};

/** Keysym for a modifier name (`cmd`, `opt`, ...) under the given server convention, or undefined if unknown. */
export function modifierKeysym(name: string, mapping: VncKeyMapping = "apple"): number | undefined {
  const table = MODIFIER_KEYSYMS[mapping] ?? MODIFIER_KEYSYMS.apple;
  const key = name.trim().toLowerCase();
  return Object.hasOwn(table, key) ? table[key] : undefined;
}

const NAMED_KEYSYMS: Record<string, number> = {
  return: KEYSYM.Return,
  enter: KEYSYM.Return,
  tab: KEYSYM.Tab,
  escape: KEYSYM.Escape,
  esc: KEYSYM.Escape,
  backspace: KEYSYM.BackSpace,
  delete: KEYSYM.Delete,
  del: KEYSYM.Delete,
  forwarddelete: KEYSYM.Delete,
  left: KEYSYM.Left,
  arrowleft: KEYSYM.Left,
  up: KEYSYM.Up,
  arrowup: KEYSYM.Up,
  right: KEYSYM.Right,
  arrowright: KEYSYM.Right,
  down: KEYSYM.Down,
  arrowdown: KEYSYM.Down,
  home: KEYSYM.Home,
  end: KEYSYM.End,
  pageup: KEYSYM.PageUp,
  pagedown: KEYSYM.PageDown,
  insert: KEYSYM.Insert,
  capslock: KEYSYM.CapsLock,
  space: 0x20,
  plus: 0x2b,
  minus: 0x2d,
};

const SHIFTED_CHARS = new Set('~!@#$%^&*()_+{}|:"<>?');

/** True when typing `ch` on a US layout requires Shift. */
export function needsShift(ch: string): boolean {
  return (ch >= "A" && ch <= "Z") || SHIFTED_CHARS.has(ch);
}

/** X11 keysym for one character (ASCII/Latin-1 direct; other Unicode via 0x01000000 | codepoint). */
export function charKeysym(ch: string): number {
  const cp = ch.codePointAt(0);
  if (cp === undefined) throw new Error("Cannot type an empty character");
  if (ch === "\n" || ch === "\r") return KEYSYM.Return;
  if (ch === "\t") return KEYSYM.Tab;
  if (cp === 0x08) return KEYSYM.BackSpace;
  if (cp === 0x1b) return KEYSYM.Escape;
  if (cp === 0x7f) return KEYSYM.Delete;
  if (cp < 0x20 || (cp > 0x7e && cp < 0xa0)) throw new Error(`Cannot type control character U+${cp.toString(16).padStart(4, "0")}`);
  if (cp <= 0xff) return cp;
  return 0x01000000 | cp;
}

/** Parse a chord like `cmd+shift+4`, `Return`, `cmd++`, or `F5` into modifier and key keysyms. */
export function parseChord(chord: string, mapping: VncKeyMapping = "apple"): { modifiers: number[]; key?: number } {
  const trimmed = chord.trim();
  if (!trimmed) throw new Error("Empty key chord");
  const parts = trimmed.split("+");
  let keyPart = parts.pop() ?? "";
  if (keyPart === "" && parts.length && parts[parts.length - 1] === "") {
    parts.pop();
    keyPart = "+";
  }
  const modifiers: number[] = [];
  for (const raw of parts) {
    const sym = modifierKeysym(raw, mapping);
    if (sym === undefined) throw new Error(`Unknown modifier "${raw}" in key chord "${chord}"`);
    if (!modifiers.includes(sym)) modifiers.push(sym);
  }
  const normalized = keyPart.trim().toLowerCase().replace(/[\s_-]+/gu, "");
  const asModifier = modifierKeysym(normalized, mapping);
  if (asModifier !== undefined && keyPart.length > 1) {
    if (!modifiers.includes(asModifier)) modifiers.push(asModifier);
    return { modifiers };
  }
  let key: number | undefined;
  if ([...keyPart].length === 1) {
    const ch = /^[A-Z]$/u.test(keyPart) ? keyPart.toLowerCase() : keyPart;
    key = charKeysym(ch);
    if (needsShift(ch) && !modifiers.includes(KEYSYM.Shift_L)) modifiers.push(KEYSYM.Shift_L);
  } else {
    key = Object.hasOwn(NAMED_KEYSYMS, normalized) ? NAMED_KEYSYMS[normalized] : undefined;
    const fn = /^f(\d{1,2})$/u.exec(normalized);
    if (key === undefined && fn) {
      const n = Number(fn[1]);
      if (n >= 1 && n <= 35) key = KEYSYM.F1 + n - 1;
    }
    if (key === undefined) throw new Error(`Unknown key "${keyPart}" in key chord "${chord}"`);
  }
  return { modifiers, key };
}

// ---------------------------------------------------------------------------------------------
// RFB wire helpers
// ---------------------------------------------------------------------------------------------

const ENCODINGS = [0 /* Raw */, 1 /* CopyRect */, 6 /* Zlib */, -223 /* DesktopSize */];
const BUTTON_MASK = { left: 1, middle: 2, right: 4 } as const;
const WHEEL_MASK = { up: 8, down: 16, left: 32, right: 64 } as const;

function setPixelFormatMsg(): Buffer {
  const msg = Buffer.alloc(20);
  msg[0] = 0; // SetPixelFormat
  msg[4] = 32; // bits-per-pixel
  msg[5] = 24; // depth
  msg[6] = 0; // big-endian
  msg[7] = 1; // true-colour
  msg.writeUInt16BE(255, 8);
  msg.writeUInt16BE(255, 10);
  msg.writeUInt16BE(255, 12);
  msg[14] = 16; // red-shift
  msg[15] = 8; // green-shift
  msg[16] = 0; // blue-shift
  return msg;
}

function setEncodingsMsg(encodings: number[]): Buffer {
  const msg = Buffer.alloc(4 + encodings.length * 4);
  msg[0] = 2;
  msg.writeUInt16BE(encodings.length, 2);
  encodings.forEach((enc, i) => msg.writeInt32BE(enc, 4 + i * 4));
  return msg;
}

function updateRequestMsg(incremental: boolean, x: number, y: number, w: number, h: number): Buffer {
  const msg = Buffer.alloc(10);
  msg[0] = 3;
  msg[1] = incremental ? 1 : 0;
  msg.writeUInt16BE(x, 2);
  msg.writeUInt16BE(y, 4);
  msg.writeUInt16BE(w, 6);
  msg.writeUInt16BE(h, 8);
  return msg;
}

function keyEventMsg(down: boolean, keysym: number): Buffer {
  const msg = Buffer.alloc(8);
  msg[0] = 4;
  msg[1] = down ? 1 : 0;
  msg.writeUInt32BE(keysym >>> 0, 4);
  return msg;
}

function pointerEventMsg(mask: number, x: number, y: number): Buffer {
  const msg = Buffer.alloc(6);
  msg[0] = 5;
  msg[1] = mask;
  msg.writeUInt16BE(x, 2);
  msg.writeUInt16BE(y, 4);
  return msg;
}

/** Ordered byte reader over a socket stream. One outstanding read at a time (operations are serialized). */
class ByteReader {
  private chunks: Buffer[] = [];
  private buffered = 0;
  private waiter?: { n: number; resolve: (buf: Buffer) => void; reject: (err: unknown) => void };
  private onReadable?: () => void;
  failure?: unknown;

  push(chunk: Buffer): void {
    this.chunks.push(chunk);
    this.buffered += chunk.length;
    this.onReadable?.();
    if (this.waiter && this.buffered >= this.waiter.n) {
      const w = this.waiter;
      this.waiter = undefined;
      w.resolve(this.take(w.n));
    }
  }

  fail(err: unknown): void {
    this.failure ??= err;
    this.onReadable?.();
    const w = this.waiter;
    this.waiter = undefined;
    w?.reject(this.failure);
  }

  /** Resolve true as soon as any byte is buffered (or the stream failed), false if nothing arrives within `ms`. */
  waitReadable(ms: number): Promise<boolean> {
    if (this.buffered > 0 || this.failure !== undefined) return Promise.resolve(true);
    return new Promise((resolve) => {
      const timer = setTimeout(() => {
        this.onReadable = undefined;
        resolve(false);
      }, ms);
      this.onReadable = () => {
        clearTimeout(timer);
        this.onReadable = undefined;
        resolve(true);
      };
    });
  }

  read(n: number): Promise<Buffer> {
    if (n === 0) return Promise.resolve(Buffer.alloc(0));
    if (this.buffered >= n) return Promise.resolve(this.take(n));
    if (this.failure !== undefined) return Promise.reject(this.failure);
    if (this.waiter) return Promise.reject(protocolError("concurrent socket reads"));
    return new Promise((resolve, reject) => { this.waiter = { n, resolve, reject }; });
  }

  async u8(): Promise<number> { return (await this.read(1))[0]; }
  async u16(): Promise<number> { return (await this.read(2)).readUInt16BE(0); }
  async u32(): Promise<number> { return (await this.read(4)).readUInt32BE(0); }
  async s32(): Promise<number> { return (await this.read(4)).readInt32BE(0); }

  private take(n: number): Buffer {
    const head = this.chunks[0];
    if (head.length >= n) {
      if (head.length === n) this.chunks.shift();
      else this.chunks[0] = head.subarray(n);
      this.buffered -= n;
      return head.subarray(0, n);
    }
    const out = Buffer.allocUnsafe(n);
    let off = 0;
    while (off < n) {
      const chunk = this.chunks[0];
      const len = Math.min(chunk.length, n - off);
      chunk.copy(out, off, 0, len);
      off += len;
      if (len === chunk.length) this.chunks.shift();
      else this.chunks[0] = chunk.subarray(len);
    }
    this.buffered -= n;
    return out;
  }
}

interface DisplayMapping {
  bounds: LogicalBounds;
  scaleFactor: number;
}

class RfbConnection {
  readonly reader = new ByteReader();
  readonly ready: Promise<void>;
  width = 0;
  height = 0;
  fb = Buffer.alloc(0);
  desktopName = "";
  closed = false;
  inputEvents = 0;
  pointerX = 0;
  pointerY = 0;
  display?: DisplayMapping;
  /** Per-pixel "seen since the last full refresh request" map, used to detect split FramebufferUpdates. */
  coverage = new Uint8Array(0);
  /** Pixels of the current framebuffer not yet covered since the last full refresh request. */
  uncovered = 0;
  private inflater?: zlib.Inflate;
  /** Rejecter for the in-flight inflate() call, so a zlib stream error fails it instead of crashing the process. */
  private inflateReject?: (err: unknown) => void;
  private settleReady!: { resolve: () => void; reject: (err: unknown) => void };

  readonly socket: net.Socket;

  constructor(socket: net.Socket) {
    this.socket = socket;
    this.ready = new Promise<void>((resolve, reject) => { this.settleReady = { resolve, reject }; });
    this.ready.catch(() => undefined);
    socket.once("connect", () => this.settleReady.resolve());
    socket.on("data", (chunk: Buffer) => this.reader.push(chunk));
    socket.on("error", (err: NodeJS.ErrnoException) => {
      this.close(vncError(`Screen Sharing connection failed (${err.code ?? "socket error"})`, "VNC_CONNECTION_FAILED"));
    });
    socket.on("close", () => this.close(vncError("Screen Sharing connection closed", "VNC_CONNECTION_CLOSED")));
  }

  close(reason: unknown): void {
    const err = reason instanceof Error ? reason : vncError("Screen Sharing connection closed", "VNC_CONNECTION_CLOSED");
    if (!this.closed) {
      this.closed = true;
      this.socket.destroy();
      this.inflater?.close();
    }
    this.settleReady.reject(err);
    this.reader.fail(err);
  }

  send(buf: Buffer): Promise<void> {
    if (this.closed) return Promise.reject(this.reader.failure ?? vncError("Screen Sharing connection closed", "VNC_CONNECTION_CLOSED"));
    return new Promise((resolve, reject) => {
      this.socket.write(buf, (err) => {
        if (err) reject(this.reader.failure ?? vncError("Screen Sharing write failed", "VNC_CONNECTION_CLOSED"));
        else resolve();
      });
    });
  }

  sendInput(buf: Buffer): Promise<void> {
    this.inputEvents += 1;
    return this.send(buf);
  }

  resize(width: number, height: number): void {
    if (width < 1 || height < 1 || width > MAX_FB_DIMENSION || height > MAX_FB_DIMENSION) {
      throw protocolError(`framebuffer size ${width}x${height} is outside 1..${MAX_FB_DIMENSION}`);
    }
    this.width = width;
    this.height = height;
    this.fb = Buffer.alloc(width * height * 4);
    this.coverage = new Uint8Array(width * height);
    this.uncovered = width * height;
    this.display = undefined;
  }

  /** Forget coverage: the next full refresh must see every pixel again. */
  resetCoverage(): void {
    this.coverage.fill(0);
    this.uncovered = this.width * this.height;
  }

  /** Mark a (validated, in-bounds) rectangle as freshly painted. */
  cover(x: number, y: number, w: number, h: number): void {
    if (this.uncovered === 0) return;
    const cov = this.coverage;
    let fresh = 0;
    for (let row = y; row < y + h; row += 1) {
      const start = row * this.width + x;
      const end = start + w;
      for (let i = start; i < end; i += 1) {
        if (cov[i] === 0) {
          cov[i] = 1;
          fresh += 1;
        }
      }
    }
    this.uncovered -= fresh;
  }

  /** Bounding box of the pixels not yet covered since the last reset (undefined when fully covered). */
  uncoveredBounds(): { x: number; y: number; w: number; h: number } | undefined {
    if (this.uncovered === 0) return undefined;
    let x0 = this.width;
    let y0 = this.height;
    let x1 = -1;
    let y1 = -1;
    for (let y = 0; y < this.height; y += 1) {
      const rowStart = y * this.width;
      for (let x = 0; x < this.width; x += 1) {
        if (this.coverage[rowStart + x] === 0) {
          if (x < x0) x0 = x;
          if (x > x1) x1 = x;
          if (y < y0) y0 = y;
          y1 = y;
        }
      }
    }
    return x1 < 0 ? undefined : { x: x0, y: y0, w: x1 - x0 + 1, h: y1 - y0 + 1 };
  }

  private ensureInflater(): zlib.Inflate {
    if (this.inflater) return this.inflater;
    const inflater = zlib.createInflate();
    // Permanent handler: a zlib error can surface after a rectangle already resolved (e.g. trailing garbage past
    // the expected bytes). Without a listener that would be an uncaught 'error' event and crash the daemon.
    inflater.on("error", (err: Error) => {
      const failure = protocolError(`zlib stream error (${err.message})`);
      const reject = this.inflateReject;
      this.inflateReject = undefined;
      reject?.(failure);
      this.close(failure);
    });
    this.inflater = inflater;
    return inflater;
  }

  /** Inflate one Zlib rectangle using the connection-wide persistent zlib stream (RFC 6143 §7.7.2). */
  inflate(data: Buffer, expected: number): Promise<Buffer> {
    if (this.closed) return Promise.reject(this.reader.failure ?? vncError("Screen Sharing connection closed", "VNC_CONNECTION_CLOSED"));
    const inflater = this.ensureInflater();
    return new Promise((resolve, reject) => {
      const chunks: Buffer[] = [];
      let got = 0;
      let done = false;
      const finish = (err?: unknown) => {
        if (done) return;
        done = true;
        inflater.off("data", onData);
        if (this.inflateReject === fail) this.inflateReject = undefined;
        if (err) reject(err);
        else resolve(Buffer.concat(chunks, got));
      };
      const fail = (err: unknown) => finish(err);
      const onData = (chunk: Buffer) => {
        chunks.push(chunk);
        got += chunk.length;
      };
      this.inflateReject = fail;
      inflater.on("data", onData);
      inflater.write(data);
      inflater.flush(zlib.constants.Z_SYNC_FLUSH, () => {
        setImmediate(() => {
          if (got === expected) finish();
          else finish(protocolError(`zlib rectangle decoded ${got} of ${expected} bytes`));
        });
      });
    });
  }

  blit(x: number, y: number, w: number, h: number, pixels: Buffer): void {
    const stride = w * 4;
    for (let row = 0; row < h; row += 1) {
      pixels.copy(this.fb, ((y + row) * this.width + x) * 4, row * stride, row * stride + stride);
    }
  }

  copyRect(srcX: number, srcY: number, x: number, y: number, w: number, h: number): void {
    const tmp = Buffer.allocUnsafe(w * h * 4);
    const stride = w * 4;
    for (let row = 0; row < h; row += 1) {
      const src = ((srcY + row) * this.width + srcX) * 4;
      this.fb.copy(tmp, row * stride, src, src + stride);
    }
    this.blit(x, y, w, h, tmp);
  }
}

// ---------------------------------------------------------------------------------------------
// Public client
// ---------------------------------------------------------------------------------------------

export interface VncDisplayInfo {
  bounds: LogicalBounds;
  scaleFactor?: number;
}

export interface VncProcessedImage {
  bytes: Buffer;
  mimeType: "image/png" | "image/jpeg";
  width: number;
  height: number;
}

export interface VncClientOptions {
  /** Logical (point) bounds of the shared display, used to map Retina framebuffer pixels <-> global points. */
  resolveDisplay?: (signal: AbortSignal) => Promise<VncDisplayInfo | undefined>;
  /** Optional post-processing of the encoded PNG (e.g. `sips` JPEG conversion / downscale on macOS). */
  processImage?: (png: Buffer, dims: { width: number; height: number }, signal?: AbortSignal) => Promise<VncProcessedImage>;
  /** If provided, processImage only runs for these dimensions and receives a fast, uncompressed PNG. */
  shouldTranscode?: (dims: { width: number; height: number }) => boolean;
  /** Environment used to resolve usernameEnv/passwordEnv (defaults to process.env). */
  env?: NodeJS.ProcessEnv;
}

export interface VncPointerOptions {
  button?: "left" | "right" | "middle";
  count?: number;
  modifiers?: string[];
}

export type VncScrollDirection = "up" | "down" | "left" | "right";

type Operation<T> = (conn: RfbConnection, signal: AbortSignal) => Promise<T>;

/** Default VncClient.drag() duration when none is given, so apps observe real pointer motion. */
export const DEFAULT_DRAG_DURATION_MS = 150;

export class VncClient {
  private readonly config: MacosVncConfig;
  private readonly options: VncClientOptions;
  private conn?: RfbConnection;
  private connecting?: RfbConnection;
  private queue: Promise<unknown> = Promise.resolve();
  private busy = 0;
  private disposed = false;
  private cancelIdle: () => void = () => {};

  constructor(config: MacosVncConfig, options: VncClientOptions = {}) {
    this.config = config;
    this.options = options;
  }

  /** True while an authenticated RFB session is open. */
  get connected(): boolean {
    return Boolean(this.conn && !this.conn.closed);
  }

  /** Framebuffer size of the current session (0x0 when disconnected). */
  get framebufferSize(): { width: number; height: number } {
    return this.conn && !this.conn.closed ? { width: this.conn.width, height: this.conn.height } : { width: 0, height: 0 };
  }

  /** True once dispose() was called; every later (or still-queued) operation rejects with VNC_DISPOSED. */
  get isDisposed(): boolean {
    return this.disposed;
  }

  /**
   * Permanently close the client: the open session (if any) is dropped and queued/future operations reject with
   * VNC_DISPOSED instead of reconnecting. Create a new VncClient to connect again.
   */
  async dispose(): Promise<void> {
    this.disposed = true;
    this.cancelIdle();
    this.cancelIdle = () => {};
    const disposed = vncError("Screen Sharing client disposed", "VNC_DISPOSED");
    this.connecting?.close(disposed);
    this.conn?.close(disposed);
    this.connecting = undefined;
    this.conn = undefined;
  }

  /** Capture the true composited display (optionally cropped to a global logical region). */
  async captureScreen(opts: { region?: LogicalBounds } = {}, signal?: AbortSignal): Promise<CapturedScreen> {
    const shot = await this.run("capture", signal, false, async (conn, opSignal) => {
      await this.refresh(conn);
      const display = await this.mapping(conn, opSignal);
      const sx = conn.width / display.bounds.width;
      const sy = conn.height / display.bounds.height;
      let x0 = 0;
      let y0 = 0;
      let x1 = conn.width;
      let y1 = conn.height;
      if (opts.region) {
        const r = opts.region;
        if (![r.x, r.y, r.width, r.height].every(Number.isFinite) || r.width <= 0 || r.height <= 0) {
          throw vncError("Capture region must have finite coordinates and positive size", "INVALID_REGION");
        }
        x0 = Math.max(0, Math.floor((r.x - display.bounds.x) * sx));
        y0 = Math.max(0, Math.floor((r.y - display.bounds.y) * sy));
        x1 = Math.min(conn.width, Math.ceil((r.x + r.width - display.bounds.x) * sx));
        y1 = Math.min(conn.height, Math.ceil((r.y + r.height - display.bounds.y) * sy));
        if (x1 <= x0 || y1 <= y0) throw vncError("Capture region lies outside the Screen Sharing display", "INVALID_REGION");
      }
      const width = x1 - x0;
      const height = y1 - y0;
      return {
        rgba: cropToRgba(conn.fb, conn.width, x0, y0, width, height),
        width,
        height,
        logicalBounds: {
          x: display.bounds.x + x0 / sx,
          y: display.bounds.y + y0 / sy,
          width: width / sx,
          height: height / sy,
        },
        scaleFactor: display.scaleFactor,
      };
    });

    const dims = { width: shot.width, height: shot.height };
    const { processImage, shouldTranscode } = this.options;
    const transcode = Boolean(processImage && shouldTranscode?.(dims));
    const compressionLevel = transcode ? 0 : undefined;
    signal?.throwIfAborted();
    const png = await encodePng(shot.rgba, shot.width, shot.height, { level: compressionLevel });
    let image: VncProcessedImage = { bytes: png, mimeType: "image/png", ...dims };
    if (processImage && (!shouldTranscode || transcode)) {
      signal?.throwIfAborted();
      image = await processImage(png, dims, signal);
      // If conversion failed, compress the same pixels for the final lossless PNG.
      if (transcode && image.bytes === png) {
        image = { bytes: await encodePng(shot.rgba, shot.width, shot.height), mimeType: "image/png", ...dims };
      }
    }
    signal?.throwIfAborted();
    return {
      frame: {
        frameId: "",
        mode: opts.region ? "region" : "screen",
        scaleFactor: shot.scaleFactor,
        logicalBounds: shot.logicalBounds,
        imageWidth: image.width,
        imageHeight: image.height,
        capturedAt: Date.now(),
        composited: true,
        source: "vnc",
      },
      bytes: image.bytes,
      mimeType: image.mimeType,
    };
  }

  /** Click at global logical point (x, y). */
  async click(x: number, y: number, opts: VncPointerOptions = {}, signal?: AbortSignal): Promise<{ ok: true; via: "vnc"; fbXY: [number, number] }> {
    const mask = BUTTON_MASK[opts.button ?? "left"];
    const count = Math.max(1, Math.trunc(opts.count ?? 1));
    const modifiers = this.modifierKeysyms(opts.modifiers);
    return this.run("click", signal, true, async (conn, opSignal) => {
      const [px, py] = this.toFramebuffer(conn, await this.mapping(conn, opSignal), x, y);
      await this.pointer(conn, 0, px, py);
      for (const m of modifiers) await conn.sendInput(keyEventMsg(true, m));
      for (let i = 0; i < count; i += 1) {
        await this.pointer(conn, mask, px, py);
        await this.pointer(conn, 0, px, py);
      }
      for (const m of [...modifiers].reverse()) await conn.sendInput(keyEventMsg(false, m));
      return { ok: true as const, via: "vnc" as const, fbXY: [px, py] as [number, number] };
    });
  }

  /** Left-button drag between two global logical points (default duration 150ms so apps register the motion). */
  async drag(fromX: number, fromY: number, toX: number, toY: number, opts: { durationMs?: number; modifiers?: string[]; steps?: number } = {}, signal?: AbortSignal) {
    const modifiers = this.modifierKeysyms(opts.modifiers);
    const steps = Math.max(1, Math.trunc(opts.steps ?? 10));
    const durationMs = opts.durationMs === undefined ? DEFAULT_DRAG_DURATION_MS : opts.durationMs;
    const pause = Number.isFinite(durationMs) && durationMs > 0 ? durationMs / steps : 0;
    return this.run("drag", signal, true, async (conn, opSignal) => {
      const display = await this.mapping(conn, opSignal);
      const [ax, ay] = this.toFramebuffer(conn, display, fromX, fromY);
      const [bx, by] = this.toFramebuffer(conn, display, toX, toY);
      for (const m of modifiers) await conn.sendInput(keyEventMsg(true, m));
      await this.pointer(conn, 0, ax, ay);
      await this.pointer(conn, BUTTON_MASK.left, ax, ay);
      for (let i = 1; i <= steps; i += 1) {
        if (pause > 0) await sleep(pause, opSignal);
        await this.pointer(conn, BUTTON_MASK.left, Math.round(ax + ((bx - ax) * i) / steps), Math.round(ay + ((by - ay) * i) / steps));
      }
      await this.pointer(conn, 0, bx, by);
      for (const m of [...modifiers].reverse()) await conn.sendInput(keyEventMsg(false, m));
      return { ok: true as const, via: "vnc" as const, fromFb: [ax, ay], toFb: [bx, by] };
    });
  }

  /** Scroll wheel ticks at (x, y) (global logical points) or at the current pointer position. */
  async scroll(x: number | undefined, y: number | undefined, direction: VncScrollDirection, amount = 1, signal?: AbortSignal) {
    const mask = WHEEL_MASK[direction];
    if (mask === undefined) throw new Error(`Invalid scroll direction "${String(direction)}"`);
    const ticks = Math.max(1, Math.round(amount));
    return this.run("scroll", signal, true, async (conn, opSignal) => {
      let px = conn.pointerX;
      let py = conn.pointerY;
      if (x !== undefined && y !== undefined) [px, py] = this.toFramebuffer(conn, await this.mapping(conn, opSignal), x, y);
      await this.pointer(conn, 0, px, py);
      for (let i = 0; i < ticks; i += 1) {
        await this.pointer(conn, mask, px, py);
        await this.pointer(conn, 0, px, py);
      }
      return { ok: true as const, via: "vnc" as const, direction, amount: ticks };
    });
  }

  /** Press key chords in order (e.g. ["cmd+a", "Return"]). */
  async key(chords: string[], opts: { delayMs?: number; holdMs?: number } = {}, signal?: AbortSignal) {
    const parsed = chords.map((chord) => parseChord(chord, this.config.keyMapping));
    return this.run("key", signal, true, async (conn, opSignal) => {
      for (let i = 0; i < parsed.length; i += 1) {
        if (i > 0 && opts.delayMs && opts.delayMs > 0) await sleep(opts.delayMs, opSignal);
        const { modifiers, key } = parsed[i];
        const downs = key === undefined ? modifiers : [...modifiers, key];
        for (const sym of downs) await conn.sendInput(keyEventMsg(true, sym));
        if (opts.holdMs && opts.holdMs > 0) await sleep(opts.holdMs, opSignal);
        for (const sym of [...downs].reverse()) await conn.sendInput(keyEventMsg(false, sym));
      }
      return { ok: true as const, via: "vnc" as const, keys: chords.length };
    });
  }

  /** Type literal text via KeyEvents (Shift for uppercase/shifted symbols); works in secure text fields. */
  async type(text: string, signal?: AbortSignal) {
    const chars = [...text.replace(/\r\n/gu, "\n")];
    const events = chars.map((ch) => ({ sym: charKeysym(ch), shift: needsShift(ch) }));
    return this.run("type", signal, true, async (conn) => {
      for (const { sym, shift } of events) {
        const msgs = [keyEventMsg(true, sym), keyEventMsg(false, sym)];
        if (shift) {
          msgs.unshift(keyEventMsg(true, KEYSYM.Shift_L));
          msgs.push(keyEventMsg(false, KEYSYM.Shift_L));
        }
        conn.inputEvents += 1;
        await conn.send(Buffer.concat(msgs));
      }
      return { ok: true as const, via: "vnc" as const, chars: chars.length };
    });
  }

  // -------------------------------------------------------------------------------------------

  private modifierKeysyms(modifiers?: string[]): number[] {
    const out: number[] = [];
    for (const name of modifiers ?? []) {
      const sym = modifierKeysym(name, this.config.keyMapping);
      if (sym === undefined) throw new Error(`Unknown modifier "${name}"`);
      if (!out.includes(sym)) out.push(sym);
    }
    return out;
  }

  private async pointer(conn: RfbConnection, mask: number, x: number, y: number): Promise<void> {
    conn.pointerX = x;
    conn.pointerY = y;
    await conn.sendInput(pointerEventMsg(mask, x, y));
  }

  private toFramebuffer(conn: RfbConnection, display: DisplayMapping, x: number, y: number): [number, number] {
    if (!Number.isFinite(x) || !Number.isFinite(y)) throw new Error("Coordinates x and y must be finite numbers");
    const px = Math.round(((x - display.bounds.x) * conn.width) / display.bounds.width);
    const py = Math.round(((y - display.bounds.y) * conn.height) / display.bounds.height);
    return [Math.min(Math.max(px, 0), conn.width - 1), Math.min(Math.max(py, 0), conn.height - 1)];
  }

  private async mapping(conn: RfbConnection, signal: AbortSignal): Promise<DisplayMapping> {
    if (conn.display) return conn.display;
    let display: DisplayMapping = { bounds: { x: 0, y: 0, width: conn.width, height: conn.height }, scaleFactor: 1 };
    let resolved: VncDisplayInfo | undefined;
    // Without a resolver the identity mapping is authoritative; with one, only a successful answer is cached so a
    // transient listDisplays failure never pins an identity fallback for the rest of the session.
    let authoritative = !this.options.resolveDisplay;
    if (this.options.resolveDisplay) {
      try {
        resolved = await this.options.resolveDisplay(signal);
      } catch (err) {
        if (signal.aborted) throw err;
      }
    }
    const b = resolved?.bounds;
    if (b && [b.x, b.y, b.width, b.height].every(Number.isFinite) && b.width > 0 && b.height > 0) {
      authoritative = true;
      const sx = conn.width / b.width;
      const sy = conn.height / b.height;
      // Only trust the logical display when its aspect ratio matches the shared framebuffer.
      if (Math.abs(sx - sy) / Math.max(sx, sy) <= 0.02) display = { bounds: { ...b }, scaleFactor: sx };
    }
    if (authoritative && !conn.closed) conn.display = display;
    return display;
  }

  private run<T>(label: string, signal: AbortSignal | undefined, mutating: boolean, op: Operation<T>): Promise<T> {
    const task = this.queue.then(() => this.execute(label, signal, mutating, op));
    this.queue = task.then(() => undefined, () => undefined);
    return task;
  }

  private disposedError(): PeekabooError {
    return vncError("Screen Sharing client disposed", "VNC_DISPOSED", { retrySafe: false });
  }

  private async execute<T>(label: string, signal: AbortSignal | undefined, mutating: boolean, op: Operation<T>): Promise<T> {
    signal?.throwIfAborted();
    if (this.disposed) throw this.disposedError();
    this.busy += 1;
    this.cancelIdle();
    if (this.conn && !this.conn.closed) this.conn.socket.ref();
    const ms = this.config.timeoutMs;
    const timeout = new AbortController();
    const cancelTimer = startDeadline(ms, () => {
      timeout.abort(vncError(`Screen Sharing ${label} timed out after ${ms}ms`, "VNC_TIMEOUT", { retrySafe: !mutating }));
    });
    const opSignal = signal ? AbortSignal.any([signal, timeout.signal]) : timeout.signal;
    let onAbort = () => {};
    const aborted = new Promise<never>((_, reject) => {
      onAbort = () => {
        this.connecting?.close(opSignal.reason);
        this.conn?.close(opSignal.reason);
        reject(opSignal.reason);
      };
      opSignal.addEventListener("abort", onAbort, { once: true });
    });
    aborted.catch(() => undefined);
    try {
      opSignal.throwIfAborted();
      for (let attempt = 0; ; attempt += 1) {
        let conn = this.conn && !this.conn.closed ? this.conn : undefined;
        const reused = conn !== undefined;
        const sentBefore = conn?.inputEvents ?? 0;
        try {
          const work = (async () => {
            if (!conn) {
              this.conn = undefined;
              conn = await this.open(opSignal);
              this.conn = conn;
            }
            return op(conn, opSignal);
          })();
          work.catch(() => undefined);
          return await Promise.race([work, aborted]);
        } catch (err) {
          // Validation errors raised after the stream was fully consumed keep the session usable.
          if (!opSignal.aborted && err instanceof PeekabooError && err.code === "INVALID_REGION") throw err;
          // Any other failure leaves the RFB byte stream in an unknown state: drop the session.
          const failed = conn ?? this.conn;
          failed?.close(err);
          if (this.conn === failed) this.conn = undefined;
          const dispatched = Boolean(conn && conn.inputEvents > sentBefore);
          if (opSignal.aborted) throw this.abortError(opSignal.reason, mutating, dispatched);
          if (this.disposed) throw this.disposedError();
          if (!mutating && reused && attempt === 0 && err instanceof PeekabooError && err.code === "VNC_CONNECTION_CLOSED") {
            continue; // Server dropped an idle session; reconnect once for read-only capture.
          }
          if (err instanceof PeekabooError) {
            if (!mutating) throw err;
            throw new PeekabooError(err.message, {
              code: err.code,
              retrySafe: !dispatched && err.retrySafe !== false,
              mutationDispatched: dispatched,
            });
          }
          throw vncError(`Screen Sharing ${label} failed: ${err instanceof Error ? err.message : String(err)}`, "VNC_ERROR", {
            retrySafe: !dispatched,
            mutationDispatched: dispatched,
          });
        }
      }
    } finally {
      cancelTimer();
      opSignal.removeEventListener("abort", onAbort);
      this.busy -= 1;
      this.scheduleIdle();
    }
  }

  /**
   * Abort/timeout reason for a failed operation. For input operations, report whether any RFB input event already
   * left this process so callers never blindly retry a half-delivered click/keystroke sequence.
   */
  private abortError(reason: unknown, mutating: boolean, dispatched: boolean): unknown {
    if (!mutating) return reason;
    if (reason instanceof PeekabooError) {
      return new PeekabooError(reason.message, { code: reason.code, retrySafe: !dispatched, mutationDispatched: dispatched });
    }
    if (!dispatched) return reason;
    const message = reason instanceof Error ? reason.message : String(reason ?? "Screen Sharing operation aborted");
    const wrapped = new PeekabooError(message, { code: "VNC_ABORTED", retrySafe: false, mutationDispatched: true });
    (wrapped as Error & { cause?: unknown }).cause = reason;
    return wrapped;
  }

  private scheduleIdle(): void {
    this.cancelIdle();
    this.cancelIdle = () => {};
    const conn = this.conn;
    if (!conn || conn.closed || this.busy > 0) return;
    // An idle session must never keep the process alive on its own (direct VncClient callers, tests, CLIs).
    conn.socket.unref();
    if (this.config.idleDisconnectMs === 0) return;
    this.cancelIdle = startUnrefTimer(this.config.idleDisconnectMs, () => {
      if (this.busy === 0 && this.conn === conn) {
        conn.close(vncError("Screen Sharing session closed after idle timeout", "VNC_CONNECTION_CLOSED"));
        this.conn = undefined;
      }
    });
  }

  private async open(signal: AbortSignal): Promise<RfbConnection> {
    const cfg = this.config;
    if (!cfg.allowRemoteHost && !isLoopbackHost(cfg.host)) {
      throw vncError(
        `Refusing Screen Sharing host ${JSON.stringify(cfg.host)}: only 127.0.0.1, ::1, or localhost are allowed unless vnc.allowRemoteHost is true`,
        "VNC_HOST_REJECTED",
        { retrySafe: false },
      );
    }
    const creds = resolveVncCredentials(cfg, this.options.env);
    signal.throwIfAborted();
    if (this.disposed) throw this.disposedError();
    const socket = net.connect({ host: cfg.host.replace(/^\[(.*)\]$/u, "$1"), port: cfg.port });
    socket.setNoDelay(true);
    const conn = new RfbConnection(socket);
    this.connecting = conn;
    const onAbort = () => conn.close(signal.reason);
    signal.addEventListener("abort", onAbort, { once: true });
    try {
      await conn.ready;
      if (!cfg.allowRemoteHost && !isLoopbackAddress(socket.remoteAddress)) {
        throw vncError("Refusing Screen Sharing connection: resolved peer is not a loopback address", "VNC_HOST_REJECTED", { retrySafe: false });
      }
      await this.handshake(conn, creds);
      if (this.disposed) throw this.disposedError();
      return conn;
    } catch (err) {
      conn.close(err);
      throw signal.aborted ? signal.reason : err;
    } finally {
      signal.removeEventListener("abort", onAbort);
      if (this.connecting === conn) this.connecting = undefined;
    }
  }

  private async readReason(conn: RfbConnection, secrets: Array<string | undefined>): Promise<string> {
    const len = await conn.reader.u32();
    if (len > MAX_REASON_BYTES) throw protocolError(`server reason length ${len} exceeds ${MAX_REASON_BYTES} bytes`);
    return redact((await conn.reader.read(len)).toString("utf8"), secrets);
  }

  private chooseSecurityType(types: number[], creds: VncCredentials): number {
    const auth = this.config.auth;
    const missing = (what: string) => vncError(
      `Screen Sharing ${what} is not configured (set vnc.username/${this.config.usernameEnv} and vnc.passwordFile/${this.config.passwordEnv})`,
      "VNC_NO_CREDENTIALS",
      { retrySafe: false },
    );
    const unsupported = (what: string) => vncError(
      `Screen Sharing server does not offer ${what} (offered security types: ${types.join(", ") || "none"})`,
      "VNC_UNSUPPORTED_AUTH",
      { retrySafe: false },
    );
    if (auth === "ard") {
      if (!types.includes(30)) throw unsupported("Apple ARD auth (type 30)");
      if (!creds.username || !creds.password) throw missing("username/password");
      return 30;
    }
    if (auth === "vnc") {
      if (!types.includes(2)) throw unsupported("VNC auth (type 2)");
      if (!creds.password) throw missing("password");
      return 2;
    }
    if (types.includes(30) && creds.username && creds.password) return 30;
    if (types.includes(2) && creds.password) return 2;
    if (types.includes(1)) return 1;
    if (!creds.password) throw missing("password");
    throw unsupported("a supported auth type (30 or 2)");
  }

  private async handshake(conn: RfbConnection, creds: VncCredentials): Promise<void> {
    const r = conn.reader;
    const banner = (await r.read(12)).toString("latin1");
    const m = /^RFB (\d{3})\.(\d{3})\n$/u.exec(banner);
    if (!m) throw protocolError("unexpected server banner");
    const major = Number(m[1]);
    const minor = Number(m[2]);
    if (major !== 3 || minor < 8) throw protocolError(`unsupported RFB version ${major}.${minor} (3.8+ required)`);
    await conn.send(Buffer.from("RFB 003.008\n", "latin1"));

    const count = await r.u8();
    if (count === 0) {
      const reason = await this.readReason(conn, [creds.password]);
      throw vncError(`Screen Sharing refused the connection${reason ? `: ${reason}` : ""}`, "VNC_HANDSHAKE_FAILED");
    }
    const types = [...(await r.read(count))];
    const type = this.chooseSecurityType(types, creds);
    await conn.send(Buffer.from([type]));

    if (type === 30) {
      const gen = await r.u16();
      const keyLen = await r.u16();
      if (keyLen < 64 || keyLen > 1024) throw protocolError(`invalid ARD key length ${keyLen}`);
      const prime = Buffer.from(await r.read(keyLen));
      const serverPub = Buffer.from(await r.read(keyLen));
      await conn.send(ardAuthResponse(gen, prime, serverPub, creds.username!, creds.password!));
    } else if (type === 2) {
      const challenge = await r.read(16);
      await conn.send(vncAuthResponse(creds.password!, challenge));
    }

    const result = await r.u32();
    if (result !== 0) {
      const reason = await this.readReason(conn, [creds.password, creds.username]).catch(() => "");
      throw vncError(`Screen Sharing authentication failed${reason ? `: ${reason}` : ""}`, "VNC_AUTH_FAILED", { retrySafe: false });
    }

    await conn.send(Buffer.from([1])); // ClientInit: shared session
    const width = await r.u16();
    const height = await r.u16();
    await r.read(16); // server pixel format (we override it below)
    const nameLen = await r.u32();
    if (nameLen > MAX_REASON_BYTES) throw protocolError(`desktop name length ${nameLen} exceeds ${MAX_REASON_BYTES} bytes`);
    conn.desktopName = (await r.read(nameLen)).toString("utf8");
    if (width === 0 || height === 0) throw protocolError("server reported an empty framebuffer");
    conn.resize(width, height);
    await conn.send(setPixelFormatMsg());
    await conn.send(setEncodingsMsg(ENCODINGS));
  }

  /**
   * Request a full (non-incremental) update and decode until every framebuffer pixel has been repainted at least once.
   * Servers (Apple screensharingd included) may split one full refresh across several FramebufferUpdate messages;
   * returning after the first one would hand back a partially stale frame and leave the remainder queued, so the next
   * capture would lag one refresh behind. Zero-rectangle updates are ignored, DesktopSize restarts the refresh, and a
   * server that stops short gets an explicit request for the still-uncovered area (bounded by the operation timeout).
   */
  private async refresh(conn: RfbConnection): Promise<void> {
    conn.resetCoverage();
    await conn.send(updateRequestMsg(false, 0, 0, conn.width, conn.height));
    let rerequests = 0;
    for (;;) {
      const type = await conn.reader.u8();
      if (type !== 0) {
        await this.skipServerMessage(conn, type);
        continue;
      }
      const resized = await this.readUpdate(conn);
      if (resized) {
        // New geometry: everything must be seen again at the new size.
        conn.resetCoverage();
        await conn.send(updateRequestMsg(false, 0, 0, conn.width, conn.height));
        continue;
      }
      if (conn.uncovered === 0) return;
      // Partial: the rest is usually already in flight. Only if the server goes quiet, ask for what is missing.
      if (await conn.reader.waitReadable(SPLIT_UPDATE_GRACE_MS)) continue;
      const missing = conn.uncoveredBounds();
      if (!missing) return;
      rerequests += 1;
      if (rerequests > MAX_REFRESH_REREQUESTS) {
        throw protocolError(`full refresh still missing ${conn.uncovered} pixels after ${MAX_REFRESH_REREQUESTS} re-requests`);
      }
      await conn.send(updateRequestMsg(false, missing.x, missing.y, missing.w, missing.h));
    }
  }

  /** Consume a non-FramebufferUpdate server message (SetColourMapEntries, Bell, ServerCutText). */
  private async skipServerMessage(conn: RfbConnection, type: number): Promise<void> {
    const r = conn.reader;
    if (type === 1) {
      await r.read(1);
      await r.u16();
      const n = await r.u16();
      await r.read(n * 6);
    } else if (type === 2) {
      // Bell: nothing to do.
    } else if (type === 3) {
      await r.read(3);
      const len = await r.u32();
      if (len > MAX_CUT_TEXT_BYTES) throw protocolError(`ServerCutText length ${len} exceeds ${MAX_CUT_TEXT_BYTES} bytes`);
      await r.read(len);
    } else {
      throw protocolError(`unexpected server message type ${type}`);
    }
  }

  private async readUpdate(conn: RfbConnection): Promise<boolean> {
    const r = conn.reader;
    await r.read(1);
    const rects = await r.u16();
    let resized = false;
    for (let i = 0; i < rects; i += 1) {
      const x = await r.u16();
      const y = await r.u16();
      const w = await r.u16();
      const h = await r.u16();
      const encoding = await r.s32();
      if (encoding === -223) {
        if (w === 0 || h === 0) throw protocolError("DesktopSize to an empty framebuffer");
        conn.resize(w, h);
        resized = true;
        continue;
      }
      if (x + w > conn.width || y + h > conn.height) throw protocolError(`rectangle ${w}x${h}+${x}+${y} exceeds framebuffer`);
      if (encoding === 0) {
        conn.blit(x, y, w, h, await r.read(w * h * 4));
      } else if (encoding === 1) {
        const srcX = await r.u16();
        const srcY = await r.u16();
        if (srcX + w > conn.width || srcY + h > conn.height) throw protocolError("CopyRect source exceeds framebuffer");
        conn.copyRect(srcX, srcY, x, y, w, h);
      } else if (encoding === 6) {
        const len = await r.u32();
        const cap = maxZlibBytes(w, h);
        if (len > cap) throw protocolError(`Zlib rectangle ${w}x${h} claims ${len} compressed bytes (max ${cap})`);
        const data = await r.read(len);
        conn.blit(x, y, w, h, await conn.inflate(Buffer.from(data), w * h * 4));
      } else {
        throw protocolError(`unsupported rectangle encoding ${encoding}`);
      }
      conn.cover(x, y, w, h);
    }
    return resized;
  }
}
