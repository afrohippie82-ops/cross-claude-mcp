// send() must never hang. Bug (2026-12-19, studio): with a GET /api/stream open on the same origin,
// fetch() POST /api/messages never returned on Node 26.5 (undici 8.7). The edge negotiates HTTP/2 and
// fetch multiplexes the POST behind the open stream. The fake server here speaks HTTP/2 over TLS and
// HTTP/1.1 on one port, so it reproduces the same ALPN path.
// Case A: send with the SSE stream open completes ("Sent #N").
// Case B: a server that never answers the POST makes send return "Send failed: timeout" quickly.
// Run as: node test-bridge-send.mjs   (Case A hangs on Node 26.5 with fetch(); Case B hangs with no timeout)
import { join, dirname } from "path";
import { fileURLToPath } from "url";
import { mkdtempSync, rmSync, mkdirSync, readFileSync } from "fs";
import { tmpdir } from "os";
import { execFileSync } from "child_process";
import http2 from "node:http2";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StdioClientTransport } from "@modelcontextprotocol/sdk/client/stdio.js";
import { ensureIdentity, writeTrusted } from "./trust.mjs";

const __dirname = dirname(fileURLToPath(import.meta.url));
const BRIDGE = process.env.BRIDGE_UNDER_TEST || join(__dirname, "cross-claude-bridge.mjs");
const CALL_GUARD_MS = 25000;

let passed = 0;
let failed = 0;
function assert(cond, label) {
  if (cond) {
    console.log(`  PASS: ${label}`);
    passed++;
  } else {
    console.log(`  FAIL: ${label}`);
    failed++;
  }
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const TEMP_HOME = mkdtempSync(join(tmpdir(), "bridge-send-"));
const CFG_DIR = join(TEMP_HOME, ".config", "cross-claude");
const STATE_DIR = join(TEMP_HOME, ".local", "state", "cross-claude");
const ENV = { CROSS_CLAUDE_CONFIG_DIR: CFG_DIR, CROSS_CLAUDE_STATE_DIR: STATE_DIR };

let client = null;
let server = null;
const openStreams = [];
const hungPosts = [];
let postMode = "ok";
let postsSeen = 0;
let nextId = 5000;

const guard = setTimeout(() => {
  console.log("FAIL: test-level timeout");
  process.exit(1);
}, 120000);
guard.unref();

async function main() {
  mkdirSync(CFG_DIR, { recursive: true });
  mkdirSync(STATE_DIR, { recursive: true });
  const me = ensureIdentity("send-box", { env: ENV, home: TEMP_HOME });
  writeTrusted({ "send-box": me.pub }, ENV, TEMP_HOME);

  // Self-signed loopback cert, generated at run time (no key material in the repo).
  const certDir = join(TEMP_HOME, "tls");
  mkdirSync(certDir, { recursive: true });
  const keyPath = join(certDir, "key.pem");
  const certPath = join(certDir, "cert.pem");
  execFileSync(
    "openssl",
    ["req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes", "-keyout", keyPath, "-out", certPath, "-days", "1", "-subj", "/CN=127.0.0.1", "-addext", "subjectAltName=IP:127.0.0.1"],
    { stdio: "ignore" }
  );

  const port = await new Promise((resolve) => {
    server = http2.createSecureServer({ key: readFileSync(keyPath), cert: readFileSync(certPath), allowHTTP1: true });
    server.on("request", (req, res) => {
      const url = new URL(req.url, "http://x");
      const json = (code, obj) => {
        res.writeHead(code, { "Content-Type": "application/json" });
        res.end(JSON.stringify(obj));
      };
      if (req.method === "POST" && url.pathname === "/api/register") return json(200, { ok: true });
      if (req.method === "GET" && url.pathname === "/api/instances") return json(200, { instances: [] });
      if (req.method === "GET" && url.pathname.startsWith("/api/messages/")) return json(200, { messages: [], last_id: 0 });
      if (req.method === "GET" && url.pathname === "/api/stream") {
        res.writeHead(200, { "Content-Type": "text/event-stream", "Cache-Control": "no-cache" });
        res.write("event: ready\ndata: {}\n\n");
        openStreams.push(res);
        req.on("close", () => {
          const i = openStreams.indexOf(res);
          if (i !== -1) openStreams.splice(i, 1);
        });
        return;
      }
      if (req.method === "POST" && url.pathname === "/api/messages") {
        postsSeen++;
        if (postMode === "hang") {
          hungPosts.push(res);
          return;
        }
        req.resume();
        req.on("end", () => json(200, { id: nextId++, ok: true }));
        return;
      }
      json(404, { error: "nf" });
    });
    server.listen(0, "127.0.0.1", () => resolve(server.address().port));
  });

  const transport = new StdioClientTransport({
    command: process.execPath,
    args: [BRIDGE],
    cwd: TEMP_HOME,
    stderr: "pipe",
    env: {
      CROSS_CLAUDE_URL: `https://127.0.0.1:${port}`,
      NODE_EXTRA_CA_CERTS: certPath,
      CROSS_CLAUDE_API_KEY: "dummy-test-key",
      BRIDGE_INSTANCE: "send-test-box",
      BRIDGE_IDENTITY: "send-box",
      BRIDGE_API_TIMEOUT_MS: "2000",
      ...ENV,
      HOME: TEMP_HOME,
      PATH: process.env.PATH,
    },
  });
  client = new Client({ name: "send-test", version: "1.0.0" }, { capabilities: {} });
  await client.connect(transport);

  // Wait until the bridge's SSE stream is open on the server (the trigger condition).
  const streamUp = await waitFor(() => openStreams.length > 0, 10000);
  assert(streamUp, "bridge opened GET /api/stream before the send");

  console.log("A. send with the SSE stream open completes");
  postMode = "ok";
  const seenBefore = postsSeen;
  const a = await call("send", { to: "co-test-peer", message: "send-timeout test A" });
  assert(/^Sent #\d+ to co-test-peer$/.test(a), `reply is "Sent #N" (got: ${a.slice(0, 120)})`);
  assert(postsSeen === seenBefore + 1, "server received exactly one POST /api/messages");

  console.log("B. a POST the server never answers returns a timeout, not a hang");
  postMode = "hang";
  const t0 = Date.now();
  const b = await call("send", { to: "co-test-peer", message: "send-timeout test B" });
  const elapsed = Date.now() - t0;
  assert(b === "Send failed: timeout", `reply is "Send failed: timeout" (got: ${b.slice(0, 120)})`);
  assert(elapsed < 8000, `returned in ${elapsed} ms (bound: 2000 ms timer + slack)`);
}

function waitFor(pred, ms) {
  return new Promise((resolve) => {
    const start = Date.now();
    const iv = setInterval(() => {
      if (pred()) {
        clearInterval(iv);
        resolve(true);
      } else if (Date.now() - start > ms) {
        clearInterval(iv);
        resolve(false);
      }
    }, 100);
  });
}

// Bounded: a call that never returns is reported as a failure, not a hang of this test.
function call(name, args = {}) {
  const guarded = new Promise((resolve) => setTimeout(() => resolve("__NO_RETURN__"), CALL_GUARD_MS));
  const real = client
    .callTool({ name, arguments: args })
    .then((r) => r.content?.[0]?.text ?? "")
    .catch((e) => `callTool error: ${e.message}`);
  return Promise.race([real, guarded]).then((v) => {
    if (v === "__NO_RETURN__") console.log(`  (no return from ${name} within ${CALL_GUARD_MS / 1000}s)`);
    return v;
  });
}

try {
  await main();
} catch (e) {
  console.log(`FAIL: exception ${e.message}`);
  failed++;
} finally {
  try {
    await client?.close();
  } catch {}
  for (const res of openStreams) {
    try {
      res.end();
    } catch {}
  }
  for (const res of hungPosts) {
    try {
      res.end();
    } catch {}
  }
  server?.close();
  rmSync(TEMP_HOME, { recursive: true, force: true });
  console.log(`\nRESULT: ${passed} passed, ${failed} failed (${passed + failed} assertions)`);
  process.exit(failed || passed === 0 ? 1 : 0);
}
