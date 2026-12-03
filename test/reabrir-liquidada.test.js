"use strict";

// Reabrir una nota liquidada (mismo cambio aprobado por Netie el 3-dic-2026 en
// su tablero): solo en casos muy particulares y siempre con justificación.
// Registrar un pago o ajuste sobre una nota liquidada sin justificación se
// rechaza en el servidor. Adaptado: este repo levanta el servidor real en un
// proceso aparte y la bitácora es el audit.jsonl de utils/persistence.

const { test, before, after, beforeEach } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("fs");
const os = require("os");
const path = require("path");
const { spawn } = require("child_process");

const SERVER = path.join(__dirname, "..", "server.js");
const servidores = [];

function arranca({ env = {}, preload } = {}) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "reabrir-test-"));
  const port = 4600 + Math.floor(Math.random() * 1300);
  const args = preload ? ["-r", preload, SERVER] : [SERVER];
  const proc = spawn(process.execPath, args, {
    env: { ...process.env, PORT: String(port), DATA_DIR: dir, AUTH_DISABLED: "1", ...env },
    stdio: "ignore",
  });
  const s = { dir, port, proc, base: `http://127.0.0.1:${port}` };
  servidores.push(s);
  return s;
}

async function espera(s) {
  for (let i = 0; i < 80; i++) {
    try { const r = await fetch(s.base + "/healthz"); if (r.ok) return; } catch (e) { /* arrancando */ }
    await new Promise((r) => setTimeout(r, 100));
  }
  throw new Error("el servidor no arrancó");
}

const entregada = new Date(Date.now() - 5 * 864e5).toISOString();
const liquidada = { id: "liq", cliente: "Ana Liquidada", total: 500, pagado: 500, tipo: "pedido", deliveredAt: entregada, pagos: [{ fecha: entregada, monto: 500 }] };
const abierta = { id: "abi", cliente: "Bea Debe", total: 500, pagado: 0, tipo: "pedido", deliveredAt: entregada, pagos: [] };

function siembra(s) {
  fs.writeFileSync(path.join(s.dir, "notas.json"), JSON.stringify([liquidada, abierta], null, 2));
  fs.rmSync(path.join(s.dir, "audit.jsonl"), { force: true });
}
function leerNota(s, id) {
  return JSON.parse(fs.readFileSync(path.join(s.dir, "notas.json"), "utf8")).find((n) => n.id === id);
}
function reaperturas(s) {
  const f = path.join(s.dir, "audit.jsonl");
  if (!fs.existsSync(f)) return [];
  return fs.readFileSync(f, "utf8").trim().split("\n").filter(Boolean).map((l) => JSON.parse(l)).filter((e) => e.action === "NOTA_REABIERTA");
}
async function pago(s, body) {
  const r = await fetch(s.base + "/api/pago", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
  return { status: r.status, body: await r.json().catch(() => ({})) };
}

let srv, srvFalla;
before(async () => {
  srv = arranca({ env: { RENDER_GIT_COMMIT: "abc1234def" } });
  srvFalla = arranca({ preload: path.join(__dirname, "_falla-guardado.js") });
  await Promise.all([espera(srv), espera(srvFalla)]);
});
after(() => servidores.forEach((s) => { s.proc.kill(); fs.rmSync(s.dir, { recursive: true, force: true }); }));
beforeEach(() => siembra(srv));

test("pago sobre nota liquidada sin justificación se rechaza", async () => {
  const res = await pago(srv, { id: "liq", monto: -100 });
  assert.equal(res.status, 400);
  assert.match(res.body.message, /justific/i);
  assert.equal(leerNota(srv, "liq").pagos.length, 1);
});

test("pago sobre nota liquidada con justificación se guarda con su razón", async () => {
  const res = await pago(srv, { id: "liq", monto: -100, justificacion: "Pago duplicado por error el 20-nov" });
  assert.equal(res.status, 200);
  const n = leerNota(srv, "liq");
  assert.equal(n.pagos.length, 2);
  assert.equal(n.pagos[1].justificacion, "Pago duplicado por error el 20-nov");
  assert.equal(n.pagado, 400);
});

test("pago sobre nota que aún debe no pide justificación", async () => {
  const res = await pago(srv, { id: "abi", monto: 200 });
  assert.equal(res.status, 200);
  assert.equal(leerNota(srv, "abi").pagado, 200);
});

test("justificación de menos de 10 caracteres se rechaza en nota liquidada", async () => {
  const res = await pago(srv, { id: "liq", monto: -100, justificacion: "error" });
  assert.equal(res.status, 400);
  assert.equal(leerNota(srv, "liq").pagos.length, 1);
});

test("una justificación enviada a una nota que aún debe no se guarda", async () => {
  const res = await pago(srv, { id: "abi", monto: 200, justificacion: "Razón de otra nota liquidada" });
  assert.equal(res.status, 200);
  assert.equal(leerNota(srv, "abi").pagos[0].justificacion, undefined);
});

test("reabrir una nota liquidada queda en la bitácora", async () => {
  await pago(srv, { id: "liq", monto: -100, justificacion: "Pago duplicado por error el 20-nov" });
  const ev = reaperturas(srv);
  assert.equal(ev.length, 1);
  assert.equal(ev[0].details.notaId, "liq");
  assert.equal(ev[0].details.monto, -100);
  assert.equal(ev[0].details.justificacion, "Pago duplicado por error el 20-nov");
});

test("un ajuste rechazado sobre una liquidada no se anota como reapertura", async () => {
  const res = await pago(srv, { id: "liq", monto: -900, justificacion: "Ajuste que dejaría negativo" });
  assert.equal(res.status, 400);
  assert.equal(reaperturas(srv).length, 0);
});

test("si no se pudo guardar el pago, la reapertura no queda en la bitácora", async () => {
  siembra(srvFalla);
  const res = await pago(srvFalla, { id: "liq", monto: -100, justificacion: "Pago duplicado por error el 20-nov" });
  assert.equal(res.status, 500);
  assert.equal(reaperturas(srvFalla).length, 0);
  assert.equal(leerNota(srvFalla, "liq").pagos.length, 1);
});

test("healthz dice qué versión está corriendo", async () => {
  const r = await fetch(srv.base + "/healthz");
  assert.equal(r.status, 200);
  assert.match(await r.text(), /abc1234/);
});
