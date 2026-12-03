"use strict";

// Cobranza sobre pedidos entregados que todavía deben (Netie, 3-dic-2026):
// es el indicador prioritario; el histórico pasa a segundo plano.
// Misma fórmula que cobranza-avyna-mars y cobranza-avyna-backend.

const { test, after } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("fs");
const os = require("os");
const path = require("path");
const { spawn } = require("child_process");

const dir = fs.mkdtempSync(path.join(os.tmpdir(), "kpis-test-"));
const entregado = "2026-11-20T18:00:00.000Z";
const notas = [
  { id: "a", cliente: "Liquidada", total: 1000, deliveredAt: entregado, pagos: [{ monto: 1000 }] },
  { id: "b", cliente: "A medias", total: 1000, deliveredAt: entregado, pagos: [{ monto: 500 }] },
  { id: "c", cliente: "Sin pago", total: 2000, deliveredAt: entregado, pagos: [] },
  { id: "d", cliente: "Sin entregar", total: 5000, pagos: [] },
];
fs.writeFileSync(path.join(dir, "notas.json"), JSON.stringify(notas));

const PORT = 4600 + Math.floor(Math.random() * 300);
const srv = spawn(process.execPath, [path.join(__dirname, "..", "server.js")], {
  env: { ...process.env, PORT: String(PORT), DATA_DIR: dir, AUTH_DISABLED: "1" },
  stdio: "ignore",
});
after(() => srv.kill());

async function kpis() {
  for (let i = 0; i < 50; i++) {
    try {
      const r = await fetch(`http://127.0.0.1:${PORT}/api/kpis`);
      if (r.ok) return r.json();
    } catch (e) { /* aún arrancando */ }
    await new Promise((r) => setTimeout(r, 100));
  }
  throw new Error("el servidor no arrancó");
}

test("kpis trae la cobranza de pedidos entregados que todavía deben", async () => {
  const k = await kpis();
  assert.equal(k.totalCobrable, 4000);
  assert.equal(k.totalCobrado, 1500);
  assert.equal(k.totalCobrableAbierto, 3000);
  assert.equal(k.totalCobradoAbierto, 500);
  assert.equal(k.notasAbiertasCount, 2);
  assert.ok(Math.abs(k.pctCobranzaAbierta - 500 / 3000) < 1e-9);
});
