"use strict";

// La segunda mitad vence 14 días después de la entrega, no 15
// (Netie, 3-dic-2026; mismo plazo que los tableros de Netie y de Mar).

const { test, after } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("fs");
const os = require("os");
const path = require("path");
const { spawn } = require("child_process");

const dir = fs.mkdtempSync(path.join(os.tmpdir(), "plazo-test-"));
fs.writeFileSync(path.join(dir, "notas.json"), JSON.stringify([
  { id: "x", cliente: "Por entregar", total: 1000, pagos: [], uploadedAt: new Date().toISOString() },
]));

const PORT = 4900 + Math.floor(Math.random() * 300);
const srv = spawn(process.execPath, [path.join(__dirname, "..", "server.js")], {
  env: { ...process.env, PORT: String(PORT), DATA_DIR: dir, AUTH_DISABLED: "1" },
  stdio: "ignore",
});
after(() => srv.kill());

async function post(ruta, body) {
  for (let i = 0; i < 50; i++) {
    try {
      const r = await fetch(`http://127.0.0.1:${PORT}${ruta}`, {
        method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body),
      });
      return r.json();
    } catch (e) { /* aún arrancando */ }
    await new Promise((r) => setTimeout(r, 100));
  }
  throw new Error("el servidor no arrancó");
}

test("al marcar entregado, la segunda mitad vence a los 14 días", async () => {
  const r = await post("/api/entregar", { id: "x" });
  assert.equal(r.ok, true);
  const dias = (new Date(r.nota.dueAt) - new Date(r.nota.deliveredAt)) / 864e5;
  assert.equal(Math.round(dias), 14);
});
