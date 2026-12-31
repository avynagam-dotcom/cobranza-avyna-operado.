"use strict";
const { test, before, after } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { spawn } = require("node:child_process");
const vm = require("node:vm");
const html = fs.readFileSync(path.join(__dirname, "../public/index.html"), "utf8");
const dir = fs.mkdtempSync(path.join(os.tmpdir(), "operado-historial-test-"));
const port = 19600 + Math.floor(Math.random() * 1000);
const base = `http://127.0.0.1:${port}`;
const file = path.join(dir, "notas.json");
const notas = [{ id: "nota", cliente: "Cliente demo", total: 1000, pagado: 250.5, tipo: "pedido", pagos: [
  { fecha: "2026-12-12T00:31:00Z", monto: 100.5, tipo: "ABONO", metodo: "transferencia" },
  { fecha: "2026-12-13T15:00:00Z", monto: 150, tipo: "MIGRACIÓN/LEGACY" },
]}, { id: "vacia", cliente: "Otra nota", total: 500, pagado: 0, pagos: [] }];
let server;
before(async () => {
  assert.ok(!fs.existsSync("/var/data/cobranza"), "Las pruebas requieren almacenamiento local aislado");
  fs.writeFileSync(file, JSON.stringify(notas));
  server = spawn(process.execPath, [path.join(__dirname,"../server.js")], { env: { ...process.env, DATA_DIR: dir, PORT: String(port), AUTH_DISABLED: "1" }, stdio: "ignore" });
  for (let i = 0; i < 80; i++) {
    try { if ((await fetch(base + "/healthz")).ok) return; } catch {}
    await new Promise(r => setTimeout(r, 100));
  }
  throw new Error("No arrancó el servidor de pruebas");
});
after(() => { server?.kill(); fs.rmSync(dir, { recursive: true, force: true }); });
const get = async id => { const r = await fetch(base + "/api/historial/" + id); return { status: r.status, body: await r.json().catch(() => ({})) }; };
const pay = async body => fetch(base + "/api/pago", { method: "POST", headers: {"Content-Type":"application/json"}, body: JSON.stringify(body) });
test("leer historial por nota exacta conserva montos, tipo y método originales sin escribir", async () => {
  const antes = fs.readFileSync(file,"utf8");
  const r = await get("nota");
  assert.equal(r.status,200); assert.equal(r.body.pagado,250.5); assert.equal(r.body.saldo,749.5);
  assert.deepEqual(r.body.pagos,notas[0].pagos);
  assert.equal(fs.readFileSync(file,"utf8"), antes);
  assert.deepEqual((await get("vacia")).body.pagos, []);
  assert.equal((await get("inexistente")).status,404);
});
test("registrar método conserva datos y rechaza valores desconocidos", async () => {
  for (const metodo of ["efectivo","tarjeta","transferencia"]) assert.equal((await pay({id:"nota", monto:25.75, metodo})).status,200);
  assert.equal((await pay({id:"nota", monto:10, metodo:"ficticio"})).status,400);
  const p = (await get("nota")).body.pagos;
  assert.deepEqual(p.slice(2).map(v => [v.monto,v.metodo]), [[25.75,"efectivo"],[25.75,"tarjeta"],[25.75,"transferencia"]]);
  assert.equal(p[1].metodo,undefined);
});
function seccion(inicio,fin) {
  const a = html.indexOf(inicio), b = html.indexOf(fin,a);
  assert.ok(a>=0 && b>a); return html.slice(a,b);
}
test("fecha México y método de los movimientos legacy no inventan datos", () => {
  const ctx = {money:(n)=>"$"+n, escapeHtml:s=>String(s)};
  vm.createContext(ctx);
  vm.runInContext(seccion("    function historialFecha(","    function historialBoton(") + "\nthis.fecha = historialFecha; this.metodo = historialMetodo;",ctx);
  assert.equal(ctx.fecha(notas[0].pagos[0]),"11/12/2026");
  assert.equal(ctx.metodo(notas[0].pagos[0]),"Transferencia");
  assert.equal(ctx.fecha(notas[0].pagos[1]),"Fecha original no registrada");
  assert.equal(ctx.metodo(notas[0].pagos[1]),"No registrado");
  assert.equal(ctx.metodo({tipo:"AJUSTE",monto:-50}),"Ajuste / reverso");
});
test("modal nativo y controles distinguen historial de registro de pago", () => {
  assert.match(html, /<dialog[^>]*id="histDialog"[^>]*aria-labelledby="histT"/);
  assert.match(html, /<select id="payMethod"/);
  const onLista = seccion("    function onLista(","    function openPay(");
  assert.ok(onLista.indexOf("data-hist") < onLista.indexOf("data-pay"));
  assert.match(onLista, /openHistorial\([^)]*\);\s*return;/);
  assert.match(html, /fetch\("\/api\/historial\/"\s*\+\s*encodeURIComponent\(id\)/);
});
