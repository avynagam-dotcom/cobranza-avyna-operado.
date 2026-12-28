"use strict";

const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

const html = fs.readFileSync(path.join(__dirname, "..", "public", "index.html"), "utf8");
function seccion(inicio, fin) {
  const a = html.indexOf(inicio);
  const b = html.indexOf(fin, a);
  assert.ok(a >= 0 && b > a, `Falta la sección ${inicio}`);
  return html.slice(a, b);
}
const codigo = [
  seccion("function money(", "function escapeHtml("),
  seccion("const calendarioCobroMX", "function diasVencido("),
].join("\n");
const ctx = {};
vm.createContext(ctx);
vm.runInContext(codigo + "\nthis.notasParaCobrarHoy = notasParaCobrarHoy;", ctx);

const ahora = new Date("2026-12-28T18:00:00Z");
const futuro = "2027-01-04T18:00:00Z";
const hoy = "2026-12-28T18:00:00Z";
const nota = (id, total, saldo, dueAt = futuro) => ({
  id, tipo: "pedido", total, saldo, dueAt, deliveredAt: "2026-12-20T18:00:00Z",
});

test("Cobrar Hoy prioriza vencimientos, luego primeros pagos íntegros y finalmente parciales", () => {
  const entradas = [
    nota("parcial-grande", 10000, 9900),
    nota("primero-chico", 1600, 1600),
    nota("vence-chico", 500, 500, hoy),
    nota("parcial-chico", 4000, 3000),
    nota("vence-grande", 800, 800, hoy),
    nota("primero-grande", 2400, 2400),
  ];
  const ordenadas = ctx.notasParaCobrarHoy(entradas, ahora);
  assert.deepEqual(Array.from(ordenadas, n => n.id), [
    "vence-grande", "vence-chico",
    "primero-grande", "primero-chico",
    "parcial-grande", "parcial-chico",
  ]);
  assert.deepEqual(Array.from(ordenadas, n => n.cobrarHoy), [800, 500, 1200, 800, 4900, 1000]);
  assert.equal(ordenadas[0].motivoCobro, "Vence hoy");
  assert.equal(ordenadas[2].motivoCobro, "Primer pago pendiente");
  assert.equal(ordenadas[4].motivoCobro, "Abonó $100 · le faltan $4,900 para su primer pago");
});

test("Cobrar Hoy conserva vencimiento de hoy por encima del avance del primer pago", () => {
  const parcialQueVence = nota("parcial-vence", 4000, 3000, hoy);
  const [resultado] = ctx.notasParaCobrarHoy([parcialQueVence], ahora);
  assert.equal(resultado.cobrarHoy, 3000);
  assert.equal(resultado.motivoCobro, "Vence hoy");
});

test("no agrega notas ya vencidas, liquidadas, sin entrega ni regalos", () => {
  const entradas = [
    nota("vencida", 4000, 4000, "2026-12-27T18:00:00Z"),
    nota("sin-saldo", 4000, 0),
    { ...nota("sin-entrega", 4000, 4000), deliveredAt: null },
    { ...nota("bonificacion", 4000, 4000), tipo: "bonificacion" },
    nota("primer-pago-cubierto", 4000, 2000),
  ];
  assert.equal(ctx.notasParaCobrarHoy(entradas, ahora).length, 0);
});
