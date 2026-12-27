"use strict";
const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");
const html = fs.readFileSync(path.join(__dirname, "..", "public", "index.html"), "utf8");

function montar(cobrar) {
  const tbody = { previousElementSibling: { dataset: {}, innerHTML: "original" } };
  const tarjetas = {};
  const ctx = {
    tbody, tarjetas, search: { value: "" },
    money: n => "$" + n, iniciales: () => "CD", COLORES: ["#fff"],
    nombreCorto: n => n.cliente, diasVencido: () => 2, escapeHtml: s => s,
  };
  const inicio = html.indexOf("    function render(list, opts)");
  const fin = html.indexOf("\n    }\n", inicio);
  assert.ok(inicio >= 0 && fin > inicio);
  vm.runInNewContext(html.slice(inicio, fin + 6), ctx);
  const nota = { id: "nota-42", cliente: "Cliente demo", saldo: 1000, cobrarHoy: 500, motivoCobro: "Primer pago pendiente" };
  ctx.render([nota, {...nota, id:"nota-43", cobrarHoy:200}], cobrar ? { cobrar: true } : { deben: true });
  return { tbody, tarjetas };
}

test("Cobrar Hoy: toda tarjeta móvil es un botón nativo para la nota exacta", () => {
  const m = montar(true);
  for (const id of ["nota-42","nota-43"]) {
    assert.match(m.tarjetas.innerHTML, new RegExp('<button[^>]*class="nota deb[^"]*"[^>]*data-pay="'+id+'"'));
    assert.match(m.tbody.innerHTML, new RegExp('<tr[^>]*data-pay="'+id+'"'));
  }
  assert.equal((m.tarjetas.innerHTML.match(/<button\b/g) || []).length, 2);
  assert.match(m.tarjetas.innerHTML, /Registrar pago/);
});
test("Quién debe conserva su tarjeta original y su botón Cobrar", () => {
  const m = montar(false);
  assert.match(m.tarjetas.innerHTML, /^<article class="nota deb">/);
  assert.match(m.tarjetas.innerHTML, /<button[^>]*data-pay="nota-42">Cobrar<\/button>/);
  assert.match(m.tbody.innerHTML, /^<tr>/);
});
