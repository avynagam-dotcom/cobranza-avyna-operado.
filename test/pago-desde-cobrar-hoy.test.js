"use strict";
const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");
const html = fs.readFileSync(path.join(__dirname, "..", "public", "index.html"), "utf8");

function montar(cobrar, abono = 0) {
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
  const helpers = html.slice(html.indexOf("    function historialBoton("), html.indexOf("    function celdas("));
  vm.runInNewContext(helpers + "\n" + html.slice(inicio, fin + 6), ctx);
  const nota = { id: "nota-42", cliente: "Cliente demo", saldo: 1000, pagado: abono, cobrarHoy: 500, motivoCobro: abono ? "Abonó $100 · le faltan $500 para su primer pago" : "Primer pago pendiente" };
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

test("Cobrar Hoy y Quién debe muestran el abono como control separado del pago", () => {
  const cob = montar(true, 100), deuda = montar(false, 100);
  for (const m of [cob, deuda]) {
    assert.match(m.tbody.innerHTML, /data-hist="nota-42"[^>]*>Abonado \$100<\/button>/);
    assert.match(m.tarjetas.innerHTML, /data-hist="nota-42"[^>]*>Abonado \$100<\/button>/);
  }
  const tarjeta = cob.tarjetas.innerHTML.split('data-pay="nota-42"')[1];
  assert.ok(tarjeta.indexOf('</button>') < tarjeta.indexOf('data-hist="nota-42"'));
  assert.match(cob.tarjetas.innerHTML, /le faltan \$500 para su primer pago/);
});
