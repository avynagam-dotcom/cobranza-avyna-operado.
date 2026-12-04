"use strict";

// Teclado del celular (Netie, 4-dic-2026): al registrar un pago, el teclado
// numérico tapaba la tarjeta y no se veía el monto al teclear. Las ventanas
// tienen que medir solo el espacio visible arriba del teclado.

const { test } = require("node:test");
const assert = require("node:assert");
const fs = require("fs");
const path = require("path");
const vm = require("vm");

const SELECTOR = ".capa";
const html = fs.readFileSync(path.join(__dirname, "..", "public", "index.html"), "utf8");

function codigoTeclado() {
  const m = html.match(/<script id="teclado-celular">([\s\S]*?)<\/script>/);
  assert.ok(m, "falta el bloque <script id=\"teclado-celular\"> en public/index.html");
  return m[1];
}

function montar(vista) {
  const oyentes = {};
  const visual = Object.assign({ addEventListener: (ev, fn) => { (oyentes[ev] = oyentes[ev] || []).push(fn); } }, vista);
  const ventanas = [{ style: {} }, { style: {} }];
  const document = { querySelectorAll: (s) => (s === SELECTOR ? ventanas : []) };
  const window = { visualViewport: visual };
  vm.runInNewContext(codigoTeclado(), { window, document });
  return { visual, ventanas, disparar: (ev) => (oyentes[ev] || []).forEach((fn) => fn()) };
}

test("la ventana de pago está dentro de una ventana que se acomoda al teclado", () => {
  const clase = SELECTOR.slice(1);
  assert.match(html, new RegExp('id="overlayPay" class="' + clase + '"'));
});

test("al abrir el teclado la ventana mide solo lo visible arriba de él", () => {
  const t = montar({ height: 844, offsetTop: 0 });
  t.visual.height = 420;
  t.disparar("resize");
  for (const v of t.ventanas) {
    assert.strictEqual(v.style.height, "420px");
    assert.strictEqual(v.style.top, "0px");
  }
});

test("si el celular desplaza la página, la ventana la sigue", () => {
  const t = montar({ height: 420, offsetTop: 0 });
  t.visual.offsetTop = 130;
  t.disparar("scroll");
  for (const v of t.ventanas) assert.strictEqual(v.style.top, "130px");
});

test("al cerrar el teclado la ventana vuelve a ocupar toda la pantalla", () => {
  const t = montar({ height: 420, offsetTop: 0 });
  t.visual.height = 844;
  t.disparar("resize");
  for (const v of t.ventanas) assert.strictEqual(v.style.height, "844px");
});
