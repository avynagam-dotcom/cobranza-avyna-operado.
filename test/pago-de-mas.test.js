"use strict";

// Pago mayor al saldo (prueba con testers de IA, 8-dic-2026): se podía guardar
// 5,000 sobre un saldo de 2,993 sin ningún aviso. Ahora la tarjeta avisa cuánto
// sobra y pide tocar Guardar otra vez para registrarlo como saldo a favor.

const { test } = require("node:test");
const assert = require("node:assert");
const fs = require("fs");
const path = require("path");
const vm = require("vm");

const html = fs.readFileSync(path.join(__dirname, "..", "public", "index.html"), "utf8");

function aviso() {
  const m = html.match(/<script id="pago-de-mas">([\s\S]*?)<\/script>/);
  assert.ok(m, "falta el bloque <script id=\"pago-de-mas\"> en public/index.html");
  const window = {};
  vm.runInNewContext(m[1], { window });
  assert.strictEqual(typeof window.avisoPagoDeMas, "function");
  return window.avisoPagoDeMas;
}

test("un pago mayor al saldo da un aviso con lo que sobra", () => {
  const msg = aviso()(5000, 2993);
  assert.match(msg, /\$2,007/);
  assert.match(msg, /\$2,993/);
});

test("un pago igual o menor al saldo no avisa", () => {
  const f = aviso();
  assert.strictEqual(f(2993, 2993), "");
  assert.strictEqual(f(500, 2993), "");
});

test("un ajuste negativo o una nota sin saldo conocido no avisa", () => {
  const f = aviso();
  assert.strictEqual(f(-100, 0), "");
  assert.strictEqual(f(500, null), "");
});

test("Guardar pago revisa el aviso antes de mandar el pago", () => {
  const i = html.indexOf('savePay.addEventListener("click"');
  assert.ok(i > 0);
  const cuerpo = html.slice(i, html.indexOf('fetch("/api/pago"', i));
  assert.match(cuerpo, /avisoPagoDeMas\(/);
});
