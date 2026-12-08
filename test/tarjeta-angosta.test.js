"use strict";

// Celular angosto (prueba con testers de IA, 8-dic-2026): en un iPhone SE la
// tarjeta de una nota liquidada cortaba el nombre y el monto («Salón l», «$3,72…»).
// Nombre y monto se leen completos; la etiqueta baja de renglón si no cabe.

const { test } = require("node:test");
const assert = require("node:assert");
const fs = require("fs");
const path = require("path");

const html = fs.readFileSync(path.join(__dirname, "..", "public", "index.html"), "utf8");
const reglas = (sel) => [...html.matchAll(new RegExp(sel.replace(/[.]/g, "\\.") + "[^{]*\\{([^}]*)\\}", "g"))].map((m) => m[1]).join(";");

test("nombre y monto de una nota liquidada no se cortan con puntos suspensivos", () => {
  assert.doesNotMatch(reglas(".nota.liq .cli"), /text-overflow:\s*ellipsis/);
  assert.doesNotMatch(reglas(".nota.liq .folio"), /text-overflow:\s*ellipsis/);
});

test("la tarjeta liquidada deja bajar la etiqueta a otro renglón", () => {
  assert.match(reglas(".nota.liq"), /flex-wrap:\s*wrap/);
});

test("en «Quién debe» el nombre de la clienta se lee completo", () => {
  assert.doesNotMatch(reglas(".nota.deb .deb-txt b"), /text-overflow:\s*ellipsis/);
});

test("el renglón de total y pagado de una nota no se corta", () => {
  assert.doesNotMatch(reglas(".folio"), /text-overflow:\s*ellipsis/);
});
