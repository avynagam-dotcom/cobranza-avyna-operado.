"use strict";
// Solo pruebas: se carga con `node -r` para simular que el disco falla al
// guardar notas.json (el rename atómico de persistence.saveDB lanza error).
const fs = require("fs");
const original = fs.renameSync;
fs.renameSync = function (from, to) {
  if (String(to).endsWith("notas.json")) throw new Error("disco lleno (simulado)");
  return original.apply(this, arguments);
};
