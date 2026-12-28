"use strict";

const { test, after } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { spawn } = require("node:child_process");
const { readNotaPDF, extractTotal, extractClient } = require("../utils/nota-pdf");

// Minimal PDF with independently positioned text fragments, in deliberately
// scrambled drawing order like Prosalon. No customer or production data.
function samplePDF(items) {
  const esc = s => s.replace(/[\\()]/g, "\\$&");
  const body = items.map(([x, y, text]) => `BT /F1 10 Tf 1 0 0 1 ${x} ${y} Tm (${esc(text)}) Tj ET\n`).join("");
  const objects = [
    "<< /Type /Catalog /Pages 2 0 R >>",
    "<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
    "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>",
    "<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
    `<< /Length ${Buffer.byteLength(body)} >>\nstream\n${body}endstream`,
  ];
  let pdf = "%PDF-1.4\n";
  const offsets = [0];
  objects.forEach((obj, i) => {
    offsets.push(Buffer.byteLength(pdf));
    pdf += `${i+1} 0 obj\n${obj}\nendobj\n`;
  });
  const xref = Buffer.byteLength(pdf);
  pdf += "xref\n0 6\n0000000000 65535 f \n" + offsets.slice(1).map(o => String(o).padStart(10, "0") + " 00000 n \n").join("") +
    `trailer\n<< /Size 6 /Root 1 0 R >>\nstartxref\n${xref}\n%%EOF\n`;
  return Buffer.from(pdf);
}

const sample = samplePDF([
  [450, 40, "TOTAL:"], [450, 90, "TOTAL PVP:"], [450, 110, "SUBTOTAL:"],
  [38, 670, "CLIENTE:"], [354, 670, "SALON:"], [93, 670.4, "Cliente Prueba"], [354, 670.4, "DISTRIBUIDOR:"],
  [428, 670.4, "Distribuidor Prueba"], [513, 91.5, "$9999.00"], [513, 111.5, "$2000.00"],
  [513, 41.5, "$2,566.00"], [448, 140, "TOTAL PRODUCTOS 99"]
]);
const incomplete = samplePDF([[38, 670, "CLIENTE:"], [93, 670.4, "Cliente Prueba"], [450, 90, "TOTAL PVP:"], [513, 91.5, "$9999.00"]]);

test("PDF Prosalon: recompone etiquetas y valores dibujados por separado; no toma subtotal, PVP o distribuidor", async () => {
  assert.deepEqual(await readNotaPDF(sample), { cliente: "Cliente Prueba", total: 2566 });
});

test("totales exactos, separadores decimales y de miles, texto ambiguo", () => {
  assert.equal(extractTotal("TOTAL: $2.566,50"), 2566.5);
  assert.equal(extractTotal("TOTAL: $2,566"), 2566);
  assert.equal(extractTotal("TOTAL PVP: $1000\nTOTAL PRODUCTOS 99\nSUBTOTAL: 123\nPrecio Total 120"), null);
  assert.equal(extractTotal("TOTAL: $100\nTOTAL: $200"), null);
  assert.equal(extractTotal("TOTAL A PAGAR: $2566.00\nTOTAL: $4000"), 2566);
  assert.equal(extractClient("CLIENTE: Cliente Prueba SALON:DISTRIBUIDOR: Distribuidor Prueba"), "Cliente Prueba");
  assert.equal(extractClient("CLIENTE: SALON:"), null);
});

const dir = fs.mkdtempSync(path.join(os.tmpdir(), "operado-pdf-upload-test-"));
const port = 5400 + Math.floor(Math.random() * 300);
const srv = spawn(process.execPath, [path.join(__dirname, "..", "server.js")], {
  env: { ...process.env, PORT: String(port), DATA_DIR: dir, AUTH_DISABLED: "1", ADMIN_USER: "", ADMIN_PASS: "" },
  stdio: "ignore",
});
after(() => { srv.kill(); fs.rmSync(dir, { recursive: true, force: true }); });

async function fetchLocal(ruta, options) {
  for (let i = 0; i < 50; i++) {
    try { return await fetch(`http://127.0.0.1:${port}${ruta}`, options); }
    catch (_) { await new Promise(r => setTimeout(r, 100)); }
  }
  throw new Error("El servidor de pruebas no arrancó");
}
async function upload(pdf, name) {
  const form = new FormData();
  form.append("pdf", new Blob([pdf], {type: "application/pdf"}), name);
  const response = await fetchLocal("/api/upload", { method: "POST", body: form });
  return { status: response.status, body: await response.json() };
}
async function notas() { return (await (await fetchLocal("/api/notas")).json()).notas; }

test("carga multipart como iPhone: nombre y total correctos; rechazo no crea ni reemplaza notas", async () => {
  const first = await upload(sample, "Nota de prueba.pdf");
  assert.equal(first.status, 200, JSON.stringify(first.body));
  assert.equal(first.body.ok, true);
  assert.equal(first.body.nota.cliente, "Cliente Prueba");
  assert.equal(first.body.nota.total, 2566);
  assert.equal(first.body.nota.saldo, 2566);
  const original = (await notas())[0];
  assert.equal(original.total, 2566);
  const uploadedFile = path.join(__dirname, "..", "uploads", original.filename);
  assert.deepEqual(fs.readFileSync(uploadedFile), sample);
  const invalidNew = await upload(incomplete, "Nota incompleta.pdf");
  assert.equal(invalidNew.status, 422);
  assert.equal(invalidNew.body.ok, false);
  const invalidReplacement = await upload(incomplete, "Nota de prueba.pdf");
  assert.equal(invalidReplacement.status, 422);
  assert.equal(invalidReplacement.body.ok, false);
  const corrupt = await upload(Buffer.from("No es un PDF"), "Corrupto.pdf");
  assert.equal(corrupt.status, 422);
  assert.equal(corrupt.body.ok, false);
  const afterRejection = await notas();
  assert.equal(afterRejection.length, 1);
  assert.equal(afterRejection[0].id, original.id);
  assert.equal(afterRejection[0].cliente, original.cliente);
  assert.equal(afterRejection[0].total, original.total);
  assert.deepEqual(fs.readFileSync(uploadedFile), sample);
  const replaced = await upload(sample, "Nota de prueba.pdf");
  assert.equal(replaced.body.replaced, true);
  assert.equal(replaced.body.nota.id, original.id);
  fs.rmSync(uploadedFile);
});
