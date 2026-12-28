"use strict";

const pdfParse = require("pdf-parse");

// PDF text items are emitted in stream (drawing) order, not reading order.
// In Prosalon, the labels and values are drawn in separate passes, and even
// share slightly different baselines (e.g. TOTAL and its amount). Reassemble
// each visual row before looking for the invoice fields.
async function renderRows(page) {
  const content = await page.getTextContent({ normalizeWhitespace: true, disableCombineTextItems: false });
  const items = content.items.filter(i => i.str.trim() && Number.isFinite(i.transform[4]) && Number.isFinite(i.transform[5]));
  items.sort((a, b) => b.transform[5] - a.transform[5] || a.transform[4] - b.transform[4]);
  const rows = [];
  for (const item of items) {
    let row = rows[rows.length - 1];
    if (!row || row.y - item.transform[5] > 2.5) {
      row = { y: item.transform[5], items: [] };
      rows.push(row);
    }
    row.items.push(item);
  }
  return rows.map(row => row.items.sort((a, b) => a.transform[4] - b.transform[4])
    .map((item, index, all) => {
      const prev = all[index - 1];
      const gap = prev ? item.transform[4] - (prev.transform[4] + prev.width) : 0;
      return (prev && gap > 1.5 ? " " : "") + item.str;
    }).join("")).join("\n");
}

function parseMoney(raw) {
  const s = String(raw).replace(/\s/g, "");
  if (/^\d+$/.test(s)) return Number(s);
  // Thousands separator alone (1,453) is not a decimal separator.
  if (/^\d{1,3}(?:,\d{3})+$/.test(s) || /^\d{1,3}(?:\.\d{3})+$/.test(s)) {
    return Number(s.replace(/[.,]/g, ""));
  }
  if (/^(?:\d+|\d{1,3}(?:,\d{3})+)\.\d{1,2}$/.test(s)) return Number(s.replace(/,/g, ""));
  if (/^(?:\d+|\d{1,3}(?:\.\d{3})+),\d{1,2}$/.test(s)) return Number(s.replace(/\./g, "").replace(",", "."));
  return null;
}

function extractTotal(text) {
  // Ignore subtotal, total de productos, total PVP and boilerplate. Don't take
  // the maximum amount of unrelated fields, or join digits across lines.
  const patterns = [
    /(?:^|\s)TOTAL\s+A\s+PAGAR\s*(?:[:\-]\s*|\s+)\$?\s*([0-9][0-9.,]*)(?![0-9.,])/gi,
    /(?:^|\s)IMPORTE\s+TOTAL\s*(?:[:\-]\s*|\s+)\$?\s*([0-9][0-9.,]*)(?![0-9.,])/gi,
    /(?:^|\s)TOTAL\s*(?:[:\-]\s*|\s+)\$?\s*([0-9][0-9.,]*)(?![0-9.,])/gi,
  ];
  const lines = text.split(/\r?\n/).map(line => line.trim());
  for (const pattern of patterns) {
    const amounts = new Set();
    for (const line of lines) {
      // A product table's Precio Total must not become the invoice total.
      // Likewise, text-only labels at the end of an unrelated row.
      if (/PRECIO\s+TOTAL\b/i.test(line)) continue;
      for (const m of line.matchAll(pattern)) {
        if (/\b(?:SUB|IMPORTE)\s*$/i.test(line.slice(0, m.index))) continue;
        const val = parseMoney(m[1]);
        if (typeof val === "number" && Number.isFinite(val) && val >= 0) amounts.add(val);
      }
    }
    if (amounts.size > 0) return amounts.size === 1 ? amounts.values().next().value : null;
  }
  return null;
}

function cleanClient(raw) {
  const value = String(raw || "").split(/\b(?:SAL[ÓO]N|DISTRIBUIDOR|RFC|FECHA|FOLIO|TOTAL|SUBTOTAL|DIRECCI[ÓO]N|TEL[ÉE]FONO|BODEGA)\s*[:\-]/i)[0].trim();
  return value.length >= 3 && /[\p{L}]/u.test(value) &&
    !/^(?:RFC|FECHA|FOLIO|TOTAL|SUBTOTAL|SAL[ÓO]N|DISTRIBUIDOR|DIRECCI[ÓO]N|TEL[ÉE]FONO|BODEGA|CLIENTE|NOMBRE)$/i.test(value) ? value : null;
}

function extractClient(text) {
  const lines = text.split(/\r?\n/).map(line => line.trim()).filter(Boolean);
  for (const label of ["CLIENTE", "RAZ[ÓO]N\\s+SOCIAL", "NOMBRE"]) {
    const pattern = new RegExp("(?:^|\\s)" + label + "\\s*[:\\-]\\s*(.+)$", "i");
    for (const line of lines) {
      const m = line.match(pattern);
      const value = m && cleanClient(m[1]);
      if (value) return value;
    }
  }
  for (let i = 0; i + 1 < lines.length; i++) {
    if (/^(?:CLIENTE|NOMBRE|RAZ[ÓO]N\s+SOCIAL)\s*[:\-]?$/i.test(lines[i])) {
      const value = cleanClient(lines[i + 1]);
      if (value) return value;
    }
  }
  for (const line of lines) {
    const m = line.match(/^(\d{4,})\s*[-–—]\s*(.+)$/);
    const value = m && cleanClient(m[2]);
    if (value) return `${m[1]} - ${value}`;
  }
  return null;
}

async function readNotaPDF(buffer) {
  // Multer may hand us a pooled Buffer with a non-zero byteOffset. Old
  // PDF.js reads the underlying ArrayBuffer, so pass an exact-length copy.
  const result = await pdfParse(Uint8Array.from(buffer), { pagerender: renderRows });
  const text = result.text || "";
  return { cliente: extractClient(text), total: extractTotal(text) };
}

module.exports = { readNotaPDF, renderRows, extractClient, extractTotal };
