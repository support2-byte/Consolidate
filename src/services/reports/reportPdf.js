import PDFDocument from "pdfkit";
import { RGSL_LOGO, fmtStamp } from "./reportTemplate.js";

const INK = "#263c30";
const MUTED = "#65746a";
const LINE = "#e1e9df";
const GREEN = "#287b52";
const ORANGE = "#995319";
const ORANGE_BG = "#fff0df";
const ORANGE_LINE = "#f5d8b9";
const TILE_BG = "#eaf5e9";
const TILE_LINE = "#dce9dc";
const HEAD_BG = "#e3f3e7";
const HEAD_INK = "#286343";
const HEAD_LINE = "#b9d9bf";
const STRIPE = "#fafcf9";

const M = 28;
const PAGE_W = 841.89;
const PAGE_H = 595.28;
const W = PAGE_W - M * 2;
const BOTTOM = PAGE_H - 36;
const PAD = 6;

let logoCache = null;
const loadLogo = async (url) => {
  if (logoCache && logoCache.url === url) return logoCache.buf;
  try {
    const res = await fetch(url, { signal: AbortSignal.timeout(6000) });
    if (!res.ok) throw new Error(String(res.status));
    const buf = Buffer.from(await res.arrayBuffer());
    logoCache = { url, buf };
    return buf;
  } catch {
    return null;
  }
};

const style = (l) => {
  switch (l.cls) {
    case "cons":
      return { bold: true, color: GREEN, size: 10 };
    case "order":
      return { bold: true, color: INK, size: 9.5 };
    case "small":
      return { color: MUTED, size: 7.5 };
    case "late":
      return { bold: true, color: ORANGE, size: 8.5 };
    case "red":
      return { bold: true, color: "#c62828", size: 8.5 };
    case "free":
      return { bold: true, color: GREEN, size: 8.5 };
    default:
      return { bold: !!l.bold, color: INK, size: 8.5 };
  }
};

const setFont = (doc, s) =>
  doc.font(s.bold ? "Helvetica-Bold" : "Helvetica").fontSize(s.size);

export const renderReportPdf = async (spec, { logoUrl = RGSL_LOGO } = {}) => {
  const cols = spec.columns;
  const logo = await loadLogo(logoUrl);
  const doc = new PDFDocument({
    size: "A4",
    layout: "landscape",
    margins: { top: M, left: M, right: M, bottom: 0 },
    bufferPages: true,
    info: { Title: spec.title, Author: "Royal Gulf Shipping & Logistics LLC" },
  });
  const chunks = [];
  doc.on("data", (c) => chunks.push(c));
  const done = new Promise((resolve, reject) => {
    doc.on("end", () => resolve(Buffer.concat(chunks)));
    doc.on("error", reject);
  });

  let y = M;
  const brandText = () =>
    doc
      .font("Helvetica-Bold")
      .fontSize(14)
      .fillColor(GREEN)
      .text("Royal Gulf Shipping & Logistics", M, y + 10);
  if (logo) {
    try {
      doc.image(logo, M, y, { height: 40 });
    } catch {
      brandText();
    }
  } else {
    brandText();
  }
  doc
    .font("Helvetica-Bold")
    .fontSize(8.5)
    .fillColor(GREEN)
    .text(spec.kicker || "DAILY MANAGEMENT REPORT", M, y + 4, {
      width: W,
      align: "right",
    });
  doc.font("Helvetica").fontSize(9).fillColor(MUTED);
  doc.text(fmtStamp(spec.generatedAt), M, y + 17, { width: W, align: "right" });
  if (spec.warehouseLabel) {
    doc.text(spec.warehouseLabel, M, y + 30, { width: W, align: "right" });
  }
  y += 50;
  doc
    .moveTo(M, y)
    .lineTo(M + W, y)
    .lineWidth(0.6)
    .strokeColor(LINE)
    .stroke();
  y += 12;

  doc
    .font("Helvetica-Bold")
    .fontSize(18)
    .fillColor(GREEN)
    .text(spec.title, M, y);
  y += 24;
  doc
    .font("Helvetica")
    .fontSize(9.5)
    .fillColor(MUTED)
    .text(spec.subtitle, M, y);
  y += 20;

  const gap = 8;
  const tw = (W - gap * 5) / 6;
  spec.tiles.forEach((t, i) => {
    const x = M + i * (tw + gap);
    doc
      .roundedRect(x, y, tw, 46, 4)
      .lineWidth(0.8)
      .fillAndStroke(
        t.warn ? ORANGE_BG : TILE_BG,
        t.warn ? ORANGE_LINE : TILE_LINE,
      );
    doc
      .font("Helvetica")
      .fontSize(8)
      .fillColor(MUTED)
      .text(t.label, x + 9, y + 8, { width: tw - 18, lineBreak: false });
    doc
      .font("Helvetica-Bold")
      .fontSize(14)
      .fillColor(GREEN)
      .text(t.value, x + 9, y + 24, { width: tw - 18, lineBreak: false });
  });
  y += 46 + 16;

  const drawHeader = () => {
    const hh = 26;
    doc.rect(M, y, W, hh).fill(HEAD_BG);
    let x = M;
    cols.forEach((c) => {
      doc
        .font("Helvetica-Bold")
        .fontSize(7)
        .fillColor(HEAD_INK)
        .text(c.label.replace("\n", " ").toUpperCase(), x + PAD, y + 5, {
          width: c.w - PAD * 2,
          align:
            c.align === "num"
              ? "right"
              : c.align === "center"
                ? "center"
                : "left",
          height: hh - 6,
          ellipsis: false,
        });
      x += c.w;
    });
    doc
      .moveTo(M, y + hh)
      .lineTo(M + W, y + hh)
      .lineWidth(1.2)
      .strokeColor(HEAD_LINE)
      .stroke();
    y += hh;
  };

  if (!spec.rows.length) {
    doc.roundedRect(M, y, W, 60, 6).lineWidth(0.8).stroke(LINE);
    doc
      .font("Helvetica")
      .fontSize(11)
      .fillColor(MUTED)
      .text(spec.emptyText, M, y + 24, { width: W, align: "center" });
    y += 76;
  } else {
    drawHeader();
    spec.rows.forEach((cells, ri) => {
      const heights = cells.map((lines, ci) => {
        let h = 0;
        for (const l of lines) {
          setFont(doc, style(l));
          h += doc.heightOfString(l.t, { width: cols[ci].w - PAD * 2 }) + 1.5;
        }
        return h;
      });
      const rowH = Math.max(...heights) + 12;
      if (y + rowH > BOTTOM) {
        doc.addPage();
        y = M;
        drawHeader();
      }
      if (ri % 2 === 1) doc.rect(M, y, W, rowH).fill(STRIPE);
      let x = M;
      cells.forEach((lines, ci) => {
        let cy = y + 6;
        const align =
          cols[ci].align === "num"
            ? "right"
            : cols[ci].align === "center"
              ? "center"
              : "left";
        for (const l of lines) {
          const s = style(l);
          setFont(doc, s).fillColor(s.color);
          doc.text(l.t, x + PAD, cy, { width: cols[ci].w - PAD * 2, align });
          cy += doc.heightOfString(l.t, { width: cols[ci].w - PAD * 2 }) + 1.5;
        }
        x += cols[ci].w;
      });
      doc
        .moveTo(M, y + rowH)
        .lineTo(M + W, y + rowH)
        .lineWidth(0.5)
        .strokeColor(LINE)
        .stroke();
      y += rowH;
    });

    if (spec.totalCells) {
      if (y + 26 > BOTTOM) {
        doc.addPage();
        y = M;
      }
      doc.rect(M, y, W, 24).fill(HEAD_BG);
      doc
        .font("Helvetica-Bold")
        .fontSize(9)
        .fillColor(INK)
        .text(spec.totalLabel, M + PAD, y + 8, {
          width: 300,
          lineBreak: false,
        });
      let x = M;
      cols.forEach((c, i) => {
        const v = spec.totalCells[i];
        if (v != null)
          doc.text(v, x + PAD, y + 8, {
            width: c.w - PAD * 2,
            align: "right",
            lineBreak: false,
          });
        x += c.w;
      });
      y += 24 + 16;
    }

    if (spec.box) {
      const boxW = 270;
      const boxH = 22 + spec.box.lines.length * 18 + 30;
      if (y + boxH > BOTTOM) {
        doc.addPage();
        y = M;
      }
      const bx = M + W - boxW;
      doc.roundedRect(bx, y, boxW, boxH, 5).lineWidth(0.8).stroke(LINE);
      doc.rect(bx + 0.4, y + 0.4, boxW - 0.8, 20).fill(ORANGE_BG);
      doc
        .font("Helvetica-Bold")
        .fontSize(9)
        .fillColor(INK)
        .text(spec.box.heading, bx + 12, y + 6, { lineBreak: false });
      let ly = y + 28;
      spec.box.lines.forEach(([a, b]) => {
        doc
          .font("Helvetica")
          .fontSize(9)
          .fillColor(INK)
          .text(a, bx + 12, ly, { lineBreak: false });
        doc.font("Helvetica-Bold").text(b, bx + 12, ly, {
          width: boxW - 24,
          align: "right",
          lineBreak: false,
        });
        ly += 18;
      });
      doc.rect(bx + 0.4, ly + 1, boxW - 0.8, 27).fill(HEAD_BG);
      doc
        .font("Helvetica-Bold")
        .fontSize(12)
        .fillColor("#21633e")
        .text(spec.box.grandLabel, bx + 12, ly + 8, { lineBreak: false });
      doc.text(spec.box.grandValue, bx + 12, ly + 8, {
        width: boxW - 24,
        align: "right",
        lineBreak: false,
      });
      y += boxH + 12;
    }
  }

  doc.font("Helvetica").fontSize(8).fillColor(MUTED);
  const nh = doc.heightOfString(spec.footnote, { width: W });
  if (y + nh > BOTTOM) {
    doc.addPage();
    y = M;
  }
  doc.text(spec.footnote, M, y, { width: W });

  const range = doc.bufferedPageRange();
  for (let i = range.start; i < range.start + range.count; i++) {
    doc.switchToPage(i);
    doc.font("Helvetica").fontSize(8).fillColor(MUTED);
    doc.text(
      "Royal Gulf Shipping & Logistics LLC | Internal management report",
      M,
      PAGE_H - 24,
      { width: W / 2, align: "left", lineBreak: false },
    );
    doc.text(`Page ${i + 1} of ${range.count}`, M + W / 2, PAGE_H - 24, {
      width: W / 2,
      align: "right",
      lineBreak: false,
    });
  }

  doc.end();
  return done;
};
