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
  const tw = (W - gap * (spec.tiles.length - 1)) / spec.tiles.length;
  if (spec.summary) {
    const sm = spec.summary;
    const RH = 20;
    const NW = 84;
    const SW = W - NW * 5;
    if (y + RH * (sm.rows.length + 2) + 24 > BOTTOM) {
      doc.addPage();
      y = M;
    }
    doc
      .font("Helvetica-Bold")
      .fontSize(10)
      .fillColor(GREEN)
      .text(sm.title, M, y, { lineBreak: false });
    y += 16;
    doc.rect(M, y, W, RH).fill(HEAD_BG);
    sm.columns.forEach((c, i) => {
      const cx = i === 0 ? M : M + SW + (i - 1) * NW;
      doc
        .font("Helvetica-Bold")
        .fontSize(7)
        .fillColor(HEAD_INK)
        .text(c.toUpperCase(), cx + PAD, y + 7, {
          width: (i === 0 ? SW : NW) - PAD * 2,
          align: i === 0 ? "left" : "right",
          lineBreak: false,
        });
    });
    y += RH;
    const drawSum = (row, bold, last) => {
      if (bold) doc.rect(M, y, W, RH).fill(HEAD_BG);
      row.forEach((c, i) => {
        const cx = i === 0 ? M : M + SW + (i - 1) * NW;
        const late = i === 5 && c !== "0";
        doc
          .font(bold || i === 0 ? "Helvetica-Bold" : "Helvetica")
          .fontSize(9)
          .fillColor(late ? "#c62828" : INK)
          .text(c, cx + PAD, y + 6, {
            width: (i === 0 ? SW : NW) - PAD * 2,
            align: i === 0 ? "left" : "right",
            lineBreak: false,
          });
      });
      if (!last) {
        doc
          .moveTo(M, y + RH)
          .lineTo(M + W, y + RH)
          .lineWidth(0.5)
          .strokeColor(LINE)
          .stroke();
      }
      y += RH;
    };
    sm.rows.forEach((r) => drawSum(r, false, false));
    drawSum(sm.total, true, true);
    y += 16;
  }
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
  if (spec.tiles.length) y += 46 + 16;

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

  const isBlocks = spec.layout === "blocks";
  if (isBlocks ? !spec.blocks.length : !spec.rows.length) {
    doc.roundedRect(M, y, W, 60, 6).lineWidth(0.8).stroke(LINE);
    doc
      .font("Helvetica")
      .fontSize(11)
      .fillColor(MUTED)
      .text(spec.emptyText, M, y + 24, { width: W, align: "center" });
    y += 76;
  } else if (isBlocks) {
    const FR = [0.24, 0.2, 0.22, 0.18, 0.16];
    const IN = 8;
    const PW = (W - IN * 3) / 2;
    const ARW = 18;
    const LH = 11.5;
    const flow = (parts, w) => {
      doc.font("Helvetica").fontSize(8.5);
      const items = [];
      let x = 0;
      let line = 0;
      parts.forEach((p, i) => {
        const pw = doc.widthOfString(p);
        if (i > 0) {
          if (x + ARW + pw > w && x > 0) {
            line += 1;
            x = 0;
          }
          items.push({ a: true, x, line });
          x += ARW;
        }
        items.push({ t: p, x, line });
        x += pw;
      });
      return { items, lines: line + 1 };
    };
    const kvH = (v, w, lbl, parts) => {
      if (parts) return flow(parts, w - lbl).lines * LH + 2;
      doc.font("Helvetica").fontSize(8.5);
      return Math.max(10, doc.heightOfString(v, { width: w - lbl })) + 2;
    };
    const personH = (p, w) => {
      doc.font("Helvetica-Bold").fontSize(9.5);
      return (
        doc.heightOfString(p.name, { width: w }) +
        3 +
        p.lines.reduce((a, l) => a + kvH(l.v, w, 62), 0)
      );
    };
    const partyH = (box, w) =>
      18 + box.people.reduce((a, p) => a + personH(p, w - 16) + 6, 0);
    const drawKv = (k, v, x, yy, w, lbl, parts) => {
      doc
        .font("Helvetica")
        .fontSize(7)
        .fillColor(MUTED)
        .text(k.toUpperCase(), x, yy + 1.5, {
          width: lbl - 4,
          lineBreak: false,
        });
      if (parts) {
        const f = flow(parts, w - lbl);
        f.items.forEach((it) => {
          const ix = x + lbl + it.x;
          const iy = yy + it.line * LH;
          if (it.a) {
            const cy = iy + 4.8;
            doc
              .moveTo(ix + 3, cy)
              .lineTo(ix + ARW - 4, cy)
              .lineWidth(0.9)
              .strokeColor(GREEN)
              .stroke();
            doc
              .moveTo(ix + ARW - 3, cy)
              .lineTo(ix + ARW - 7.5, cy - 2.6)
              .lineTo(ix + ARW - 7.5, cy + 2.6)
              .closePath()
              .fill(GREEN);
          } else {
            doc
              .font("Helvetica")
              .fontSize(8.5)
              .fillColor(INK)
              .text(it.t, ix, iy, { lineBreak: false });
          }
        });
        return kvH(v, w, lbl, parts);
      }
      doc
        .font("Helvetica")
        .fontSize(8.5)
        .fillColor(INK)
        .text(v, x + lbl, yy, { width: w - lbl });
      return kvH(v, w, lbl);
    };

    spec.blocks.forEach((b) => {
      const hx = [];
      let ax = M;
      b.head.forEach((h, i) => {
        hx.push([ax, W * FR[i]]);
        ax += W * FR[i];
      });
      const headH =
        Math.max(
          ...b.head.map((h, i) => {
            let t = 0;
            h.lines.forEach((l) => {
              setFont(doc, style(l));
              t += doc.heightOfString(l.t, { width: hx[i][1] - PAD * 2 }) + 1.5;
            });
            return t;
          }),
        ) + 20;
      const partiesH = Math.max(...b.parties.map((p) => partyH(p, PW)));
      const factRows = [];
      for (let i = 0; i < b.facts.length; i += 2)
        factRows.push(b.facts.slice(i, i + 2));
      const rowHs = factRows.map((row) =>
        Math.max(...row.map(([, v, parts]) => kvH(v, PW, 70, parts))),
      );
      const factsH = rowHs.length ? rowHs.reduce((a, c) => a + c, 0) + 4 : 0;
      const total = headH + IN + partiesH + (factsH ? IN + factsH : 0) + IN;

      if (y + total > BOTTOM) {
        doc.addPage();
        y = M;
      }

      doc.roundedRect(M, y, W, total, 5).lineWidth(0.8).stroke(LINE);
      doc.rect(M + 0.4, y + 0.4, W - 0.8, headH).fill(HEAD_BG);
      b.head.forEach((h, i) => {
        const [hxx, hw] = hx[i];
        doc
          .font("Helvetica-Bold")
          .fontSize(6.5)
          .fillColor(HEAD_INK)
          .text(h.label.toUpperCase(), hxx + PAD, y + 5, {
            width: hw - PAD * 2,
            lineBreak: false,
          });
        let cy = y + 16;
        h.lines.forEach((l) => {
          const st = style(l);
          setFont(doc, st).fillColor(st.color);
          doc.text(l.t, hxx + PAD, cy, { width: hw - PAD * 2 });
          cy += doc.heightOfString(l.t, { width: hw - PAD * 2 }) + 1.5;
        });
      });

      const py = y + headH + IN;
      b.parties.forEach((box, i) => {
        const px = M + IN + i * (PW + IN);
        doc
          .roundedRect(px, py, PW, partiesH, 3)
          .lineWidth(0.6)
          .fillAndStroke(STRIPE, LINE);
        doc
          .font("Helvetica-Bold")
          .fontSize(7)
          .fillColor(GREEN)
          .text(box.title.toUpperCase(), px + 8, py + 6, {
            width: PW - 16,
            lineBreak: false,
          });
        let cy = py + 18;
        box.people.forEach((p, pi) => {
          if (pi > 0) {
            doc
              .moveTo(px + 8, cy - 3)
              .lineTo(px + PW - 8, cy - 3)
              .lineWidth(0.4)
              .strokeColor(LINE)
              .stroke();
          }
          doc
            .font("Helvetica-Bold")
            .fontSize(9.5)
            .fillColor(INK)
            .text(p.name, px + 8, cy, { width: PW - 16 });
          let ly = cy + doc.heightOfString(p.name, { width: PW - 16 }) + 3;
          p.lines.forEach((l) => {
            ly += drawKv(l.k, l.v, px + 8, ly, PW - 16, 62);
          });
          cy = ly + 6;
        });
      });

      let fy = py + partiesH + IN;
      factRows.forEach((row, ri) => {
        row.forEach(([k, v, parts], ci) => {
          drawKv(k, v, M + IN + ci * (PW + IN), fy, PW, 70, parts);
        });
        fy += rowHs[ri];
      });

      y += total + 8;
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
      doc.text(spec.totalCells.join("     "), M + PAD, y + 8, {
        width: W - PAD * 2,
        align: "right",
        lineBreak: false,
      });
      y += 24 + 16;
    }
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
