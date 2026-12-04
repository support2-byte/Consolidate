import pool from "../../db/pool.js";
import logger from "../../services/logger.js";
import {
  generateRfdReport,
  generateCollectionsReport,
} from "./report.service.js";
import {
  syncInvoicesForOrder,
  mapWithLimit,
} from "../zoho-invoices/zoho-invoice.controller.js";
import { renderReportHtml } from "../../services/reportTemplate.js";
import { renderReportPdf } from "../../services/reportPdf.js";
import {
  rfdSpec,
  collectionsSpec,
  collectedSpec,
  dueSpec,
} from "../../services/reportSpecs.js";
import {
  sendReportEmail,
  getReportRecipients,
  getReportCc,
  getReportDubaiRecipients,
  getReportKarachiRecipients,
} from "../../services/reportMailer.js";

export const REPORTS = {
  rfd: { tag: "RFD-REPORT", generate: generateRfdReport, toSpec: rfdSpec },
  collections: {
    tag: "COLLECTIONS-REPORT",
    generate: generateCollectionsReport,
    toSpec: collectionsSpec,
  },
  collected: {
    tag: "COLLECTED-REPORT",
    generate: (now, o = {}) =>
      generateCollectionsReport(now, { ...o, view: "collected" }),
    toSpec: collectedSpec,
  },
  due: {
    tag: "DUE-REPORT",
    generate: (now, o = {}) =>
      generateCollectionsReport(now, { ...o, view: "due" }),
    toSpec: dueSpec,
  },
};

// Dubai gets the two original reports only (Karachi: Outstanding only)
const DUBAI_KEYS = ["rfd", "collections"];

const opts = () => ({
  warehouseLabel: process.env.RFD_REPORT_WAREHOUSE_LABEL || "Dubai warehouse",
});

/**
 * Brings the stored Zoho invoices up to date before a report is built, but
 * only for the orders the reports will list, using the same per-order Zoho
 * lookup as the Finance page (custom field "Order Number": the form number,
 * including part letters such as 1234A / 1234B). The whole Zoho invoice list is
 * never downloaded.
 *
 * To keep API usage low an order is only checked when it can still change:
 *   - it has no stored invoice yet, or
 *   - one of its stored invoices is a draft or has a balance due.
 * Fully paid orders are skipped. An order checked in the last
 * REPORT_SYNC_TTL_MIN minutes (default 30) is not checked again.
 * A time budget stops the sync early; the report then uses what is stored.
 */
// how far back released orders are still checked for a balance due (days)
const DUE_LOOKBACK_DAYS = Math.max(
  1,
  Number(process.env.REPORT_DUE_LOOKBACK_DAYS) || 365,
);
const FORM_TTL_MS =
  Math.max(1, Number(process.env.REPORT_SYNC_TTL_MIN) || 30) * 60_000;
const formSyncedAt = new Map();
let syncRun = null;

const SYNC_FORMS_SQL = `
  WITH listed AS (
    SELECT DISTINCT o.id AS order_id, btrim(o.rgl_booking_number) AS form
      FROM order_items oi
      JOIN orders o ON o.id = oi.order_id
     WHERE btrim(COALESCE(o.rgl_booking_number, '')) <> ''
       AND COALESCE(oi.remaining_qty, oi.total_number, 0) > 0
       AND (
         COALESCE(NULLIF(oi.status, ''), oi.consignment_status, '') = 'Ready for Delivery'
         OR EXISTS (
           SELECT 1
             FROM container_assignment_history h
             JOIN consignments c ON c.id = h.consignment_id
            WHERE h.detail_id = oi.id AND h.action_type = 'ASSIGN'
              AND c.status = 'Ready for Delivery'
         )
       )
    UNION
    SELECT DISTINCT o.id, btrim(o.rgl_booking_number)
      FROM order_collections oc
      JOIN orders o ON o.id = oc.order_id
     WHERE btrim(COALESCE(o.rgl_booking_number, '')) <> ''
       AND (oc.created_at AT TIME ZONE 'Asia/Dubai')::date
           >= (NOW() AT TIME ZONE 'Asia/Dubai')::date - $1::int
  ),
  keyed AS (
    SELECT DISTINCT regexp_replace(lower(form), '[a-z]+$', '') AS k,
           regexp_replace(form, '[A-Za-z]+$', '') AS form
      FROM listed
  )
  SELECT k.form,
         EXISTS (
           SELECT 1 FROM zoho_invoices z
            WHERE regexp_replace(lower(btrim(z.order_number)), '[a-z]+$', '') = k.k
              AND COALESCE(z.status, '') <> 'void'
         ) AS has_invoice,
         EXISTS (
           SELECT 1 FROM zoho_invoices z
            WHERE regexp_replace(lower(btrim(z.order_number)), '[a-z]+$', '') = k.k
              AND COALESCE(z.status, '') <> 'void'
              AND (z.status = 'draft' OR COALESCE(z.balance, 0) > 0)
         ) AS open_invoice
    FROM keyed k
   WHERE k.k <> ''`;

export const syncInvoicesBeforeReport = async ({ budgetMs = 60_000 } = {}) => {
  // concurrent callers (e.g. the Dubai e-mail) share one run
  if (syncRun) return syncRun;
  syncRun = (async () => {
    const t0 = Date.now();
    const stats = { checked: 0, updated: 0, skipped: 0, failed: 0, left: 0 };
    try {
      const { rows } = await pool.query(SYNC_FORMS_SQL, [DUE_LOOKBACK_DAYS]);
      // orders that may still change first: open balance, then no invoice yet
      const todo = rows
        .filter((r) => !r.has_invoice || r.open_invoice)
        .filter(
          (r) => Date.now() - (formSyncedAt.get(r.form) || 0) > FORM_TTL_MS,
        )
        .sort((a, b) => Number(b.open_invoice) - Number(a.open_invoice));
      stats.skipped = rows.length - todo.length;

      let stop = false;
      await mapWithLimit(todo, 2, async (r) => {
        if (stop || Date.now() - t0 > budgetMs) {
          stop = true;
          stats.left += 1;
          return;
        }
        try {
          stats.updated += await syncInvoicesForOrder(r.form);
          stats.checked += 1;
          formSyncedAt.set(r.form, Date.now());
        } catch (err) {
          stats.failed += 1;
          if (err.response?.status === 429) {
            stop = true; // Zoho rate limit: stop asking
            stats.rateLimited = true;
          }
          logger.error("[REPORT-SYNC] order sync failed", {
            form: r.form,
            err: err.response?.data || err.message,
          });
        }
      });
      const ok = stats.failed === 0 && stats.left === 0;
      logger.info(
        ok
          ? "[REPORT-SYNC] invoices synced"
          : "[REPORT-SYNC] invoices partly synced, rest from stored data",
        { ...stats, orders: rows.length, ms: Date.now() - t0 },
      );
      return { ok, ...stats };
    } catch (err) {
      logger.error("[REPORT-SYNC] failed, using stored invoices", {
        err: err.message,
      });
      return { ok: false, error: err.message };
    } finally {
      syncRun = null;
    }
  })();
  return syncRun;
};

export const buildSpec = async (key, genOpts = {}) => {
  const r = REPORTS[key];
  const report = await r.generate(new Date(), genOpts);
  return { key, report, spec: r.toSpec(report, opts()) };
};

const esc = (v) =>
  String(v ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;");

const DEFAULT_MESSAGE = "Please find the attached reports.";

const emailBody = (specs, message) => {
  const intro = String(message || "").trim() || DEFAULT_MESSAGE;
  const paragraphs = intro
    .split(/\n{2,}/)
    .map((p) => `<p>${esc(p).replace(/\n/g, "<br>")}</p>`)
    .join("");
  const list = specs
    .map(
      (s) =>
        `<li style="margin-bottom:6px"><b>${esc(s.title)}</b><br><span style="color:#65746a">${esc(s.subtitle)}</span></li>`,
    )
    .join("");
  const html = `<div style="font-family:Arial,sans-serif;font-size:14px;color:#263c30;line-height:1.6"><p>Hello,</p>${paragraphs}<p>Attached:</p><ul>${list}</ul><p>Regards,<br>Royal Gulf Shipping &amp; Logistics LLC</p></div>`;
  const text = [
    "Hello,",
    intro,
    `Attached:\n${specs.map((s) => `- ${s.title}`).join("\n")}`,
    "Regards,\nRoyal Gulf Shipping & Logistics LLC",
  ].join("\n\n");
  return { html, text };
};

// builds the chosen reports now: specs, PDFs and the e-mail body
const buildReportEmail = async (keys, message, genOpts = {}) => {
  const built = await Promise.all(keys.map((k) => buildSpec(k, genOpts)));
  const pdfs = await Promise.all(built.map((b) => renderReportPdf(b.spec)));
  const body = emailBody(
    built.map((b) => b.spec),
    message,
  );
  return { built, pdfs, body, reportDay: built[0].report.reportDate };
};

/**
 * Manual send: builds the chosen reports NOW and stores the e-mail together
 * with the finished PDFs/HTML. Sending later (even days later) sends exactly
 * this snapshot, never a fresh report.
 */
export const enqueueReportEmail = async ({
  keys,
  to,
  cc = [],
  bcc = [],
  subject,
  message,
  queuedBy = null,
}) => {
  const sync = await syncInvoicesBeforeReport({ budgetMs: 60_000 });
  const { built, pdfs, body, reportDay } = await buildReportEmail(
    keys,
    message,
  );
  const finalSubject = subject || `Daily Management Reports - ${reportDay}`;

  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    const { rows } = await client.query(
      `INSERT INTO report_email_queue
         (report_day, reports, to_emails, cc_emails, bcc_emails,
          subject, body_html, body_text, queued_by)
       VALUES ($1::date, $2, $3, $4, $5, $6, $7, $8, $9)
       RETURNING id`,
      [
        reportDay,
        keys,
        to,
        cc,
        bcc,
        finalSubject,
        body.html,
        body.text,
        queuedBy,
      ],
    );
    const id = rows[0].id;
    for (let i = 0; i < built.length; i++) {
      await client.query(
        `INSERT INTO report_email_attachments
           (queue_id, report_key, file_name, report_html, pdf)
         VALUES ($1, $2, $3, $4, $5)`,
        [
          id,
          built[i].key,
          built[i].spec.fileName,
          renderReportHtml(built[i].spec),
          pdfs[i],
        ],
      );
    }
    await client.query("COMMIT");
    return { id, reportDay, invoiceSync: sync.ok ? "ok" : "failed" };
  } catch (err) {
    await client.query("ROLLBACK").catch(() => {});
    throw err;
  } finally {
    client.release();
  }
};

/** Sends a queued e-mail from its stored snapshot. */
export const sendQueuedReportEmail = async (id) => {
  // claim it so a double click / second instance cannot send twice
  const { rows: claimed } = await pool.query(
    `UPDATE report_email_queue
        SET status = 'processing', claimed_at = NOW(), attempts = attempts + 1
      WHERE id = $1
        AND (status IN ('pending', 'failed', 'sent')
             OR (status = 'processing' AND claimed_at < NOW() - INTERVAL '10 minutes'))
    RETURNING *`,
    [id],
  );
  if (!claimed.length) {
    const { rows } = await pool.query(
      "SELECT 1 FROM report_email_queue WHERE id = $1",
      [id],
    );
    return rows.length
      ? { ok: false, code: 409, message: "This email is already being sent" }
      : { ok: false, code: 404, message: "Report email not found" };
  }
  const q = claimed[0];

  try {
    const { rows: files } = await pool.query(
      `SELECT file_name, pdf FROM report_email_attachments
        WHERE queue_id = $1 ORDER BY id`,
      [id],
    );
    if (!files.length) throw new Error("Stored reports are missing");

    await sendReportEmail({
      to: q.to_emails,
      cc: q.cc_emails,
      bcc: q.bcc_emails,
      subject: q.subject,
      html: q.body_html,
      text: q.body_text,
      attachments: files.map((f) => ({
        filename: f.file_name,
        content: Buffer.from(f.pdf),
        contentType: "application/pdf",
      })),
    });

    const { rows } = await pool.query(
      `UPDATE report_email_queue
          SET status = 'sent', sent_at = NOW(), last_error = NULL
        WHERE id = $1
      RETURNING id, status, attempts, last_error, sent_at`,
      [id],
    );
    return { ok: true, row: rows[0] };
  } catch (err) {
    logger.error("[REPORT-QUEUE] send failed", { id, err: err.message });
    const { rows } = await pool.query(
      `UPDATE report_email_queue
          SET status = 'failed', last_error = $2
        WHERE id = $1
      RETURNING id, status, attempts, last_error, sent_at`,
      [id, String(err.message).slice(0, 500)],
    );
    return {
      ok: false,
      code: 500,
      message: "Failed to send email",
      row: rows[0],
    };
  }
};

/**
 * What node-cron runs: builds both reports and sends them straight away to
 * RFD_REPORT_RECIPIENTS (cc: RFD_REPORT_CC). No queue involved.
 */
let dailyRunning = false;

export const runDailyReportEmail = async () => {
  // never run two at once (a slow run must not be overlapped by the next tick)
  if (dailyRunning) {
    logger.warn("[REPORT-CRON] previous run still in progress, skipped");
    return;
  }
  dailyRunning = true;
  try {
    await runDailyReportEmailOnce();
  } finally {
    dailyRunning = false;
  }
};

const runDailyReportEmailOnce = async () => {
  const to = getReportRecipients();
  if (!to.length) {
    logger.error("[REPORT-CRON] RFD_REPORT_RECIPIENTS is not configured");
    return;
  }
  const lower = to.map((e) => e.toLowerCase());
  const cc = getReportCc().filter((e) => !lower.includes(e));

  await syncInvoicesBeforeReport({ budgetMs: 240_000 });
  const { built, pdfs, body, reportDay } = await buildReportEmail(
    Object.keys(REPORTS),
    "Please find attached the daily management reports.",
  );
  await sendReportEmail({
    to,
    cc,
    subject: `Daily Management Reports - ${reportDay}`,
    html: body.html,
    text: body.text,
    attachments: built.map((b, i) => ({
      filename: b.spec.fileName,
      content: pdfs[i],
      contentType: "application/pdf",
    })),
  });
  logger.info("[REPORT-CRON] daily email sent", { reportDay, to, cc });

  // extra person: only when a Dubai consignment is in either report, and
  // only the Dubai rows. A failure here never affects the main email.
  await (async () => {
    try {
      const dubaiTo = getReportDubaiRecipients();
      if (!dubaiTo.length) {
        logger.info(
          "[REPORT-CRON] Dubai email skipped: RFD_REPORT_DUBAI_RECIPIENTS is empty / not set",
        );
        return;
      }
      const dLower = dubaiTo.map((e) => e.toLowerCase());
      const dCc = getReportCc().filter((e) => !dLower.includes(e));

      logger.info("[REPORT-CRON] building Dubai email", { to: dubaiTo });
      const d = await buildReportEmail(
        DUBAI_KEYS,
        "Please find attached the daily management reports for Dubai consignments.",
        { dubaiOnly: true },
      );
      const hasDubai = d.built.some((b) => (b.report.rows || []).length > 0);
      if (!hasDubai) {
        logger.info(
          "[REPORT-CRON] Dubai email skipped: no Dubai rows in either report",
          { rows: d.built.map((b) => [b.key, (b.report.rows || []).length]) },
        );
        return;
      }
      await sendReportEmail({
        to: dubaiTo,
        cc: dCc,
        subject: `Daily Management Reports (Dubai) - ${d.reportDay}`,
        html: d.body.html,
        text: d.body.text,
        attachments: d.built.map((b, i) => ({
          filename: b.spec.fileName.replace(/\.pdf$/i, "-Dubai.pdf"),
          content: d.pdfs[i],
          contentType: "application/pdf",
        })),
      });
      logger.info("[REPORT-CRON] Dubai email sent", { to: dubaiTo, cc: dCc });
    } catch (err) {
      logger.error("[REPORT-CRON] Dubai email failed", { err: err.message });
    }
  })();

  // extra person: only when a Karachi-origin consignment is in either report, and
  // only the Karachi rows. A failure here never affects the main email.
  await (async () => {
    try {
      const karachiTo = getReportKarachiRecipients();
      if (!karachiTo.length) {
        logger.info(
          "[REPORT-CRON] Karachi email skipped: RFD_REPORT_KARACHI_RECIPIENTS is empty / not set",
        );
        return;
      }
      const kLower = karachiTo.map((e) => e.toLowerCase());
      const kCc = getReportCc().filter((e) => !kLower.includes(e));

      logger.info("[REPORT-CRON] building Karachi email", { to: karachiTo });
      const d = await buildReportEmail(
        ["rfd"],
        "Please find attached the daily outstanding report for consignments loading from Karachi.",
        { karachiOnly: true },
      );
      const hasKarachi = d.built.some((b) => (b.report.rows || []).length > 0);
      if (!hasKarachi) {
        logger.info(
          "[REPORT-CRON] Karachi email skipped: no Karachi rows in either report",
          { rows: d.built.map((b) => [b.key, (b.report.rows || []).length]) },
        );
        return;
      }
      await sendReportEmail({
        to: karachiTo,
        cc: kCc,
        subject: `Daily Outstanding Report (Karachi) - ${d.reportDay}`,
        html: d.body.html,
        text: d.body.text,
        attachments: d.built.map((b, i) => ({
          filename: b.spec.fileName.replace(/\.pdf$/i, "-Karachi.pdf"),
          content: d.pdfs[i],
          contentType: "application/pdf",
        })),
      });
      logger.info("[REPORT-CRON] Karachi email sent", {
        to: karachiTo,
        cc: kCc,
      });
    } catch (err) {
      logger.error("[REPORT-CRON] Karachi email failed", { err: err.message });
    }
  })();
};
