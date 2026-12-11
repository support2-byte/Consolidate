import pool from "../../db/pool.js";
import logger from "../../lib/logger.js";
import { renderReportPdf } from "../../services/reports/reportPdf.js";
import { buildConsignmentReportSpec } from "../../services/reports/financeConsignmentSpec.js";
import { resolvedConsignmentSql } from "../../services/orders/assignedRows.js";

const DATE_RE = /^\d{4}-\d{2}-\d{2}$/;
const NUM_RE = /(\d+)\D*$/;
const MAX_RANGE_ROWS = 5000;

const toNumber = (v) => {
  if (v === undefined || v === null || String(v).trim() === "") return null;
  const m = NUM_RE.exec(String(v).trim());
  return m ? Number(m[1]) : NaN;
};

const docAgg = (table, dateCol) => `
  SELECT lower(btrim(consignment_number)) AS k,
         COUNT(*)::int AS cnt,
         COUNT(*) FILTER (WHERE lower(COALESCE(status, '')) = 'draft')::int AS draft_cnt,
         MIN(${dateCol})::date AS first_date,
         MAX(${dateCol})::date AS last_date,
         COALESCE(SUM(
           total * CASE WHEN currency_code = 'AED' THEN 1 ELSE exchange_rate END
         ), 0)::float8 AS total_aed,
         COUNT(*) FILTER (
           WHERE currency_code <> 'AED' AND exchange_rate IS NULL
         )::int AS rate_missing,
         MAX(synced_at) AS synced_at,
         (array_agg(synced_by ORDER BY synced_at DESC NULLS LAST))[1] AS synced_by
    FROM ${table}
   WHERE btrim(COALESCE(consignment_number, '')) <> ''
     AND lower(COALESCE(status, '')) <> 'void'
   GROUP BY 1`;

const REPORT_SQL = `
WITH base AS (
  SELECT c.id, c.consignment_number, c.status, c.eta, c.created_at,
         lower(regexp_replace(btrim(c.consignment_number), '^c(?=\\d)', '', 'i')) AS k,
         NULLIF(substring(btrim(c.consignment_number) from '(\\d+)\\D*$'), '')::numeric AS num
    FROM consignments c
   WHERE btrim(COALESCE(c.consignment_number, '')) <> ''
     AND ($1::date IS NULL OR c.created_at::date >= $1::date)
     AND ($2::date IS NULL OR c.created_at::date <= $2::date)
),
scoped AS (
  SELECT * FROM base
   WHERE ($3::numeric IS NULL OR num >= $3::numeric)
     AND ($4::numeric IS NULL OR num <= $4::numeric)
),
inv AS (${docAgg("zoho_invoices", "invoice_date")}),
bill AS (${docAgg("zoho_bills", "bill_date")}),
latest AS (
  SELECT DISTINCT ON (h.detail_id, h.cid)
         h.cid, h.order_id, h.assigned_qty, h.action_type,
         ${resolvedConsignmentSql("h")} AS consignment_id
    FROM container_assignment_history h
   ORDER BY h.detail_id, h.cid, h.id DESC
),
cont AS (
  SELECT x.consignment_id,
         jsonb_agg(
           jsonb_build_object('containerNumber', cm.container_number, 'orders', x.orders)
           ORDER BY cm.container_number
         ) AS containers
    FROM (
      SELECT l.consignment_id, l.cid, COUNT(DISTINCT l.order_id)::int AS orders
        FROM latest l
        JOIN orders o ON o.id = l.order_id AND o.status IS DISTINCT FROM 'Cancelled'
       WHERE l.action_type = 'ASSIGN' AND l.assigned_qty > 0
         AND l.consignment_id IN (SELECT id FROM scoped)
       GROUP BY l.consignment_id, l.cid
    ) x
    JOIN container_master cm ON cm.cid = x.cid
   GROUP BY x.consignment_id
)
SELECT s.id,
       s.consignment_number AS "consignmentNumber",
       s.status,
       COALESCE(cont.containers, '[]'::jsonb) AS containers,
       to_char(s.created_at, 'YYYY-MM-DD') AS "createdDate",
       to_char(s.eta, 'YYYY-MM-DD') AS eta,
       COALESCE(inv.cnt, 0) AS "invoiceCount",
       COALESCE(bill.cnt, 0) AS "billCount",
       COALESCE(inv.draft_cnt, 0) AS "invoiceDraftCount",
       COALESCE(bill.draft_cnt, 0) AS "billDraftCount",
       COALESCE(inv.total_aed, 0) AS "invoiceTotalAed",
       COALESCE(bill.total_aed, 0) AS "billTotalAed",
       (COALESCE(inv.rate_missing, 0) + COALESCE(bill.rate_missing, 0)) AS "rateMissing",
       to_char(inv.first_date, 'YYYY-MM-DD') AS "invoiceFirstDate",
       to_char(inv.last_date, 'YYYY-MM-DD') AS "invoiceLastDate",
       to_char(bill.first_date, 'YYYY-MM-DD') AS "billFirstDate",
       to_char(bill.last_date, 'YYYY-MM-DD') AS "billLastDate",
       inv.synced_at AS "invoiceSyncedAt",
       bill.synced_at AS "billSyncedAt",
       COALESCE(
         (SELECT u.name FROM users u
           WHERE lower(btrim(u.email)) = lower(btrim(inv.synced_by)) LIMIT 1),
         inv.synced_by
       ) AS "invoiceSyncedBy",
       COALESCE(
         (SELECT u.name FROM users u
           WHERE lower(btrim(u.email)) = lower(btrim(bill.synced_by)) LIMIT 1),
         bill.synced_by
       ) AS "billSyncedBy"
  FROM scoped s
  LEFT JOIN inv ON inv.k = s.k
  LEFT JOIN bill ON bill.k = s.k
  LEFT JOIN cont ON cont.consignment_id = s.id
 ORDER BY s.num NULLS LAST, s.id
 LIMIT ${MAX_RANGE_ROWS + 1}`;

const syncStateOf = (r) => {
  const inv = r.invoiceCount > 0;
  const bill = r.billCount > 0;
  if (inv && bill) return "synced";
  if (inv || bill) return "partial";
  return "pending";
};

const parseQuery = (query) => {
  const { from, to, numberFrom, numberTo } = query;

  if ((from && !DATE_RE.test(from)) || (to && !DATE_RE.test(to))) {
    return { error: "Dates must be in YYYY-MM-DD format" };
  }
  if (from && to && from > to) {
    return { error: "Start date must not be after end date" };
  }

  const nFrom = toNumber(numberFrom);
  const nTo = toNumber(numberTo);
  if (Number.isNaN(nFrom) || Number.isNaN(nTo)) {
    return {
      error: "Consignment numbers must contain digits, for example C1200",
    };
  }
  if (nFrom !== null && nTo !== null && nFrom > nTo) {
    return { error: "Consignment number range is reversed" };
  }
  if (!from && !to && nFrom === null && nTo === null) {
    return { error: "Select a date range or a consignment number range" };
  }

  return {
    from: from || null,
    to: to || null,
    numberFrom: numberFrom || null,
    numberTo: numberTo || null,
    nFrom,
    nTo,
  };
};

const buildReport = async (f) => {
  const { rows } = await pool.query(REPORT_SQL, [f.from, f.to, f.nFrom, f.nTo]);

  const truncated = rows.length > MAX_RANGE_ROWS;
  const data = (truncated ? rows.slice(0, MAX_RANGE_ROWS) : rows).map((r) => ({
    ...r,
    syncState: syncStateOf(r),
  }));

  const summary = data.reduce(
    (a, r) => {
      a.total += 1;
      if (r.invoiceCount === 0) a.noInvoice += 1;
      if (r.billCount === 0) a.noBill += 1;
      if (r.invoiceCount === 0 && r.billCount === 0) a.neither += 1;
      if (r.invoiceCount > 0 && r.billCount > 0) a.complete += 1;
      a[r.syncState] += 1;
      return a;
    },
    {
      total: 0,
      noInvoice: 0,
      noBill: 0,
      neither: 0,
      complete: 0,
      synced: 0,
      partial: 0,
      pending: 0,
    },
  );

  return {
    truncated,
    summary,
    rows: data,
    filters: {
      from: f.from,
      to: f.to,
      numberFrom: f.numberFrom,
      numberTo: f.numberTo,
    },
  };
};

export const getConsignmentBillingReport = async (req, res) => {
  const f = parseQuery(req.query);
  if (f.error) {
    return res.status(400).json({ success: false, message: f.error });
  }

  try {
    const report = await buildReport(f);
    return res.json({
      success: true,
      currency: "AED",
      generatedAt: new Date().toISOString(),
      ...report,
    });
  } catch (err) {
    logger.error("Failed to build consignment billing report", {
      err: err.message,
    });
    return res.status(500).json({
      success: false,
      message: "Failed to build consignment billing report",
    });
  }
};

export const getConsignmentBillingReportPdf = async (req, res) => {
  const f = parseQuery(req.query);
  if (f.error) {
    return res.status(400).json({ success: false, message: f.error });
  }

  try {
    const report = await buildReport(f);
    const spec = buildConsignmentReportSpec({
      tab: req.query.tab === "sync" ? "sync" : "gaps",
      chip: String(req.query.chip || "all"),
      report,
      generatedAt: new Date().toISOString(),
    });
    const buf = await renderReportPdf(spec);
    res.setHeader("Content-Type", "application/pdf");
    res.setHeader(
      "Content-Disposition",
      `attachment; filename="${spec.fileName}"`,
    );
    return res.send(buf);
  } catch (err) {
    logger.error("Failed to build consignment billing PDF", {
      err: err.message,
    });
    return res
      .status(500)
      .json({ success: false, message: "Failed to generate the PDF" });
  }
};
