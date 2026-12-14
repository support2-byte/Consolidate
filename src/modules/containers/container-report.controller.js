import pool from "../../db/pool.js";
import logger from "../../lib/logger.js";
import { resolvedConsignmentSql } from "../../services/orders/assignedRows.js";
import { renderReportPdf } from "../../services/reports/reportPdf.js";
import {
  buildContainerEtaSpec,
  filterContainerRows,
  readContainerFilters,
} from "../../services/reports/containerEtaSpec.js";

const REPORT_SQL = `
WITH latest AS (
  SELECT DISTINCT ON (h.detail_id, h.cid)
         h.detail_id, h.cid, h.order_id, h.assigned_qty, h.action_type,
         h.created_at,
         ${resolvedConsignmentSql("h")} AS consignment_id
    FROM container_assignment_history h
   ORDER BY h.detail_id, h.cid, h.id DESC
),
asg AS (
  SELECT l.cid, l.detail_id, l.order_id, l.assigned_qty, l.consignment_id,
        to_char(l.created_at AT TIME ZONE 'Asia/Karachi', 'YYYY-MM-DD') AS assigned_on
    FROM latest l
    JOIN orders o ON o.id = l.order_id AND o.status IS DISTINCT FROM 'Cancelled'
   WHERE l.action_type = 'ASSIGN' AND l.assigned_qty > 0 AND l.detail_id IS NOT NULL
),
legs AS (
  SELECT a.cid,
         COALESCE(
           pl.name,
           NULLIF(btrim(o.place_of_loading::text), ''),
           CASE WHEN cm.owner_type = 'soc' THEN 'Self Depot' ELSE 'Vendor Depot' END
         ) AS pol,
         COALESCE(
           pd.name,
           NULLIF(btrim(o.final_destination::text), ''),
           pdl.name,
           'Destination Depot'
         ) AS pod,
         c.consignment_number AS consignment,
         a.assigned_on,
         SUM(a.assigned_qty)::int AS boxes,
         array_agg(DISTINCT a.order_id) AS order_ids
    FROM asg a
    JOIN container_master cm ON cm.cid = a.cid
    JOIN orders o ON o.id = a.order_id
    LEFT JOIN places pl ON pl.id::text = o.place_of_loading::text
    LEFT JOIN places pd ON pd.id::text = o.final_destination::text
    LEFT JOIN places pdl ON pdl.id::text = o.place_of_delivery::text
    LEFT JOIN consignments c ON c.id = a.consignment_id
   GROUP BY a.cid, 2, 3, 4, a.assigned_on
),
agg AS (
  SELECT cid,
         jsonb_agg(
           jsonb_build_object(
             'pol', pol, 'pod', pod, 'consignment', consignment,
             'assignedOn', assigned_on, 'boxes', boxes, 'orderIds', order_ids
           ) ORDER BY pol, pod, consignment NULLS LAST, assigned_on
         ) AS routes
    FROM legs
   GROUP BY cid
),
tot AS (
  SELECT cid,
         COUNT(DISTINCT order_id)::int AS orders,
         COUNT(DISTINCT detail_id)::int AS items,
         SUM(assigned_qty)::int AS boxes
    FROM asg
   GROUP BY cid
)
SELECT cm.cid,
       cm.container_number AS "containerNumber",
       cm.container_size AS "size",
       cm.container_type AS "type",
       COALESCE(NULLIF(btrim(cm.status::text), ''), 'No status') AS status,
       to_char(cm.eta::date, 'YYYY-MM-DD') AS eta,
       agg.routes,
       tot.orders,
       tot.items,
       tot.boxes
  FROM agg
  JOIN tot ON tot.cid = agg.cid
  JOIN container_master cm ON cm.cid = agg.cid
 ORDER BY cm.eta::date NULLS LAST, cm.container_number`;

const STATUS_ORDER_SQL = `
SELECT container_status AS status
  FROM statuses
 WHERE status = true AND container_status IS NOT NULL
 ORDER BY sorting_number ASC`;

const loadReport = async () => {
  const [data, order] = await Promise.all([
    pool.query(REPORT_SQL),
    pool.query(STATUS_ORDER_SQL).catch(() => ({ rows: [] })),
  ]);
  return {
    rows: data.rows,
    statusOrder: [...new Set(order.rows.map((r) => r.status))],
  };
};

export const getContainerEtaReport = async (req, res) => {
  try {
    const { rows, statusOrder } = await loadReport();
    return res.json({
      success: true,
      generatedAt: new Date().toISOString(),
      statusOrder,
      rows,
    });
  } catch (err) {
    logger.error("Failed to build container ETA report", {
      err: err.message,
    });
    return res.status(500).json({
      success: false,
      message: "Failed to build container ETA report",
    });
  }
};

export const getContainerEtaReportPdf = async (req, res) => {
  try {
    const { rows, statusOrder } = await loadReport();
    const filters = readContainerFilters(req.query);
    const spec = buildContainerEtaSpec({
      rows: filterContainerRows(rows, filters),
      statusOrder,
      filters,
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
    logger.error("Failed to build container ETA PDF", { err: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Failed to generate the PDF" });
  }
};
