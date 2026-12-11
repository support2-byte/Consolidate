import express from "express";
import {
  getZohoInvoicePdf,
  getZohoInvoices,
  syncZohoInvoices,
} from "./zoho-invoice.controller.js";
import {
  getConsignmentBilling,
  getZohoBillPdf,
  syncConsignmentBilling,
  getOrderPaymentStatus,
  refreshOrderPaymentStatus,
  getOrderBilling,
  syncOrderBilling,
  setReceiverPaymentApproval,
} from "./zoho-bill.controller.js";
import { requireAuth, requireRole } from "../auth/auth.middleware.js";
import { getFinanceOverview } from "./zoho-finance.controller.js";
import {
  getConsignmentBillingReport,
  getConsignmentBillingReportPdf,
} from "./zoho-report.controller.js";

const router = express.Router();
const jobDetailsAccess = requireRole("super admin", "admin");
const financeTabAccess = requireRole("super admin", "admin", "accounts");
const approvalAccess = requireRole("super admin", "admin", "manager");

router.get("/", requireAuth, getZohoInvoices);
router.post("/sync", requireAuth, syncZohoInvoices);
router.get(
  "/consignment/:consignmentId/billing",
  requireAuth,
  financeTabAccess,
  getConsignmentBilling,
);

router.get(
  "/finance/overview",
  requireAuth,
  jobDetailsAccess,
  getFinanceOverview,
);

/**
 * @swagger
 * /api/zoho-invoice/finance/consignment-report:
 *   get:
 *     summary: Per-consignment invoice, bill and Zoho sync report
 *     tags: [Finance]
 *     security:
 *       - bearerAuth: []
 *     parameters:
 *       - in: query
 *         name: from
 *         schema: { type: string, format: date }
 *       - in: query
 *         name: to
 *         schema: { type: string, format: date }
 *       - in: query
 *         name: numberFrom
 *         schema: { type: string }
 *       - in: query
 *         name: numberTo
 *         schema: { type: string }
 *     responses:
 *       200:
 *         description: Summary and one row per consignment
 */
router.get(
  "/finance/consignment-report",
  requireAuth,
  jobDetailsAccess,
  getConsignmentBillingReport,
);

router.get(
  "/finance/consignment-report/pdf",
  requireAuth,
  jobDetailsAccess,
  getConsignmentBillingReportPdf,
);

router.post(
  "/consignment/:consignmentId/billing/sync",
  requireAuth,
  financeTabAccess,
  syncConsignmentBilling,
);
router.get(
  "/order/:orderId/billing",
  requireAuth,
  financeTabAccess,
  getOrderBilling,
);
router.post(
  "/order/:orderId/billing/sync",
  requireAuth,
  financeTabAccess,
  syncOrderBilling,
);
router.get(
  "/order/:orderId/payment-status",
  requireAuth,
  getOrderPaymentStatus,
);
router.post(
  "/order/:orderId/payment-status/sync",
  requireAuth,
  refreshOrderPaymentStatus,
);
router.get("/bill/:id/pdf", requireAuth, financeTabAccess, getZohoBillPdf);
router.get("/:id/pdf", requireAuth, getZohoInvoicePdf);

router.patch(
  "/order/:orderId/receiver/:receiverId/payment-approval",
  requireAuth,
  approvalAccess,
  setReceiverPaymentApproval,
);

export default router;
