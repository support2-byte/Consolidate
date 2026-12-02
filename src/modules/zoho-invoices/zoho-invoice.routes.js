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

const router = express.Router();
const jobDetailsAccess = requireRole("super admin", "admin");
// Finance tab (view + sync + bill PDFs): admins and Accounts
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
