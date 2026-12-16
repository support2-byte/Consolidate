import express from "express";
import {
  getAllNotifications,
  getEmailSubscriptions,
  resendNotification,
  deleteEmailQueue,
  getConfirmationEmails,
  resendConfirmationEmail,
  deleteConfirmationEmail,
  getAllInvoiceEmails,
  resendInvoiceNotification,
  deleteInvoiceEmailQueue,
  getSigningEmails,
  getSigningEmail,
  resendSigningEmail,
  deleteSigningEmail,
} from "./notification.controller.js";
import { requireAuth, requireRole } from "../auth/auth.middleware.js";
import { getBatchStatus, startBatch, stopBatch } from "./batch.controller.js";
import {
  getReportEmails,
  getReportEmail,
  downloadReportEmailPdf,
  resendReportEmail,
  deleteReportEmail,
} from "../reports/report.queue.controller.js";
import {
  getStorageReminderEmails,
  getStorageReminderEmail,
  generateStorageReminders,
  resendStorageReminderEmail,
  deleteStorageReminderEmail,
  getStorageReminderHistory,
  getOrderStorage,
} from "./storageReminder.controller.js";

const router = express.Router();
const adminOnly = requireRole("super admin", "admin");

/**
 * @swagger
 * /api/notifications:
 *   get:
 *     summary: List all notifications
 *     tags: [Notifications]
 *     security:
 *       - cookieAuth: []
 *     responses:
 *       200:
 *         description: List of notifications
 *         content:
 *           application/json:
 *             schema:
 *               type: array
 *               items:
 *                 $ref: '#/components/schemas/Notification'
 */
router.get("/", requireAuth, getAllNotifications);

/**
 * @swagger
 * /api/notifications/subscriptions:
 *   get:
 *     summary: List email subscriptions for shipment updates
 *     tags: [Notifications]
 *     security:
 *       - cookieAuth: []
 *     responses:
 *       200:
 *         description: List of email subscriptions
 *         content:
 *           application/json:
 *             schema:
 *               type: array
 *               items:
 *                 $ref: '#/components/schemas/EmailSubscription'
 */
router.get("/subscriptions", requireAuth, getEmailSubscriptions);

/**
 * @swagger
 * /api/notifications/{id}/resend:
 *   post:
 *     summary: Resend a queued or failed notification
 *     tags: [Notifications]
 *     security:
 *       - cookieAuth: []
 *     parameters:
 *       - in: path
 *         name: id
 *         required: true
 *         schema: { type: string }
 *     responses:
 *       200:
 *         description: Notification resent
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/Notification'
 *       404:
 *         description: Notification not found
 */
router.post("/:id/resend", requireAuth, resendNotification);

/**
 * @swagger
 * /api/notifications/{id}/delete:
 *   delete:
 *     summary: Delete a queued email notification
 *     tags: [Notifications]
 *     security:
 *       - cookieAuth: []
 *     parameters:
 *       - in: path
 *         name: id
 *         required: true
 *         schema: { type: string }
 *     responses:
 *       200:
 *         description: Notification deleted
 *       404:
 *         description: Notification not found
 */
router.delete("/:id/delete", requireAuth, deleteEmailQueue);

router.get("/confirmation-emails", requireAuth, getConfirmationEmails);
router.post(
  "/confirmation-emails/:id/resend",
  requireAuth,
  resendConfirmationEmail,
);
router.delete(
  "/confirmation-emails/:id/delete",
  requireAuth,
  deleteConfirmationEmail,
);

router.get("/invoice-emails", requireAuth, getAllInvoiceEmails);
router.post(
  "/invoice-emails/:id/resend",
  requireAuth,
  resendInvoiceNotification,
);
router.delete(
  "/invoice-emails/:id/delete",
  requireAuth,
  deleteInvoiceEmailQueue,
);

router.get("/signing-emails", requireAuth, getSigningEmails);
router.get("/signing-emails/:id", requireAuth, getSigningEmail);
router.post("/signing-emails/:id/resend", requireAuth, resendSigningEmail);
router.delete("/signing-emails/:id/delete", requireAuth, deleteSigningEmail);

router.get("/report-emails", requireAuth, adminOnly, getReportEmails);
router.get("/report-emails/:id", requireAuth, adminOnly, getReportEmail);
router.get(
  "/report-emails/:id/attachments/:fileId/pdf",
  requireAuth,
  adminOnly,
  downloadReportEmailPdf,
);
router.post(
  "/report-emails/:id/resend",
  requireAuth,
  adminOnly,
  resendReportEmail,
);
router.delete(
  "/report-emails/:id/delete",
  requireAuth,
  adminOnly,
  deleteReportEmail,
);

router.get("/storage-reminder-emails", requireAuth, getStorageReminderEmails);
router.get(
  "/storage-reminder-emails/history",
  requireAuth,
  getStorageReminderHistory,
);
router.get(
  "/storage-reminder-emails/order/:orderId",
  requireAuth,
  adminOnly,
  getOrderStorage,
);
router.get(
  "/storage-reminder-emails/:id",
  requireAuth,
  getStorageReminderEmail,
);
router.post(
  "/storage-reminder-emails/generate",
  requireAuth,
  adminOnly,
  generateStorageReminders,
);
router.post(
  "/storage-reminder-emails/:id/resend",
  requireAuth,
  resendStorageReminderEmail,
);
router.delete(
  "/storage-reminder-emails/:id/delete",
  requireAuth,
  deleteStorageReminderEmail,
);

router.get("/batch/:queueKey/status", requireAuth, getBatchStatus);
router.post("/batch/:queueKey/start", requireAuth, startBatch);
router.post("/batch/:queueKey/stop", requireAuth, stopBatch);

export default router;
