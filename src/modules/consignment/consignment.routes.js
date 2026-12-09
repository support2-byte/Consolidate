import express from "express";
import {
  getConsignments,
  getConsignmentById,
  createConsignment,
  updateConsignment,
  deleteConsignment,
  getStatuses,
  advanceStatus,
  changeConsignmentStatus,
  logManifestPrint,
  getManifestPrints,
  uploadConsignmentAttachments,
  deleteConsignmentAttachment,
  getEditAccessUsers,
  setConsignmentEditAccess,
  setConsignmentEditAccessBulk,
  updateConsignmentEta,
} from "../consignment/consignment.controller.js";
import { requireAuth, requireRole } from "../auth/auth.middleware.js";
import { consignmentUpload } from "../../middleware/upload.js";

const router = express.Router();

router.get(
  "/edit-access/users",
  requireAuth,
  requireRole("admin", "super admin"),
  getEditAccessUsers,
);

/**
 * @swagger
 * /api/consignments:
 *   get:
 *     summary: List all consignments
 *     tags: [Consignments]
 *     security:
 *       - cookieAuth: []
 *     responses:
 *       200:
 *         description: List of consignments
 *         content:
 *           application/json:
 *             schema:
 *               type: array
 *               items:
 *                 $ref: '#/components/schemas/Consignment'
 */
router.get("/", requireAuth, getConsignments);

/**
 * @swagger
 * /api/consignments/statuses:
 *   get:
 *     summary: List all possible consignment statuses
 *     tags: [Consignments]
 *     security:
 *       - cookieAuth: []
 *     responses:
 *       200:
 *         description: List of statuses
 *         content:
 *           application/json:
 *             schema:
 *               type: array
 *               items:
 *                 $ref: '#/components/schemas/ConsignmentStatus'
 */
router.get("/statuses", requireAuth, getStatuses);

/**
 * @swagger
 * /api/consignments/{id}:
 *   get:
 *     summary: Get a consignment by ID
 *     tags: [Consignments]
 *     security:
 *       - cookieAuth: []
 *     parameters:
 *       - in: path
 *         name: id
 *         required: true
 *         schema: { type: string }
 *     responses:
 *       200:
 *         description: Consignment found
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/Consignment'
 *       404:
 *         description: Consignment not found
 */
router.get("/:id", requireAuth, getConsignmentById);

/**
 * @swagger
 * /api/consignments:
 *   post:
 *     summary: Create a new consignment
 *     tags: [Consignments]
 *     security:
 *       - cookieAuth: []
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             $ref: '#/components/schemas/CreateConsignmentRequest'
 *     responses:
 *       201:
 *         description: Consignment created
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/Consignment'
 *       400:
 *         description: Invalid input
 */
router.post("/", requireAuth, createConsignment);

router.put(
  "/:id/edit-access",
  requireAuth,
  requireRole("admin", "super admin"),
  setConsignmentEditAccess,
);

router.put(
  "/edit-access/bulk",
  requireAuth,
  requireRole("admin", "super admin"),
  setConsignmentEditAccessBulk,
);

/**
 * @swagger
 * /api/consignments/{id}:
 *   put:
 *     summary: Update a consignment (full update)
 *     tags: [Consignments]
 *     security:
 *       - cookieAuth: []
 *     parameters:
 *       - in: path
 *         name: id
 *         required: true
 *         schema: { type: string }
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             $ref: '#/components/schemas/UpdateConsignmentRequest'
 *     responses:
 *       200:
 *         description: Consignment updated
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/Consignment'
 *       404:
 *         description: Consignment not found
 */
router.put("/:id", requireAuth, updateConsignment);

/**
 * @swagger
 * /api/consignments/{id}:
 *   patch:
 *     summary: Update a consignment (partial update)
 *     tags: [Consignments]
 *     security:
 *       - cookieAuth: []
 *     parameters:
 *       - in: path
 *         name: id
 *         required: true
 *         schema: { type: string }
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             $ref: '#/components/schemas/UpdateConsignmentRequest'
 *     responses:
 *       200:
 *         description: Consignment updated
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/Consignment'
 *       404:
 *         description: Consignment not found
 */
router.patch("/:id", requireAuth, updateConsignment);

router.put("/:id/eta", requireAuth, updateConsignmentEta);

/**
 * @swagger
 * /api/consignments/{id}/next:
 *   put:
 *     summary: Advance a consignment to its next status
 *     tags: [Consignments]
 *     security:
 *       - cookieAuth: []
 *     parameters:
 *       - in: path
 *         name: id
 *         required: true
 *         schema: { type: string }
 *     responses:
 *       200:
 *         description: Consignment advanced to next status
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/Consignment'
 *       404:
 *         description: Consignment not found
 */
router.put("/:id/next", requireAuth, advanceStatus);

/**
 * @swagger
 * /api/consignments/{id}/status:
 *   put:
 *     summary: Set a consignment's status explicitly
 *     tags: [Consignments]
 *     security:
 *       - cookieAuth: []
 *     parameters:
 *       - in: path
 *         name: id
 *         required: true
 *         schema: { type: string }
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             $ref: '#/components/schemas/ChangeStatusRequest'
 *     responses:
 *       200:
 *         description: Consignment status updated
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/Consignment'
 *       404:
 *         description: Consignment not found
 */
router.put("/:id/status", requireAuth, changeConsignmentStatus);

/**
 * @swagger
 * /api/consignments/{id}:
 *   delete:
 *     summary: Delete a consignment
 *     tags: [Consignments]
 *     security:
 *       - cookieAuth: []
 *     parameters:
 *       - in: path
 *         name: id
 *         required: true
 *         schema: { type: string }
 *     responses:
 *       200:
 *         description: Consignment deleted
 *       404:
 *         description: Consignment not found
 */
router.delete("/:id", requireAuth, deleteConsignment);

router.post("/:id/manifest-prints", requireAuth, logManifestPrint);
router.get("/:id/manifest-prints", requireAuth, getManifestPrints);

router.post(
  "/:id/attachments",
  requireAuth,
  (req, res, next) =>
    consignmentUpload(req, res, (err) => {
      if (err) return res.status(400).json({ error: err.message });
      next();
    }),
  uploadConsignmentAttachments,
);

router.delete(
  "/:id/attachments/:attachmentId",
  requireAuth,
  deleteConsignmentAttachment,
);

export default router;
