import express from "express";
import {
  createCustomer,
  getCustomerById,
  getvendors,
  getVendorsPanel,
  getLastVendorSync,
  saveContacts,
  deleteContact,
  uploadDocument,
  deleteDocument,
  updateCustomer,
  getDocuments,
  downloadDocument,
  updateDocument,
  deleteCustomer,
} from "./vendor.controller.js";
import upload from "../../middleware/upload.js";
import { requireAuth } from "../auth/auth.middleware.js";
const router = express.Router();

/**
 * @swagger
 * /api/vendors:
 *   post:
 *     summary: Create a new vendor
 *     tags: [Vendors]
 *     security:
 *       - cookieAuth: []
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             $ref: '#/components/schemas/CreateVendorRequest'
 *     responses:
 *       201:
 *         description: Vendor created
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/Vendor'
 *       400:
 *         description: Invalid input
 */
router.post("/", requireAuth, createCustomer);

/**
 * @swagger
 * /api/vendors/vendorpanel:
 *   get:
 *     summary: Sync vendors from Zoho Books (mode=recent|full) and return the list
 *     tags: [Vendors]
 *     security:
 *       - cookieAuth: []
 *     responses:
 *       200:
 *         description: Vendors after sync
 */
router.get("/vendorpanel", requireAuth, getVendorsPanel);

router.get("/last-sync", requireAuth, getLastVendorSync);

/**
 * @swagger
 * /api/vendors/{id}:
 *   get:
 *     summary: Get a vendor by ID
 *     tags: [Vendors]
 *     security:
 *       - cookieAuth: []
 *     parameters:
 *       - in: path
 *         name: id
 *         required: true
 *         schema: { type: string }
 *     responses:
 *       200:
 *         description: Vendor found
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/Vendor'
 *       404:
 *         description: Vendor not found
 */
router.get("/:id", requireAuth, getCustomerById);

/**
 * @swagger
 * /api/vendors:
 *   get:
 *     summary: List all vendors
 *     tags: [Vendors]
 *     security:
 *       - cookieAuth: []
 *     responses:
 *       200:
 *         description: List of vendors
 *         content:
 *           application/json:
 *             schema:
 *               type: array
 *               items:
 *                 $ref: '#/components/schemas/Vendor'
 */
router.get("/", requireAuth, getvendors);

/**
 * @swagger
 * /api/vendors/{zoho_id}:
 *   put:
 *     summary: Update a vendor
 *     tags: [Vendors]
 *     security:
 *       - cookieAuth: []
 *     parameters:
 *       - in: path
 *         name: zoho_id
 *         required: true
 *         schema: { type: string }
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             $ref: '#/components/schemas/UpdateVendorRequest'
 *     responses:
 *       200:
 *         description: Vendor updated
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/Vendor'
 *       404:
 *         description: Vendor not found
 */
router.put("/:zoho_id", requireAuth, updateCustomer);

/**
 * @swagger
 * /api/vendors/{zoho_id}:
 *   delete:
 *     summary: Delete a vendor
 *     tags: [Vendors]
 *     security:
 *       - cookieAuth: []
 *     parameters:
 *       - in: path
 *         name: zoho_id
 *         required: true
 *         schema: { type: string }
 *     responses:
 *       200:
 *         description: Vendor deleted
 *       404:
 *         description: Vendor not found
 */
router.delete("/:zoho_id", requireAuth, deleteCustomer);

/**
 * @swagger
 * /api/vendors/{zoho_id}/contacts:
 *   post:
 *     summary: Save/replace contacts for a vendor
 *     tags: [Vendor Contacts]
 *     security:
 *       - cookieAuth: []
 *     parameters:
 *       - in: path
 *         name: zoho_id
 *         required: true
 *         schema: { type: string }
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             $ref: '#/components/schemas/SaveVendorContactsRequest'
 *     responses:
 *       200:
 *         description: Contacts saved
 *         content:
 *           application/json:
 *             schema:
 *               type: array
 *               items:
 *                 $ref: '#/components/schemas/VendorContact'
 *       404:
 *         description: Vendor not found
 */
router.post("/:zoho_id/contacts", requireAuth, saveContacts);

/**
 * @swagger
 * /api/vendors/{zoho_id}/contacts/{contact_person_id}:
 *   delete:
 *     summary: Delete a vendor contact
 *     tags: [Vendor Contacts]
 *     security:
 *       - cookieAuth: []
 *     parameters:
 *       - in: path
 *         name: zoho_id
 *         required: true
 *         schema: { type: string }
 *       - in: path
 *         name: contact_person_id
 *         required: true
 *         schema: { type: string }
 *     responses:
 *       200:
 *         description: Contact deleted
 *       404:
 *         description: Contact not found
 */
router.delete(
  "/:zoho_id/contacts/:contact_person_id",
  requireAuth,
  deleteContact,
);

/**
 * @swagger
 * /api/vendors/{zoho_id}/documents:
 *   post:
 *     summary: Upload a document for a vendor
 *     tags: [Vendor Documents]
 *     security:
 *       - cookieAuth: []
 *     parameters:
 *       - in: path
 *         name: zoho_id
 *         required: true
 *         schema: { type: string }
 *     requestBody:
 *       required: true
 *       content:
 *         multipart/form-data:
 *           schema:
 *             type: object
 *             properties:
 *               file:
 *                 type: string
 *                 format: binary
 *     responses:
 *       201:
 *         description: Document uploaded
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/VendorDocument'
 *       400:
 *         description: Invalid file or missing file
 *       404:
 *         description: Vendor not found
 */
router.post(
  "/:zoho_id/documents",
  requireAuth,
  upload.single("file"),
  uploadDocument,
);

/**
 * @swagger
 * /api/vendors/{zoho_id}/documents:
 *   get:
 *     summary: List documents for a vendor
 *     tags: [Vendor Documents]
 *     security:
 *       - cookieAuth: []
 *     parameters:
 *       - in: path
 *         name: zoho_id
 *         required: true
 *         schema: { type: string }
 *     responses:
 *       200:
 *         description: List of documents
 *         content:
 *           application/json:
 *             schema:
 *               type: array
 *               items:
 *                 $ref: '#/components/schemas/VendorDocument'
 *       404:
 *         description: Vendor not found
 */
router.get("/:zoho_id/documents", requireAuth, getDocuments);

/**
 * @swagger
 * /api/vendors/{zoho_id}/documents/{document_id}:
 *   put:
 *     summary: Update a vendor document's metadata
 *     tags: [Vendor Documents]
 *     security:
 *       - cookieAuth: []
 *     parameters:
 *       - in: path
 *         name: zoho_id
 *         required: true
 *         schema: { type: string }
 *       - in: path
 *         name: document_id
 *         required: true
 *         schema: { type: string }
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             $ref: '#/components/schemas/UpdateVendorDocumentRequest'
 *     responses:
 *       200:
 *         description: Document updated
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/VendorDocument'
 *       404:
 *         description: Document not found
 */
router.put("/:zoho_id/documents/:document_id", requireAuth, updateDocument);

/**
 * @swagger
 * /api/vendors/{zoho_id}/documents/{document_id}:
 *   delete:
 *     summary: Delete a vendor document
 *     tags: [Vendor Documents]
 *     security:
 *       - cookieAuth: []
 *     parameters:
 *       - in: path
 *         name: zoho_id
 *         required: true
 *         schema: { type: string }
 *       - in: path
 *         name: document_id
 *         required: true
 *         schema: { type: string }
 *     responses:
 *       200:
 *         description: Document deleted
 *       404:
 *         description: Document not found
 */
router.delete("/:zoho_id/documents/:document_id", requireAuth, deleteDocument);

/**
 * @swagger
 * /api/vendors/{zoho_id}/documents/{document_id}/download:
 *   get:
 *     summary: Download a vendor document
 *     tags: [Vendor Documents]
 *     security:
 *       - cookieAuth: []
 *     parameters:
 *       - in: path
 *         name: zoho_id
 *         required: true
 *         schema: { type: string }
 *       - in: path
 *         name: document_id
 *         required: true
 *         schema: { type: string }
 *     responses:
 *       200:
 *         description: File stream
 *         content:
 *           application/octet-stream:
 *             schema:
 *               type: string
 *               format: binary
 *       404:
 *         description: Document not found
 */
router.get(
  "/:zoho_id/documents/:document_id/download",
  requireAuth,
  downloadDocument,
);

export default router;
