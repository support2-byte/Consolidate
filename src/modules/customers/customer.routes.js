import express from "express";
import {
  createCustomer,
  getCustomerById,
  getCustomers,
  saveContacts,
  deleteContact,
  uploadDocument,
  deleteDocument,
  updateCustomer,
  getDocuments,
  downloadDocument,
  updateDocument,
  deleteCustomer,
  getCustomersPanel,
  getAppCustomerStatusMap,
  toggleAppCustomerAccess,
  bulkImportCustomersFromDocs,
  getLastCustomerSync,
  syncCustomer,
  setCustomerStatus,
} from "./customer.controller.js";
import { getCustomerPartyIds } from "./customer-party-ids.controller.js";
import upload from "../../middleware/upload.js";
import { requireAuth, requireRole } from "../auth/auth.middleware.js";
import {
  getCustomerParties,
  getCustomerPartyInvoices,
  getCustomerPartyOverview,
  getPartyFinanceMap,
} from "./customer-parties.controller.js";
import {
  addCustomerComment,
  getCustomerComments,
  getCustomerEmails,
  getCustomerKyc,
} from "./customer-extras.controller.js";
const router = express.Router();

/**
 * @swagger
 * /api/customers:
 *   post:
 *     summary: Create a new customer
 *     tags: [Customers]
 *     security:
 *       - cookieAuth: []
 *     requestBody:
 *       required: true
 *       content:
 *         application/json:
 *           schema:
 *             $ref: '#/components/schemas/CreateCustomerRequest'
 *     responses:
 *       201:
 *         description: Customer created
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/Customer'
 *       400:
 *         description: Invalid input
 */
router.post("/", requireAuth, createCustomer);

/**
 * @swagger
 * /api/customers/customerpanel:
 *   get:
 *     summary: Get customer panel/summary data
 *     tags: [Customers]
 *     security:
 *       - cookieAuth: []
 *     responses:
 *       200:
 *         description: Customer panel data
 */
router.get("/customerpanel", requireAuth, getCustomersPanel);

router.get("/status-map", requireAuth, getAppCustomerStatusMap);

router.get("/last-sync", requireAuth, getLastCustomerSync);

/**
 * @swagger
 * /api/customers/{id}:
 *   get:
 *     summary: Get a customer by ID
 *     tags: [Customers]
 *     security:
 *       - cookieAuth: []
 *     parameters:
 *       - in: path
 *         name: id
 *         required: true
 *         schema: { type: string }
 *     responses:
 *       200:
 *         description: Customer found
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/Customer'
 *       404:
 *         description: Customer not found
 */
router.get("/:id", requireAuth, getCustomerById);

/**
 * @swagger
 * /api/customers:
 *   get:
 *     summary: List all customers
 *     tags: [Customers]
 *     security:
 *       - cookieAuth: []
 *     responses:
 *       200:
 *         description: List of customers
 *         content:
 *           application/json:
 *             schema:
 *               type: array
 *               items:
 *                 $ref: '#/components/schemas/Customer'
 */
router.get("/", requireAuth, getCustomers);

/**
 * @swagger
 * /api/customers/{zoho_id}:
 *   put:
 *     summary: Update a customer
 *     tags: [Customers]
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
 *             $ref: '#/components/schemas/UpdateCustomerRequest'
 *     responses:
 *       200:
 *         description: Customer updated
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/Customer'
 *       404:
 *         description: Customer not found
 */
router.put("/:zoho_id", requireAuth, updateCustomer);

/**
 * @swagger
 * /api/customers/{zoho_id}:
 *   delete:
 *     summary: Delete a customer
 *     tags: [Customers]
 *     security:
 *       - cookieAuth: []
 *     parameters:
 *       - in: path
 *         name: zoho_id
 *         required: true
 *         schema: { type: string }
 *     responses:
 *       200:
 *         description: Customer deleted
 *       404:
 *         description: Customer not found
 */
router.delete("/:zoho_id", requireAuth, deleteCustomer);

/**
 * @swagger
 * /api/customers/{zoho_id}/contacts:
 *   post:
 *     summary: Save/replace contacts for a customer
 *     tags: [Customer Contacts]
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
 *             $ref: '#/components/schemas/SaveContactsRequest'
 *     responses:
 *       200:
 *         description: Contacts saved
 *         content:
 *           application/json:
 *             schema:
 *               type: array
 *               items:
 *                 $ref: '#/components/schemas/Contact'
 *       404:
 *         description: Customer not found
 */
router.post("/:zoho_id/contacts", requireAuth, saveContacts);

/**
 * @swagger
 * /api/customers/{zoho_id}/contacts/{contact_person_id}:
 *   delete:
 *     summary: Delete a customer contact
 *     tags: [Customer Contacts]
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
 * /api/customers/{zoho_id}/documents:
 *   post:
 *     summary: Upload a document for a customer
 *     tags: [Customer Documents]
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
 *               $ref: '#/components/schemas/CustomerDocument'
 *       400:
 *         description: Invalid file or missing file
 *       404:
 *         description: Customer not found
 */
router.post(
  "/:zoho_id/documents",
  requireAuth,
  upload.single("file"),
  uploadDocument,
);

/**
 * @swagger
 * /api/customers/{zoho_id}/documents:
 *   get:
 *     summary: List documents for a customer
 *     tags: [Customer Documents]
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
 *                 $ref: '#/components/schemas/CustomerDocument'
 *       404:
 *         description: Customer not found
 */
router.get("/:zoho_id/documents", requireAuth, getDocuments);

/**
 * @swagger
 * /api/customers/{zoho_id}/party-ids:
 *   get:
 *     summary: Read CNIC, Emirates ID and Passport from the Zoho contact
 *     tags: [Customers]
 *     security:
 *       - cookieAuth: []
 *     parameters:
 *       - in: path
 *         name: zoho_id
 *         required: true
 *         schema: { type: string }
 *     responses:
 *       200:
 *         description: Identity fields found in Zoho (empty strings when not set)
 *         content:
 *           application/json:
 *             schema:
 *               type: object
 *               properties:
 *                 success: { type: boolean }
 *                 linked: { type: boolean }
 *                 ids:
 *                   type: object
 *                   properties:
 *                     cnic: { type: string }
 *                     emiratesId: { type: string }
 *                     passport: { type: string }
 *       429:
 *         description: Zoho rate limit reached
 *       502:
 *         description: Zoho could not be reached
 */
router.get("/:zoho_id/party-ids", requireAuth, getCustomerPartyIds);

/**
 * @swagger
 * /api/customers/{zoho_id}/documents/{document_id}:
 *   put:
 *     summary: Update a customer document's metadata
 *     tags: [Customer Documents]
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
 *             $ref: '#/components/schemas/UpdateDocumentRequest'
 *     responses:
 *       200:
 *         description: Document updated
 *         content:
 *           application/json:
 *             schema:
 *               $ref: '#/components/schemas/CustomerDocument'
 *       404:
 *         description: Document not found
 */
router.put("/:zoho_id/documents/:document_id", requireAuth, updateDocument);

/**
 * @swagger
 * /api/customers/{zoho_id}/documents/{document_id}:
 *   delete:
 *     summary: Delete a customer document
 *     tags: [Customer Documents]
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
 * /api/customers/{zoho_id}/documents/{document_id}/download:
 *   get:
 *     summary: Download a customer document
 *     tags: [Customer Documents]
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

router.post("/toggle-access", requireAuth, toggleAppCustomerAccess);

router.post("/:zoho_id/sync", requireAuth, syncCustomer);

router.patch("/:zoho_id/status", requireAuth, setCustomerStatus);

router.post("/import-from-doc", requireAuth, bulkImportCustomersFromDocs);

router.get("/parties/:role", requireAuth, getCustomerParties);
router.get(
  "/finance/parties",
  requireAuth,
  requireRole("super admin", "admin", "accounts"),
  getPartyFinanceMap,
);
router.get("/:zoho_id/overview", requireAuth, getCustomerPartyOverview);
router.get(
  "/:zoho_id/invoices",
  requireAuth,
  requireRole("super admin", "admin", "accounts"),
  getCustomerPartyInvoices,
);
router.get(
  "/:zoho_id/kyc",
  requireAuth,
  requireRole("super admin", "admin"),
  getCustomerKyc,
);
router.get(
  "/:zoho_id/comments",
  requireAuth,
  requireRole("super admin", "admin"),
  getCustomerComments,
);
router.post(
  "/:zoho_id/comments",
  requireAuth,
  requireRole("super admin", "admin"),
  addCustomerComment,
);
router.get(
  "/:zoho_id/emails",
  requireAuth,
  requireRole("super admin", "admin"),
  getCustomerEmails,
);

export default router;
