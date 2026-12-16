import express from "express";
import { requireAuth, requireRole } from "../auth/auth.middleware.js";
import { previewReport, pdfReport, queueReports } from "./report.controller.js";

const router = express.Router();
const adminOnly = requireRole("super admin", "admin");

router.get("/rfd-outstanding", requireAuth, adminOnly, previewReport("rfd"));
router.get("/rfd-outstanding/pdf", requireAuth, adminOnly, pdfReport("rfd"));
router.get("/status", requireAuth, adminOnly, previewReport("status"));
router.get("/status/pdf", requireAuth, adminOnly, pdfReport("status"));
router.get("/collected", requireAuth, adminOnly, previewReport("collected"));
router.get("/collected/pdf", requireAuth, adminOnly, pdfReport("collected"));
router.get("/due", requireAuth, adminOnly, previewReport("due"));
router.get("/due/pdf", requireAuth, adminOnly, pdfReport("due"));
router.post("/send", requireAuth, adminOnly, queueReports);

export default router;
