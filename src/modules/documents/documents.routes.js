import express from "express";
import {
  getSigningRegistry,
  createSigningRequest,
  listSigningRequests,
  getSigningRequest,
  getSigningDocument,
  resendSigningParty,
  revokeSigningRequest,
  retryFinalizeDocument,
  publicGetSigning,
  publicVerifyOtp,
  publicGetDocuments,
  publicSubmitSigning,
  reviewSigningParty,
  reviewSigningDocument,
  createBookingSigningRequest,
  reissueBookingParty,
  publicPreviewSigning,
  getBookingOverview,
  getOrderDocuments,
} from "./documents.controller.js";
import { bookingConfirmationUpload } from "../../middleware/upload.js";
import { requireAuth } from "../auth/auth.middleware.js";
const router = express.Router();

const hits = new Map();
const limit = (max, windowMs) => (req, res, next) => {
  const key = `${req.ip}:${req.path.replace(/\/[^/]{20,}/, "/:t")}`;
  const now = Date.now();
  const arr = (hits.get(key) || []).filter((t) => now - t < windowMs);
  if (arr.length >= max) {
    return res.status(429).json({
      success: false,
      message: "Too many attempts. Please wait a few minutes.",
    });
  }
  arr.push(now);
  hits.set(key, arr);
  next();
};
setInterval(() => hits.clear(), 60 * 60 * 1000).unref();

router.get("/registry", requireAuth, getSigningRegistry);
router.get("/requests", requireAuth, listSigningRequests);
router.post("/requests", requireAuth, createSigningRequest);
router.post("/bookings", requireAuth, createBookingSigningRequest);
router.get("/bookings/overview", requireAuth, getBookingOverview);
router.get("/orders/:orderId/documents", requireAuth, getOrderDocuments);
router.get("/requests/:id", requireAuth, getSigningRequest);
router.get("/requests/:id/documents/:docId", requireAuth, getSigningDocument);
router.post(
  "/requests/:id/documents/:docId/finalize",
  requireAuth,
  retryFinalizeDocument,
);
router.post(
  "/requests/:id/parties/:partyId/resend",
  requireAuth,
  resendSigningParty,
);
router.post(
  "/requests/:id/documents/:docId/review",
  requireAuth,
  reviewSigningDocument,
);
router.post(
  "/requests/:id/parties/:partyId/review",
  requireAuth,
  reviewSigningParty,
);
router.post(
  "/requests/:id/parties/:partyId/reissue",
  requireAuth,
  reissueBookingParty,
);
router.post("/requests/:id/revoke", requireAuth, revokeSigningRequest);

router.get("/public/:token", limit(60, 10 * 60 * 1000), publicGetSigning);
router.post(
  "/public/:token/verify-otp",
  limit(15, 10 * 60 * 1000),
  publicVerifyOtp,
);
router.post(
  "/public/:token/preview",
  limit(60, 10 * 60 * 1000),
  express.json({ limit: "1mb" }),
  publicPreviewSigning,
);
router.get(
  "/public/:token/documents",
  limit(60, 10 * 60 * 1000),
  publicGetDocuments,
);
router.post(
  "/public/:token/submit",
  limit(10, 10 * 60 * 1000),
  bookingConfirmationUpload,
  publicSubmitSigning,
);

export default router;
