import { Router } from "express";
import {
  runNow,
  markDelayed,
  updateItemEtaFromMonitor,
  getMonitorItems,
  getMonitorConsignments,
  markConsignmentDelayed,
  updateConsignmentEtaFromMonitor,
  getMonitorLog,
  getStatusOptions,
  getConsignmentStatusOptions,
} from "./etaMonitor.controller.js";
import { requireAuth } from "../auth/auth.middleware.js";

const router = Router();

router.post("/run", requireAuth, runNow);

router.get("/items", requireAuth, getMonitorItems);
router.post("/items/:orderItemId/delay", requireAuth, markDelayed);
router.put("/items/:orderItemId/eta", requireAuth, updateItemEtaFromMonitor);

router.get("/consignments", requireAuth, getMonitorConsignments);
router.post("/consignments/:id/delay", requireAuth, markConsignmentDelayed);
router.put(
  "/consignments/:id/eta",
  requireAuth,
  updateConsignmentEtaFromMonitor,
);

router.get("/log", requireAuth, getMonitorLog);
router.get("/statuses", getStatusOptions);
router.get("/consignment-statuses", requireAuth, getConsignmentStatusOptions);

export default router;
