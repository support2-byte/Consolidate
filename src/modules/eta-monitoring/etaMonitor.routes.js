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
import { cacheRoute, invalidateCache } from "../../middleware/cacheRoute.js";

const router = Router();

router.post("/run", requireAuth, invalidateCache("eta-monitor"), runNow);

router.get(
  "/items",
  requireAuth,
  cacheRoute("eta-monitor", 60),
  getMonitorItems,
);
router.post(
  "/items/:orderItemId/delay",
  requireAuth,
  invalidateCache("eta-monitor"),
  markDelayed,
);
router.put(
  "/items/:orderItemId/eta",
  requireAuth,
  invalidateCache("eta-monitor"),
  updateItemEtaFromMonitor,
);

router.get(
  "/consignments",
  requireAuth,
  cacheRoute("eta-monitor", 60),
  getMonitorConsignments,
);
router.post(
  "/consignments/:id/delay",
  requireAuth,
  invalidateCache("eta-monitor"),
  markConsignmentDelayed,
);
router.put(
  "/consignments/:id/eta",
  requireAuth,
  invalidateCache("eta-monitor"),
  updateConsignmentEtaFromMonitor,
);

router.get("/log", requireAuth, cacheRoute("eta-monitor", 60), getMonitorLog);
router.get(
  "/statuses",
  requireAuth,
  cacheRoute("eta-monitor", 60),
  getStatusOptions,
);
router.get(
  "/consignment-statuses",
  requireAuth,
  cacheRoute("eta-monitor", 60),
  getConsignmentStatusOptions,
);

export default router;
