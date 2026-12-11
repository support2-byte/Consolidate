import express from "express";
import {
  getBanks,
  getPaymentTypes,
  getVessels,
  createVessel,
  updateVessel,
  deleteVessel,
  getShippingLines,
  getCurrencies,
  createPaymentType,
  updatePaymentType,
  deletePaymentType,
  getCategories,
  createCategory,
  updateCategory,
  deleteCategory,
  getSubcategories,
  createSubcategory,
  updateSubcategory,
  deleteSubcategory,
  getPlaces,
  createPlace,
  updatePlace,
  deletePlace,
  getThirdParties,
  createThirdParty,
  updateThirdParty,
  createBank,
  updateBank,
  deleteBank,
  getAllStatus,
  updateStatus,
  addNewStatus,
  deleteStatus,
  createBugReport,
  getBugReports,
  updateBugReport,
  deleteBugReport,
  getDashboardData,
  toggleSendEmail,
  getModules,
  createCompany,
  getCompanies,
  updateCompany,
  createDocumentTemplate,
  getDocumentTemplates,
  updateDocumentTemplate,
  createDriver,
  getDrivers,
  updateDriver,
  deleteDriver,
  getDriverTrucks,
  createDriverTruck,
  updateDriverTruck,
  deleteDriverTruck,
  createSystemSetting,
  deleteSystemSetting,
  updateSystemSetting,
  getSystemSettings,
  setThirdPartyStatus,
} from "./options.controller.js";
import { bugReportUpload, companyUpload } from "../../middleware/upload.js";
import { requireAuth } from "../auth/auth.middleware.js";
import { cacheRoute, invalidateCache } from "../../middleware/cacheRoute.js";

const router = express.Router();

router.get("/banks", requireAuth, cacheRoute("banks", 300), getBanks);
router.get("/vessels", requireAuth, cacheRoute("vessels", 300), getVessels);
router.get(
  "/shipping-lines",
  requireAuth,
  cacheRoute("vessels", 300),
  getShippingLines,
);
router.get(
  "/currencies",
  requireAuth,
  cacheRoute("vessels", 300),
  getCurrencies,
);

router.get(
  "/payment-types/crud",
  requireAuth,
  cacheRoute("payment-types", 300),
  getPaymentTypes,
);
router.post(
  "/payment-types",
  requireAuth,
  invalidateCache("payment-types"),
  createPaymentType,
);
router.put(
  "/payment-types/:id",
  requireAuth,
  invalidateCache("payment-types"),
  updatePaymentType,
);
router.delete(
  "/payment-types/:id",
  requireAuth,
  invalidateCache("payment-types"),
  deletePaymentType,
);

router.get(
  "/vessels/crud",
  requireAuth,
  cacheRoute("vessels", 300),
  getVessels,
);
router.post("/vessels", requireAuth, invalidateCache("vessels"), createVessel);
router.put(
  "/vessels/:id",
  requireAuth,
  invalidateCache("vessels"),
  updateVessel,
);
router.delete(
  "/vessels/:id",
  requireAuth,
  invalidateCache("vessels"),
  deleteVessel,
);

router.get(
  "/categories/crud",
  requireAuth,
  cacheRoute("categories", 300),
  getCategories,
);
router.post(
  "/categories",
  requireAuth,
  invalidateCache("categories"),
  createCategory,
);
router.put(
  "/categories/:id",
  requireAuth,
  invalidateCache("categories"),
  updateCategory,
);
router.delete(
  "/categories/:id",
  requireAuth,
  invalidateCache("categories"),
  deleteCategory,
);

router.get(
  "/subcategories/crud",
  requireAuth,
  cacheRoute("categories", 300),
  getSubcategories,
);
router.post(
  "/subcategories",
  requireAuth,
  invalidateCache("categories"),
  createSubcategory,
);
router.put(
  "/subcategories/:id",
  requireAuth,
  invalidateCache("categories"),
  updateSubcategory,
);
router.delete(
  "/subcategories/:id",
  requireAuth,
  invalidateCache("categories"),
  deleteSubcategory,
);

router.get("/places/crud", requireAuth, cacheRoute("places", 300), getPlaces);
router.post("/places", requireAuth, invalidateCache("places"), createPlace);
router.put("/places/:id", requireAuth, invalidateCache("places"), updatePlace);
router.delete(
  "/places/:id",
  requireAuth,
  invalidateCache("places"),
  deletePlace,
);

router.get(
  "/thirdParty/crud",
  requireAuth,
  cacheRoute("third-parties", 300),
  getThirdParties,
);
router.post(
  "/thirdParty",
  requireAuth,
  invalidateCache("third-parties"),
  createThirdParty,
);
router.put(
  "/thirdParty/:id",
  requireAuth,
  invalidateCache("third-parties"),
  updateThirdParty,
);
router.patch(
  "/thirdParty/:id/status",
  requireAuth,
  invalidateCache("third-parties"),
  setThirdPartyStatus,
);

router.get("/banks/crud", requireAuth, cacheRoute("banks", 300), getBanks);
router.post("/banks", requireAuth, invalidateCache("banks"), createBank);
router.put("/banks/:id", requireAuth, invalidateCache("banks"), updateBank);
router.delete("/banks/:id", requireAuth, invalidateCache("banks"), deleteBank);

router.get(
  "/allStatus",
  requireAuth,
  cacheRoute("statuses", 300),
  getAllStatus,
);
router.put(
  "/updateStatus/:id",
  requireAuth,
  invalidateCache("statuses"),
  updateStatus,
);
router.put(
  "/toggleSendEmail/:id",
  requireAuth,
  invalidateCache("statuses"),
  toggleSendEmail,
);
router.post(
  "/addStatus",
  requireAuth,
  invalidateCache("statuses"),
  addNewStatus,
);
router.delete(
  "/deleteStatus/:id",
  requireAuth,
  invalidateCache("statuses"),
  deleteStatus,
);

router.post(
  "/bug-report",
  requireAuth,
  bugReportUpload.array("attachments", 3),
  createBugReport,
);
router.get("/bug-report", requireAuth, getBugReports);
router.put(
  "/bug-report/:id",
  requireAuth,
  bugReportUpload.array("attachments", 3),
  updateBugReport,
);
router.delete("/bug-report/:id", requireAuth, deleteBugReport);

router.get("/dashboard", requireAuth, getDashboardData);
router.get("/modules", requireAuth, getModules);

router.post(
  "/companies",
  requireAuth,
  invalidateCache("companies", "documents", "order-company"),
  companyUpload,
  createCompany,
);
router.get(
  "/companies",
  requireAuth,
  cacheRoute("companies", 300),
  getCompanies,
);
router.get(
  "/companies/:id",
  requireAuth,
  cacheRoute("companies", 300),
  getCompanies,
);
router.put(
  "/companies/:id",
  requireAuth,
  invalidateCache("companies", "documents", "order-company"),
  companyUpload,
  updateCompany,
);

router.post(
  "/documents",
  requireAuth,
  invalidateCache("documents"),
  createDocumentTemplate,
);
router.get(
  "/documents",
  requireAuth,
  cacheRoute("documents", 300),
  getDocumentTemplates,
);
router.get(
  "/documents/:id",
  requireAuth,
  cacheRoute("documents", 300),
  getDocumentTemplates,
);
router.put(
  "/documents/:id",
  requireAuth,
  invalidateCache("documents"),
  updateDocumentTemplate,
);

router.get("/drivers", requireAuth, cacheRoute("drivers", 300), getDrivers);
router.post("/drivers", requireAuth, invalidateCache("drivers"), createDriver);
router.put(
  "/drivers/:id",
  requireAuth,
  invalidateCache("drivers"),
  updateDriver,
);
router.delete(
  "/drivers/:id",
  requireAuth,
  invalidateCache("drivers"),
  deleteDriver,
);

router.get(
  "/driver-trucks",
  requireAuth,
  cacheRoute("drivers", 30),
  getDriverTrucks,
);
router.post(
  "/driver-trucks",
  requireAuth,
  invalidateCache("drivers"),
  createDriverTruck,
);
router.put(
  "/driver-trucks/:id",
  requireAuth,
  invalidateCache("drivers"),
  updateDriverTruck,
);
router.delete(
  "/driver-trucks/:id",
  requireAuth,
  invalidateCache("drivers"),
  deleteDriverTruck,
);

router.get(
  "/system-settings",
  cacheRoute("system-settings", 300),
  getSystemSettings,
);

router.put(
  "/system-settings",
  requireAuth,
  invalidateCache("system-settings"),
  updateSystemSetting,
);

router.post(
  "/system-settings",
  requireAuth,
  invalidateCache("system-settings"),
  createSystemSetting,
);

router.delete(
  "/system-settings/:id",
  requireAuth,
  invalidateCache("system-settings"),
  deleteSystemSetting,
);

export default router;
