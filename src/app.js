import express from "express";
import cookieParser from "cookie-parser";
import cors from "cors";
import dotenv from "dotenv";
import path from "path";
import cron from "node-cron";
import rateLimit from "express-rate-limit";
import swaggerJsdoc from "swagger-jsdoc";
import swaggerUi from "swagger-ui-express";

import authRoutes from "./modules/auth/auth.routes.js";
import customerRoutes from "./modules/customers/customer.routes.js";
import vendorRoutes from "./modules/vendors/vendor.routes.js";
import containerRoutes from "./modules/containers/container.routes.js";
import orderRoutes from "./modules/orders/order.routes.js";
import consignmentRoutes from "./modules/consignments/consignment.routes.js";
import optionsRoutes from "./modules/options/options.routes.js";
import monitorRoutes from "./modules/monitoring/monitor.routes.js";
import internalRoutes from "./modules/internal/internal.routes.js";
import notificationRoutes from "./modules/notifications/notification.routes.js";
import kycRoutes from "./modules/kyc/kyc.routes.js";
import bookingRoutes from "./modules/booking-confirmation/booking.routes.js";
import invoiceRoutes from "./modules/invoices/invoice.routes.js";
import deliveryRoutes from "./modules/deliveries/delivery.routes.js";
import storageRoutes from "./modules/storage/storage.routes.js";
import dropOffRoutes from "./modules/drop-offs/drop-off.routes.js";
import addressRoutes from "./modules/address/address.routes.js";
import zohoInvoiceRoutes from "./modules/zoho-invoices/zoho-invoice.routes.js";
import etaMonitorRoutes from "./modules/eta-monitoring/etaMonitor.routes.js";
import rfdReportRoutes from "./modules/reports/report.routes.js";
import documentRoutes from "./modules/documents/documents.routes.js";

import { validateRequestParams } from "./middleware/securityValidator.js";

import {
  globalErrorHandler,
  notFoundHandler,
} from "./middleware/errorHandler.js";

import { runEtaMonitor } from "./modules/eta-monitoring/etaMonitor.service.js";

dotenv.config();

const app = express();

app.set("trust proxy", 1);

const globalLimiter = rateLimit({
  windowMs: 15 * 60 * 1000,
  limit: 500,
  standardHeaders: "draft-8",
  legacyHeaders: false,
  message: {
    success: false,
    message: "Too many requests. Please try again later.",
  },
});

const authLimiter = rateLimit({
  windowMs: 15 * 60 * 1000,
  limit: 30,
  standardHeaders: "draft-8",
  legacyHeaders: false,
  message: {
    success: false,
    message: "Too many authentication attempts. Please try again later.",
  },
});

const allowedOrigins = process.env.CLIENT_ORIGINS
  ? process.env.CLIENT_ORIGINS.split(",")
      .map((o) => o.trim())
      .filter(Boolean)
  : [
      "http://localhost:5173",
      "http://localhost:5174",
      "http://localhost:5175",
      "http://192.168.100.104:8081",
      "https://orders.royalgulfshipping.com",
      "https://trackorder.royalgulfshipping.com",
      "https://consolidate-forms.onrender.com",
    ];

function isOriginAllowed(origin) {
  if (!origin || origin === "null") return true;

  return allowedOrigins.some((pattern) => {
    if (pattern.endsWith(":*")) {
      const base = pattern.slice(0, -2);
      return origin.startsWith(base + ":") || origin === base;
    }

    return origin === pattern;
  });
}

app.use(
  cors({
    origin: function (origin, callback) {
      if (isOriginAllowed(origin)) {
        callback(null, true);
      } else {
        console.log(`Rejected origin: ${origin}`);
        callback(new Error("Not allowed by CORS"));
      }
    },
    credentials: true,
    methods: ["GET", "POST", "PUT", "DELETE", "PATCH", "OPTIONS"],
    allowedHeaders: ["Content-Type", "Authorization"],
  }),
);

app.use("/auth", authLimiter);

app.use("/api", globalLimiter);

app.use(express.json());
app.use(cookieParser());

app.use("/", (req, res, next) => {
  res.on("finish", () => {
    const tag = res.get("X-Cache") === "HIT" ? " [CACHED]" : "";
    console.log(`${req.method} ${req.path}${tag}`);
  });
  next();
});

const swaggerSpec = swaggerJsdoc({
  definition: {
    openapi: "3.0.0",
    info: {
      title: "Consolidate Dashboard API",
      version: "1.0.0",
      description: "API documentation for the Consolidate Dashboard backend",
    },
    servers: [
      {
        url: "http://localhost:5000",
        description: "Local dev server",
      },
      {
        url: "https://consolidate.onrender.com",
        description: "Production server",
      },
    ],
    components: {
      securitySchemes: {
        cookieAuth: {
          type: "apiKey",
          in: "cookie",
          name: "accessToken",
        },
      },
    },
  },
  apis: [
    "./src/modules/**/*.routes.js",
    "./src/modules/**/*Routes.js",
    "./src/modules/**/*.schemas.js",
  ],
});

app.use("/api-docs", swaggerUi.serve, swaggerUi.setup(swaggerSpec));

app.get("/api-docs.json", (_req, res) => {
  res.setHeader("Content-Type", "application/json");
  res.send(swaggerSpec);
});

app.use(validateRequestParams);

app.use("/auth", authRoutes);
app.use("/api/customers", customerRoutes);
app.use("/api/vendors", vendorRoutes);
app.use("/api/containers", containerRoutes);
app.use("/api/orders", orderRoutes);
app.use("/api/consignments", consignmentRoutes);
app.use("/api/options", optionsRoutes);
app.use("/api/monitoring", monitorRoutes);
app.use("/api/internal", internalRoutes);
app.use("/api/notifications", notificationRoutes);
app.use("/api/kyc", kycRoutes);
app.use("/api/booking", bookingRoutes);
app.use("/api/invoices", invoiceRoutes);
app.use("/api/deliveries", deliveryRoutes);
app.use("/api/storage", storageRoutes);
app.use("/api/drop-off", dropOffRoutes);
app.use("/api/address", addressRoutes);
app.use("/api/zoho-invoice", zohoInvoiceRoutes);
app.use("/api/eta-monitor", etaMonitorRoutes);
app.use("/api/reports", rfdReportRoutes);
app.use("/api/signing", documentRoutes);

app.use("/uploads", express.static(path.join(process.cwd(), "uploads")));

app.get("/health", (_req, res) => {
  res.json({
    status: "ok",
    time: new Date().toISOString(),
  });
});

app.use(notFoundHandler);
app.use(globalErrorHandler);

cron.schedule(
  "0 0 * * *",
  async () => {
    console.log("[CRON] ETA monitor triggered:", new Date().toISOString());

    try {
      await runEtaMonitor();
      console.log("[CRON] ETA monitor completed successfully");
    } catch (e) {
      console.error("[CRON] ETA monitor failed:", e);
    }
  },
  {
    timezone: "Asia/Karachi",
  },
);

console.log("[CRON] ETA monitor scheduler registered");

export default app;
