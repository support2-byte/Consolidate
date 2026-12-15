import app from "./src/app.js";
import { startBatchScheduler } from "./src/services/notifications/batchRunner.js";
import { startReportScheduler } from "./src/modules/reports/report.scheduler.js";
import { startStorageReminderScheduler } from "./src/modules/notifications/storageReminder.scheduler.js";
import logger from "./src/lib/logger.js";

const PORT = process.env.PORT || 5000;
const isProduction = process.env.NODE_ENV === "production";

const server = app.listen(PORT, "0.0.0.0", () => {
  logger.info("Server started", {
    host: "0.0.0.0",
    port: PORT,
    environment: process.env.NODE_ENV || "development",
  });

  if (isProduction) {
    startBatchScheduler();
    startReportScheduler();
    // startStorageReminderScheduler();
  } else {
    logger.info("Schedulers disabled (non-production environment)");
  }
});

server.on("error", (err) => {
  logger.error("Failed to start server", {
    error: err,
  });
  process.exit(1);
});
