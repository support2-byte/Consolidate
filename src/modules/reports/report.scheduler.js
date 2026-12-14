import cron from "node-cron";
import logger from "../../lib/logger.js";
import { runDailyReportEmail } from "./report.queue.service.js";

// const SCHEDULE = "*/03 * * * *";
const SCHEDULE = "0 22 * * *";
const TIMEZONE = "Asia/Dubai";

let task = null;

export const startReportScheduler = () => {
  if (task || process.env.REPORT_CRON_ENABLED === "false") return;
  task = cron.schedule(
    SCHEDULE,
    async () => {
      try {
        await runDailyReportEmail();
      } catch (err) {
        logger.error("[REPORT-CRON] failed", { err: err.message });
      }
    },
    { timezone: TIMEZONE },
  );
  logger.info(`[REPORT-CRON] scheduled "${SCHEDULE}" ${TIMEZONE}`);
};
