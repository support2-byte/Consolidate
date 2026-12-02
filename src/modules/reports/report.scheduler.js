import cron from "node-cron";
import logger from "../../services/logger.js";
import { runDailyReportEmail } from "./report.queue.service.js";

// 17:00 UK time every day. node-cron converts from the named zone, so it is
// correct on a UTC server and follows the UK summer/winter clock change
// (17:00 UTC in winter, 16:00 UTC in summer).

// const SCHEDULE = "*/10 * * * *";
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
