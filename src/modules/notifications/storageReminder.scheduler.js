import cron from "node-cron";
import pool from "../../db/pool.js";
import logger from "../../lib/logger.js";
import { queueStorageReminders } from "../../services/reminders/storageReminder.service.js";
import { QUEUES } from "../../services/notifications/queueSenders.js";
import { triggerBatchTick } from "../../services/notifications/batchRunner.js";

const TIMEZONE = "Asia/Karachi";
const GENERATE_CRON = "0 22 * * *";
const AUTO_SEND_CRON = "5 22 * * *";
const QUEUE_KEY = "storageReminder";

const isProduction = () => process.env.NODE_ENV === "production";

export const autoSendStorageReminders = async () => {
  if (!isProduction()) return { started: false, reason: "not production" };

  const { table } = QUEUES[QUEUE_KEY];
  const { rows: pending } = await pool.query(
    `SELECT COUNT(*)::int AS n FROM ${table} WHERE status='pending'`,
  );
  if (!pending[0].n) {
    logger.info("[STORAGE-REMINDER] auto-send skipped, nothing pending");
    return { started: false, reason: "nothing pending" };
  }

  const { rows } = await pool.query(
    `INSERT INTO email_batch_jobs (queue_key) VALUES ($1)
     ON CONFLICT (queue_key) WHERE status = 'running' DO NOTHING
     RETURNING id`,
    [QUEUE_KEY],
  );
  if (!rows.length) {
    logger.info("[STORAGE-REMINDER] auto-send skipped, batch already running");
    return { started: false, reason: "already running" };
  }

  triggerBatchTick();
  logger.info("[STORAGE-REMINDER] auto-send started", {
    jobId: rows[0].id,
    pending: pending[0].n,
  });
  return { started: true, pending: pending[0].n };
};

export const startStorageReminderScheduler = () => {
  if (!isProduction()) return;

  cron.schedule(
    GENERATE_CRON,
    async () => {
      try {
        await queueStorageReminders({ queuedBy: "scheduler" });
      } catch (err) {
        logger.error("[STORAGE-REMINDER] scheduled queueing failed", {
          error: err.message,
        });
      }
    },
    { timezone: TIMEZONE },
  );

  cron.schedule(
    AUTO_SEND_CRON,
    async () => {
      try {
        await autoSendStorageReminders();
      } catch (err) {
        logger.error("[STORAGE-REMINDER] auto-send failed", {
          error: err.message,
        });
      }
    },
    { timezone: TIMEZONE },
  );

  logger.info("Storage reminder scheduler started");
};
