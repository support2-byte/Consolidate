import { transporter } from "./nodeMailer.js";
import logger from "../../lib/logger.js";

export const sendStorageReminderEmail = async ({ email, subject, html }) => {
  try {
    await transporter.sendMail({
      from: process.env.GMAIL_FROM_ADDRESS || process.env.GMAIL_USER,
      to: email,
      subject,
      html,
    });
    return { success: true };
  } catch (error) {
    logger.error("Failed to send storage reminder email", {
      email,
      error: error.message,
    });
    return { success: false, error: error.message };
  }
};
