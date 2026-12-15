import logger from "../../lib/logger.js";
import {
  emptyPartyIds,
  fetchZohoPartyDetails,
  isZohoContactId,
} from "../../services/orders/partyIds.js";

export async function getCustomerPartyIds(req, res) {
  const { zoho_id } = req.params;

  if (!isZohoContactId(zoho_id)) {
    return res.json({
      success: true,
      linked: false,
      ids: emptyPartyIds(),
      notes: "",
    });
  }

  try {
    const { ids, notes } = await fetchZohoPartyDetails(zoho_id);
    return res.json({ success: true, linked: true, ids, notes });
  } catch (err) {
    logger.error("Failed to fetch party identity fields from Zoho", {
      zoho_id,
      status: err.response?.status,
      message: err.response?.data?.message || err.message,
    });
    return res.status(err.response?.status === 429 ? 429 : 502).json({
      success: false,
      message: "Could not fetch identity details from Zoho",
    });
  }
}
