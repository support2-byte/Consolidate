import pool from "../../db/pool.js";
import axios from "axios";
import fs from "fs";
import FormData from "form-data";
import crypto from "crypto";
import path from "path";
import { getZohoAccessToken } from "../../services/getZohoAccessToken.js";
import logger from "../../services/logger.js";

const ORG_ID = process.env.ZOHO_BOOKS_ORG_ID;

// Turns a Zoho address object (or a legacy JSON string) into plain text.
// Plain strings are returned as-is. Returns null when there is nothing to store.
function formatAddress(addr) {
  if (!addr) return null;
  let obj = addr;
  if (typeof addr === "string") {
    const t = addr.trim();
    if (!t.startsWith("{")) return t || null;
    try {
      obj = JSON.parse(t);
    } catch {
      return t;
    }
  }
  if (typeof obj !== "object") return null;
  const parts = [
    obj.address,
    obj.street2,
    obj.city,
    obj.state,
    obj.zip,
    obj.country,
  ]
    .map((p) => (p == null ? "" : String(p).trim()))
    .filter(Boolean);
  return parts.length ? parts.join(", ") : null;
}

async function logCustomerSync(
  req,
  { mode, zohoId = null, status, message = null, fetched = 0 },
) {
  try {
    await pool.query(
      `INSERT INTO customer_sync_log (mode, zoho_id, status, message, fetched, synced_by)
       VALUES ($1, $2, $3, $4, $5, $6)`,
      [mode, zohoId, status, message, fetched, req.user?.email ?? null],
    );
  } catch (err) {
    logger.warn("Failed to log customer sync", { message: err.message });
  }
}

export async function getLastCustomerSync(req, res) {
  try {
    const { rows } = await pool.query(
      `SELECT l.mode, l.status, l.message, l.fetched, l.synced_at,
              COALESCE(u.name, l.synced_by) AS synced_by
       FROM customer_sync_log l
       LEFT JOIN users u ON LOWER(u.email) = LOWER(l.synced_by)
       WHERE l.mode IN ('recent', 'full') AND l.status = 'success'
       ORDER BY l.synced_at DESC
       LIMIT 1`,
    );
    res.json(rows[0] || null);
  } catch (err) {
    res.status(500).json({ error: "Failed to fetch last sync" });
  }
}

export async function syncCustomer(req, res) {
  const { zoho_id } = req.params;

  if (zoho_id.startsWith("LOCAL-")) {
    return res
      .status(400)
      .json({ error: "Local customers are not linked to Zoho" });
  }

  try {
    const token = await getZohoAccessToken();
    const zohoRes = await axios.get(
      `https://www.zohoapis.com/books/v3/contacts/${zoho_id}`,
      {
        headers: {
          Authorization: `Zoho-oauthtoken ${token}`,
          "Content-Type": "application/json",
        },
        params: { organization_id: process.env.ZOHO_BOOKS_ORG_ID },
      },
    );
    const z = zohoRes.data.contact;

    const zohoEmail =
      z.email ||
      z.contact_persons?.find((cp) => cp.is_primary_contact)?.email ||
      null;
    const zohoAddress = formatAddress(z.billing_address);

    const { rows } = await pool.query(
      `UPDATE customers SET
         contact_name  = COALESCE($2, contact_name),
         email         = COALESCE($3, email),
         phone_number  = COALESCE($4, phone_number),
         address       = COALESCE($5, address),
         zoho_notes    = COALESCE($6, zoho_notes),
         contact_type  = COALESCE($7, contact_type),
         created_by    = COALESCE($8, created_by),
         modified_by   = COALESCE($9, modified_by),
         created_time  = COALESCE($10, created_time),
         modified_time = COALESCE($11, modified_time)
       WHERE zoho_id = $1
       RETURNING *`,
      [
        zoho_id,
        z.contact_name || null,
        zohoEmail,
        z.phone || z.mobile || null,
        zohoAddress,
        z.notes || null,
        z.contact_type || null,
        z.created_by_name || null,
        z.custom_fields?.find((cf) => cf.label === "Updated By")?.value || null,
        z.created_time ? new Date(z.created_time).toISOString() : null,
        z.last_modified_time
          ? new Date(z.last_modified_time).toISOString()
          : null,
      ],
    );

    if (!rows.length) {
      return res.status(404).json({ error: "Customer not found" });
    }

    await logCustomerSync(req, {
      mode: "single",
      zohoId: zoho_id,
      status: "success",
      fetched: 1,
    });

    res.json(rows[0]);
  } catch (err) {
    logger.error("Customer sync failed", {
      zoho_id,
      status: err.response?.status,
      message: err.response?.data?.message || err.message,
    });
    await logCustomerSync(req, {
      mode: "single",
      zohoId: zoho_id,
      status: "failed",
      message: err.response?.data?.message || err.message,
    });
    const status =
      err.response?.status === 401 ? 502 : err.response?.status || 500;
    res.status(status).json({
      error: `Failed to sync customer: ${err.response?.data?.message || err.message}`,
    });
  }
}

// Local-only active/inactive toggle. Does not touch Zoho or modified_time
// (modified_time is used as the "recent sync" watermark).
export async function setCustomerStatus(req, res) {
  const { zoho_id } = req.params;
  const { status } = req.body ?? {};

  if (typeof status !== "boolean") {
    return res.status(400).json({ error: "status must be a boolean" });
  }

  try {
    const { rows } = await pool.query(
      `UPDATE customers SET status = $1 WHERE zoho_id = $2 RETURNING zoho_id, status`,
      [status, zoho_id],
    );
    if (!rows.length) {
      return res.status(404).json({ error: "Customer not found" });
    }
    res.json(rows[0]);
  } catch (err) {
    logger.error("Failed to update customer status", {
      zoho_id,
      message: err.message,
    });
    res.status(500).json({ error: "Failed to update customer status" });
  }
}

export async function getCustomersPanel(req, res) {
  try {
    const { limit = 6000, mode = "recent" } = req.query;
    const isFull = mode === "full";

    if (
      isFull &&
      !["admin", "super admin"].includes(req.user?.roleName?.toLowerCase())
    ) {
      return res.status(403).json({ error: "Only admins can run a full sync" });
    }

    if (!process.env.ZOHO_BOOKS_ORG_ID) {
      throw new Error("Missing ZOHO_BOOKS_ORG_ID in environment variables");
    }

    const token = await getZohoAccessToken();
    const baseUrl = "https://www.zohoapis.com/books/v3/contacts";

    let page = 1;
    const per_page = 200;
    let allCustomers = [];
    let hasMore = true;

    let since = null;
    if (!isFull) {
      const { rows: w } = await pool.query(
        `SELECT MAX(modified_time) AS since FROM customers WHERE zoho_id NOT LIKE 'LOCAL-%'`,
      );
      since = w[0].since ? new Date(w[0].since) : null;
    }

    while (hasMore) {
      const zohoRes = await axios.get(baseUrl, {
        headers: {
          Authorization: `Zoho-oauthtoken ${token}`,
          "Content-Type": "application/json",
        },
        params: {
          organization_id: process.env.ZOHO_BOOKS_ORG_ID,
          contact_type: "customer",
          page,
          per_page,
          ...(since && { sort_column: "last_modified_time", sort_order: "D" }),
        },
      });

      if (zohoRes.data.code !== 0) {
        throw new Error(
          `Zoho API error: ${zohoRes.data.message || "Unknown error"}`,
        );
      }

      let contacts = zohoRes.data.contacts || [];
      let reachedOld = false;
      if (since) {
        const fresh = contacts.filter(
          (c) => new Date(c.last_modified_time) > since,
        );
        reachedOld = fresh.length < contacts.length;
        contacts = fresh;
      }
      allCustomers.push(...contacts);

      const pageContext = zohoRes.data.page_context || {};
      hasMore = !reachedOld && (pageContext.has_more_page || false);

      logger.info("Zoho page fetched", {
        page,
        count: contacts.length,
        total: allCustomers.length,
        hasMore,
      });

      page++;
      if (hasMore) await new Promise((r) => setTimeout(r, 800));
    }

    logger.info("Zoho fetch complete", { total: allCustomers.length });

    for (const c of allCustomers) {
      if (!c.contact_id) continue;

      const addressStr = formatAddress(c.billing_address);
      const createdTime = c.created_time
        ? new Date(c.created_time).toISOString()
        : null;
      const modifiedTime = c.last_modified_time
        ? new Date(c.last_modified_time).toISOString()
        : null;

      await pool.query(
        `INSERT INTO customers 
          (zoho_id, contact_name, email, address, zoho_notes, associated_by, 
           system_notes, contact_type, status, created_by, modified_by, 
           created_time, modified_time, phone_number)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
         ON CONFLICT (zoho_id) DO UPDATE SET
           contact_name  = EXCLUDED.contact_name,
           email         = EXCLUDED.email,
           address       = EXCLUDED.address,
           zoho_notes    = EXCLUDED.zoho_notes,
           contact_type  = EXCLUDED.contact_type,
           created_by    = EXCLUDED.created_by,
           modified_by   = EXCLUDED.modified_by,
           created_time  = EXCLUDED.created_time,
           modified_time = EXCLUDED.modified_time,
           phone_number  = EXCLUDED.phone_number`,
        [
          c.contact_id,
          c.contact_name || null,
          c.email || null,
          addressStr,
          c.notes || null,
          null,
          null,
          c.contact_type || null,
          c.status === "active",
          c.created_by_name || null,
          c.custom_fields?.find((cf) => cf.label === "Updated By")?.value ||
            null,
          createdTime,
          modifiedTime,
          c.phone || null,
        ],
      );
    }

    const limitVal = parseInt(limit);
    const limitQuery = limitVal > 0 ? "LIMIT $1" : "";
    const queryParams = limitQuery ? [limitVal] : [];

    const { rows } = await pool.query(
      `SELECT * FROM customers ORDER BY created_time DESC ${limitQuery}`,
      queryParams,
    );

    await logCustomerSync(req, {
      mode,
      status: "success",
      fetched: allCustomers.length,
    });

    res.json(rows);
  } catch (err) {
    logger.error("Zoho sync failed", {
      message: err.message,
      status: err.response?.status,
    });
    await logCustomerSync(req, {
      mode: req.query.mode === "full" ? "full" : "recent",
      status: "failed",
      message: err.response?.data?.message || err.message,
    });

    const status = err.response?.status || 500;
    const msg = err.response?.data?.message || err.message;

    if (status === 404) {
      return res.status(400).json({
        error: `Zoho returned 404 - check organization_id (${process.env.ZOHO_BOOKS_ORG_ID}) or API domain`,
      });
    }

    res.status(status).json({ error: `Failed to sync customers: ${msg}` });
  }
}

export async function getCustomers(req, res) {
  try {
    const { search = "", limit = 50 } = req.query;

    let query = "SELECT * FROM customers WHERE 1=1";
    let params = [];

    if (search.trim() && search !== "All") {
      // Ignore 'All' for full list
      query += " AND (contact_name ILIKE $1 OR email ILIKE $1)";
      params.push(`%${search.trim()}%`);
    }

    query += ` ORDER BY created_time DESC LIMIT $${params.length + 1}`;
    params.push(parseInt(limit));
    const { rows } = await pool.query(query, params);
    res.json(rows);
  } catch (err) {
    console.error("Error fetching customers:", err);
    res.status(500).json({ error: "Failed to fetch customers" });
  }
}

export async function deleteCustomer(req, res) {
  const { zoho_id } = req.params;

  try {
    let zohoData = null;
    if (!zoho_id.startsWith("LOCAL-")) {
      const token = await getZohoAccessToken();
      const zohoRes = await axios.delete(
        `https://www.zohoapis.com/books/v3/contacts/${zoho_id}`,
        {
          headers: {
            Authorization: `Zoho-oauthtoken ${token}`,
            "Content-Type": "application/json",
          },
          params: { organization_id: process.env.ZOHO_BOOKS_ORG_ID },
        },
      );
      zohoData = zohoRes.data;
    }

    const { rows } = await pool.query(
      `DELETE FROM customers WHERE zoho_id = $1 RETURNING zoho_id, contact_name, contact_type`,
      [zoho_id],
    );
    if (!rows.length) {
      return res.status(404).json({ error: "Customer not found in local DB" });
    }

    res.status(200).json({
      message: "Customer deleted successfully",
      deleted: rows[0],
      zoho_response: zohoData,
    });
  } catch (err) {
    console.error("Delete customer failed:", err.response?.data || err.message);
    res.status(err.response?.status || 500).json({
      error: err.response?.data?.message || "Failed to delete customer",
    });
  }
}

export async function saveContacts(req, res) {
  const { zoho_id, contacts } = req.body;

  if (!zoho_id) {
    console.error("Missing zoho_id in request body");
    return res.status(400).json({ error: "zoho_id is required" });
  }
  if (!Array.isArray(contacts) || contacts.length === 0) {
    console.error("Invalid or empty contacts array");
    return res
      .status(400)
      .json({ error: "Contacts array is required and must not be empty" });
  }

  try {
    const token = await getZohoAccessToken();
    if (!token) {
      console.error("Failed to retrieve Zoho access token");
      throw new Error("Failed to retrieve Zoho access token");
    }

    const headers = {
      Authorization: `Zoho-oauthtoken ${token}`,
      "Content-Type": "application/json",
    };
    const params = { organization_id: process.env.ZOHO_BOOKS_ORG_ID };

    const updatedContacts = [];
    for (const contact of contacts) {
      const payload = {
        first_name: contact.name.split(" ")[0] || "",
        last_name: contact.name.split(" ").slice(1).join(" ") || "",
        phone: contact.phone || "",
      };

      if (process.env.ZOHO_ALLOW_EMAIL === "true" && contact.email) {
        payload.email = contact.email;
      }

      let response;
      try {
        if (contact.isNew) {
          response = await axios.post(
            `https://www.zohoapis.com/books/v3/contacts/${zoho_id}/contactpersons`,
            payload,
            { headers, params },
          );
        } else {
          try {
            response = await axios.put(
              `https://www.zohoapis.com/books/v3/contacts/${zoho_id}/contactpersons/${contact.id}`,
              payload,
              { headers, params },
            );
          } catch (err) {
            if (err.response?.status === 404) {
              response = await axios.post(
                `https://www.zohoapis.com/books/v3/contacts/${zoho_id}/contactpersons`,
                payload,
                { headers, params },
              );
            } else throw err;
          }
        }
      } catch (err) {
        console.error(
          "Zoho contact save failed",
          err.response?.data || err.message,
        );
        throw err;
      }

      const cp = response.data.contact_person;
      updatedContacts.push({
        id: cp.contact_person_id,
        name: [cp.first_name, cp.last_name].filter(Boolean).join(" ") || null,
        phone: cp.phone || null,
        email: cp.email || null,
      });
    }

    res.status(200).json(updatedContacts);
  } catch (err) {
    if (err.response?.status === 405 && err.response?.data?.code === 37) {
      return res.status(400).json({
        error:
          "Creating or updating contact persons is not allowed, likely due to Zoho Books trial account restrictions",
      });
    }
    console.error("Save contacts failed:", {
      message: err.message,
      response: err.response?.data,
      status: err.response?.status,
      zoho_id,
      contacts,
    });
    res.status(err.response?.status || 500).json({
      error: err.response?.data?.message || "Failed to save contacts",
      details: err.response?.data || err.message,
    });
  }
}

export async function deleteContact(req, res) {
  const { zoho_id, contact_person_id } = req.params;
  const token = await getZohoAccessToken();

  try {
    await axios.delete(
      `https://www.zohoapis.com/books/v3/contacts/${zoho_id}/contactpersons/${contact_person_id}`,
      {
        headers: {
          Authorization: `Zoho-oauthtoken ${token}`,
          "Content-Type": "application/json",
        },
        params: { organization_id: process.env.ZOHO_BOOKS_ORG_ID },
      },
    );
    res.status(200).json({ message: "Contact deleted successfully" });
  } catch (err) {
    console.error("Delete contact failed:", err.response?.data || err.message);
    res.status(err.response?.status || 500).json({
      error: err.response?.data?.message || "Failed to delete contact",
    });
  }
}

export async function uploadDocument(req, res) {
  const { zoho_id } = req.body;
  const file = req.file;

  if (!zoho_id) {
    console.error("Missing zoho_id in request body");
    return res.status(400).json({ error: "zoho_id is required" });
  }
  if (!file) {
    console.error("No file uploaded in request");
    return res.status(400).json({ error: "File is required" });
  }

  try {
    await fs.promises.access(file.path, fs.constants.R_OK);
  } catch (err) {
    console.error(`File not accessible at ${file.path}:`, err);
    return res
      .status(500)
      .json({ error: "File not accessible", details: err.message });
  }

  try {
    const token = await getZohoAccessToken();
    if (!token) {
      console.error("Failed to retrieve Zoho access token");
      throw new Error("Failed to retrieve Zoho access token");
    }

    const formData = new FormData();
    const fileBuffer = await fs.promises.readFile(file.path);
    formData.append("document", fileBuffer, {
      filename: file.originalname,
      contentType: file.mimetype,
    });
    formData.append("contact_id", zoho_id);
    formData.append("document_name", file.originalname);

    const response = await axios.post(
      `https://www.zohoapis.com/books/v3/documents`, // Update to .eu or your region
      formData,
      {
        headers: {
          ...formData.getHeaders(),
          Authorization: `Zoho-oauthtoken ${token}`,
        },
        params: {
          organization_id: process.env.ZOHO_BOOKS_ORG_ID,
          contact_id: zoho_id,
        },
      },
    );

    if (!response.data.documents) {
      console.error("Unexpected response structure:", response.data);
      throw new Error("Zoho API response does not contain 'documents' object");
    }

    const document = response.data.documents;

    res.status(200).json({
      document_id: document.document_id,
      file_name: document.file_name,
      file_type: document.document_type || "document",
      file_size_formatted:
        document.file_size_formatted || `${(file.size / 1024).toFixed(2)} KB`,
      uploaded_on_date_formatted: document.created_time
        ? new Date(document.created_time).toLocaleDateString()
        : new Date().toLocaleDateString(),
      uploaded_by: document.uploaded_by || "User",
    });
  } catch (err) {
    console.error("Upload document failed:", {
      message: err.message,
      response: err.response?.data,
      status: err.response?.status,
      zoho_id,
      filename: file?.originalname,
    });
    res.status(err.response?.status || 500).json({
      error: err.response?.data?.message || "Failed to upload document",
      details: err.response?.data || err.message,
    });
  }
}

export async function getDocuments(req, res) {
  const { zoho_id } = req.params;

  if (!zoho_id) {
    console.error("Missing zoho_id in request");
    return res.status(400).json({ error: "zoho_id is required" });
  }

  try {
    const token = await getZohoAccessToken();
    if (!token) {
      console.error("Failed to retrieve Zoho access token");
      throw new Error("Failed to retrieve Zoho access token");
    }

    const response = await axios.get(
      `https://www.zohoapis.com/books/v3/documents`,
      {
        headers: {
          Authorization: `Zoho-oauthtoken ${token}`,
          "Content-Type": "application/json",
        },
        params: {
          organization_id: process.env.ZOHO_BOOKS_ORG_ID,
          contact_id: zoho_id,
        },
      },
    );

    const documents = (response.data.documents || []).map((doc) => ({
      document_id: doc.document_id,
      file_name: doc.file_name,
      file_type: doc.document_type || "document",
      file_size_formatted:
        doc.file_size_formatted || `${(doc.file_size / 1024).toFixed(2)} KB`,
      uploaded_on_date_formatted: doc.created_time
        ? new Date(doc.created_time).toLocaleDateString()
        : new Date().toLocaleDateString(),
      uploaded_by: doc.uploaded_by || "User",
    }));

    res.status(200).json(documents);
  } catch (err) {
    console.error("Error fetching documents:", {
      message: err.message,
      response: err.response?.data,
      status: err.response?.status,
      zoho_id,
    });
    res.status(err.response?.status || 500).json({
      error: err.response?.data?.message || "Failed to fetch documents",
      details: err.response?.data || err.message,
    });
  }
}

export async function updateDocument(req, res) {
  const { zoho_id, document_id } = req.params;
  const { document_name } = req.body;

  if (!zoho_id || !document_id || !document_name) {
    console.error("Missing required parameters", {
      zoho_id,
      document_id,
      document_name,
    });
    return res
      .status(400)
      .json({ error: "zoho_id, document_id, and document_name are required" });
  }

  try {
    const token = await getZohoAccessToken();
    if (!token) {
      console.error("Failed to retrieve Zoho access token");
      throw new Error("Failed to retrieve Zoho access token");
    }

    const response = await axios.put(
      `https://www.zohoapis.com/books/v3/documents/${document_id}`, // Update to .eu or your region
      { document_name },
      {
        headers: {
          Authorization: `Zoho-oauthtoken ${token}`,
          "Content-Type": "application/json",
        },
        params: { organization_id: process.env.ZOHO_BOOKS_ORG_ID },
      },
    );

    const document = response.data.document;
    res.status(200).json({
      document_id: document.document_id,
      file_name: document.file_name,
      file_type: document.document_type || "document",
      file_size_formatted:
        document.file_size_formatted ||
        `${(document.file_size / 1024).toFixed(2)} KB`,
      uploaded_on_date_formatted: document.created_time
        ? new Date(document.created_time).toLocaleDateString()
        : new Date().toLocaleDateString(),
      uploaded_by: document.uploaded_by || "User",
    });
  } catch (err) {
    console.error("Update document failed:", {
      message: err.message,
      response: err.response?.data,
      status: err.response?.status,
      zoho_id,
      document_id,
    });
    res.status(err.response?.status || 500).json({
      error: err.response?.data?.message || "Failed to update document",
      details: err.response?.data || err.message,
    });
  }
}

export async function downloadDocument(req, res) {
  const { zoho_id, document_id } = req.params;

  try {
    const token = await getZohoAccessToken();
    if (!token) {
      throw new Error("Failed to retrieve Zoho access token");
    }

    const response = await axios.get(
      `https://www.zohoapis.com/books/v3/documents/${document_id}`,
      {
        headers: {
          Authorization: `Zoho-oauthtoken ${token}`,
          "Content-Type": "application/json",
        },
        params: { organization_id: process.env.ZOHO_BOOKS_ORG_ID },
      },
    );

    const document = response.data.document;
    const fileName = document.file_name;

    // Assuming files are retained in uploads folder
    const filePath = path.join(
      process.cwd(),
      "uploads",
      `${zoho_id}-${fileName}`,
    );
    try {
      await fs.promises.access(filePath, fs.constants.R_OK);
      res.download(filePath, fileName);
    } catch (err) {
      console.error(`File not found: ${filePath}`, err);
      res.status(404).json({ error: "File not found on server" });
    }
  } catch (err) {
    console.error("Error downloading document:", err);
    res.status(err.response?.status || 500).json({
      error: err.response?.data?.message || "Failed to download document",
      details: err.response?.data || err.message,
    });
  }
}

export async function deleteDocument(req, res) {
  const { zoho_id, document_id } = req.params;

  if (!zoho_id || !document_id) {
    console.error("Missing required parameters", { zoho_id, document_id });
    return res
      .status(400)
      .json({ error: "zoho_id and document_id are required" });
  }

  try {
    const token = await getZohoAccessToken();
    if (!token) {
      console.error("Failed to retrieve Zoho access token");
      throw new Error("Failed to retrieve Zoho access token");
    }

    await axios.delete(
      `https://www.zohoapis.com/books/v3/documents/${document_id}`, // Update to .eu or your region
      {
        headers: {
          Authorization: `Zoho-oauthtoken ${token}`,
          "Content-Type": "application/json",
        },
        params: { organization_id: process.env.ZOHO_BOOKS_ORG_ID },
      },
    );

    res.status(200).json({ message: "Document deleted successfully" });
  } catch (err) {
    console.error("Delete document failed:", {
      message: err.message,
      response: err.response?.data,
      status: err.response?.status,
      zoho_id,
      document_id,
    });
    res.status(err.response?.status || 500).json({
      error: err.response?.data?.message || "Failed to delete document",
      details: err.response?.data || err.message,
    });
  }
}

function isEmptyAddress(addrObj) {
  if (!addrObj || typeof addrObj !== "object") return true;
  const fields = [
    "attention",
    "address",
    "street2",
    "city",
    "state_code",
    "state",
    "zip",
    "country",
    "county",
    "country_code",
    "phone",
    "fax",
  ];
  return fields.every(
    (field) => !addrObj[field] || addrObj[field].trim() === "",
  );
}

export async function updateCustomer(req, res) {
  const { zoho_id } = req.params;
  const {
    contact_name,
    email,
    address,
    zoho_notes,
    associated_by,
    system_notes,
    type,
    status,
    contact_type: bodyContactType,
  } = req.body;

  try {
    const { rows } = await pool.query(
      "SELECT * FROM customers WHERE zoho_id = $1",
      [zoho_id],
    );
    if (rows.length === 0) {
      return res.status(404).json({ error: "Customer not found" });
    }
    const currentCustomer = rows[0];

    const zohoChanges = { contact_name, email, zoho_notes, address };
    const hasZohoChanges = Object.values(zohoChanges).some(
      (v) => v !== undefined && v !== "" && v !== null,
    );

    let zohoCustomer = { ...currentCustomer };
    if (hasZohoChanges) {
      const token = await getZohoAccessToken();

      const payload = {};
      if (contact_name !== undefined && contact_name !== "") {
        payload.contact_name = contact_name;
      }
      if (email !== undefined && email !== "") {
        payload.primary_email = [{ email_address: email, is_primary: true }];
      }
      if (zoho_notes !== undefined && zoho_notes !== "") {
        payload.notes = zoho_notes;
      }
      const plainAddress = formatAddress(address);
      if (plainAddress) {
        // Full text goes on the main address line; other parts are cleared
        // so Zoho and the local plain-text address stay consistent.
        payload.billing_address = {
          address: plainAddress,
          street2: "",
          city: "",
          state: "",
          zip: "",
          country: "",
        };
      }

      if (Object.keys(payload).length > 0) {
        const zohoRes = await axios.put(
          `https://www.zohoapis.com/books/v3/contacts/${zoho_id}`,
          payload,
          {
            headers: {
              Authorization: `Zoho-oauthtoken ${token}`,
              "Content-Type": "application/json",
            },
            params: { organization_id: process.env.ZOHO_BOOKS_ORG_ID },
          },
        );

        zohoCustomer = { ...currentCustomer, ...zohoRes.data.contact };
      }
    }

    // Prefer what the user just typed; otherwise keep the stored value (converted to plain text)
    const addressStr =
      formatAddress(address) || formatAddress(currentCustomer.address);

    const createdTime =
      zohoCustomer.created_time || currentCustomer.created_time || null;
    const modifiedTime =
      zohoCustomer.last_modified_time || new Date().toISOString();

    const { rows: updatedRows } = await pool.query(
      `INSERT INTO customers 
        (zoho_id, contact_name, email, address, zoho_notes, associated_by, 
         system_notes, type, contact_type, status, created_by, modified_by, created_time, modified_time)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
       ON CONFLICT (zoho_id) DO UPDATE SET
         contact_name = COALESCE(EXCLUDED.contact_name, customers.contact_name),
         email = COALESCE(EXCLUDED.email, customers.email),
         address = COALESCE(EXCLUDED.address, customers.address),
         zoho_notes = COALESCE(EXCLUDED.zoho_notes, customers.zoho_notes),
         associated_by = COALESCE(EXCLUDED.associated_by, customers.associated_by),
         system_notes = COALESCE(EXCLUDED.system_notes, customers.system_notes),
         type = COALESCE(EXCLUDED.type, customers.type),  -- Local update
         contact_type = customers.contact_type,  -- ALWAYS preserve Zoho-linked type
         status = COALESCE(EXCLUDED.status, customers.status),
         created_by = COALESCE(EXCLUDED.created_by, customers.created_by),
         modified_by = COALESCE(EXCLUDED.modified_by, customers.modified_by),
         created_time = COALESCE(EXCLUDED.created_time, customers.created_time),
         modified_time = COALESCE(EXCLUDED.modified_time, customers.modified_time)
       RETURNING *`,
      [
        zoho_id,
        zohoCustomer.contact_name ||
          contact_name ||
          currentCustomer.contact_name ||
          null,
        zohoCustomer.primary_email?.[0]?.email_address ||
          email ||
          currentCustomer.email ||
          null,
        addressStr,
        zohoCustomer.notes || zoho_notes || currentCustomer.zoho_notes || null,
        associated_by !== undefined
          ? associated_by || null
          : currentCustomer.associated_by,
        system_notes !== undefined
          ? system_notes || null
          : currentCustomer.system_notes,
        type || currentCustomer.type || null,
        currentCustomer.contact_type,
        typeof status === "boolean" ? status : currentCustomer.status,
        zohoCustomer.created_by_name || currentCustomer.created_by || null,
        zohoCustomer.updated_by_name || currentCustomer.modified_by || null,
        createdTime,
        modifiedTime,
      ],
    );

    res.json(updatedRows[0]);
  } catch (err) {
    console.error("Update customer failed:", {
      code: err.response?.data?.code,
      message: err.response?.data?.message || err.message,
      status: err.response?.status,
    });

    res.status(statusCode).json({
      error: `Failed to update customer: ${err.response?.data?.message || err.message}`,
    });
  }
}

export async function createCustomer(req, res) {
  const {
    contact_name,
    email,
    address,
    zoho_notes,
    associated_by,
    system_notes,
    type,
  } = req.body ?? {};

  try {
    if (!contact_name || contact_name.trim().length === 0) {
      return res.status(400).json({ error: "Customer name is required" });
    }

    const token = await getZohoAccessToken();
    const uniqueSuffix = Date.now();

    const payload = {
      contact_name: `${contact_name.trim()}`,
      company_name: contact_name.trim(),
      contact_type: req.body.contact_type || "customer",
      email: email
        ? `${email.split("@")[0]}.${uniqueSuffix}@${email.split("@")[1]}`
        : `test.${uniqueSuffix}@example.com`,
      notes: zoho_notes || "",
    };

    const zohoRes = await axios.post(
      "https://www.zohoapis.com/books/v3/contacts",
      payload,
      {
        headers: {
          Authorization: `Zoho-oauthtoken ${token}`,
          "Content-Type": "application/json",
        },
        params: { organization_id: process.env.ZOHO_BOOKS_ORG_ID },
      },
    );

    const zohoCustomer = zohoRes.data.contact;

    const { rows } = await pool.query(
      `INSERT INTO customers 
        (zoho_id, contact_name, email, address, zoho_notes, associated_by, 
         system_notes, type, contact_type, status, created_by, modified_by)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
       ON CONFLICT (zoho_id) DO UPDATE SET
         contact_name = COALESCE(EXCLUDED.contact_name, customers.contact_name),
         email = COALESCE(customers.email, EXCLUDED.email),
         address = COALESCE(customers.address, EXCLUDED.address),
         zoho_notes = COALESCE(EXCLUDED.zoho_notes, customers.zoho_notes),
         associated_by = COALESCE(customers.associated_by, EXCLUDED.associated_by),
         system_notes = COALESCE(customers.system_notes, EXCLUDED.system_notes),
         type = COALESCE(EXCLUDED.type, customers.type),
         contact_type = COALESCE(EXCLUDED.contact_type, customers.contact_type),
         status = COALESCE(EXCLUDED.status, customers.status),
         created_by = COALESCE(EXCLUDED.created_by, customers.created_by),
         modified_by = COALESCE(customers.modified_by, EXCLUDED.modified_by)
       RETURNING zoho_id, contact_name, email, address, zoho_notes, associated_by, 
                 system_notes, type, contact_type, status, created_by, modified_by`,
      [
        zohoCustomer.contact_id,
        zohoCustomer.contact_name || null,
        zohoCustomer.email || email || null,
        address || null,
        zohoCustomer.notes || zoho_notes || null,
        associated_by || null,
        system_notes || null,
        type || null,
        zohoCustomer.contact_type || "customer",
        zohoCustomer.status === "active",
        zohoCustomer.created_by_name || req.user?.name || "System",
        zohoCustomer.updated_by_name || null,
      ],
    );
    res.status(201).json(rows[0]);
  } catch (err) {
    console.error("Zoho API error:", err.response?.data || err.message);
    res.status(err.response?.status || 500).json({
      error: err.response?.data?.message || "Failed to create customer",
    });
  }
}

export async function getCustomerById(req, res) {
  const { id } = req.params;

  try {
    const { rows } = await pool.query(
      `SELECT * FROM customers WHERE zoho_id = $1`,
      [id],
    );
    if (!rows.length) {
      return res.status(404).json({ error: "Customer not found" });
    }

    let customer = rows[0];
    let contactPersons = [];
    let documents = [];

    if (!id.startsWith("LOCAL-")) {
      try {
        const token = await getZohoAccessToken();
        const zohoRes = await axios.get(
          `https://www.zohoapis.com/books/v3/contacts/${id}`,
          {
            headers: {
              Authorization: `Zoho-oauthtoken ${token}`,
              "Content-Type": "application/json",
            },
            params: { organization_id: process.env.ZOHO_BOOKS_ORG_ID },
          },
        );
        const z = zohoRes.data.contact;

        contactPersons = (z.contact_persons || []).map((cp) => ({
          id: cp.contact_person_id,
          name: `${cp.first_name || ""} ${cp.last_name || ""}`.trim() || null,
          phone: cp.phone || null,
          email: cp.email || null,
        }));
        documents = z.documents || [];

        const zohoEmail =
          z.email ||
          z.contact_persons?.find((cp) => cp.is_primary_contact)?.email ||
          null;
        const zohoAddress = formatAddress(z.billing_address);

        const { rows: updated } = await pool.query(
          `UPDATE customers SET
             contact_name = COALESCE($2, contact_name),
             email        = COALESCE($3, email),
             phone_number = COALESCE($4, phone_number),
             address      = COALESCE($5, address),
             zoho_notes   = COALESCE($6, zoho_notes)
           WHERE zoho_id = $1
           RETURNING *`,
          [
            id,
            z.contact_name || null,
            zohoEmail,
            z.phone || z.mobile || null,
            zohoAddress,
            z.notes || null,
          ],
        );
        customer = updated[0] || customer;
      } catch (zohoErr) {
        logger.warn("Zoho fetch failed in getCustomerById", {
          id,
          message: zohoErr.response?.data?.message || zohoErr.message,
        });
      }
    }

    res.json({ ...customer, contact_persons: contactPersons, documents });
  } catch (err) {
    console.error("Fetch customer by ID failed:", err.message);
    res.status(500).json({ error: "Failed to fetch customer" });
  }
}

export const getAppCustomerStatusMap = async (req, res) => {
  try {
    const { rows } = await pool.query(
      `SELECT id, "fullName", email, status, account_type, customer_id, created_at
       FROM app_customers`,
    );

    const statusMap = {};
    for (const row of rows) {
      if (!row.customer_id) continue;
      statusMap[row.customer_id] = {
        id: row.id,
        fullName: row.fullName,
        email: row.email,
        authorized: row.status,
        accountType: row.account_type,
        createdAt: row.created_at,
      };
    }

    return res.status(200).json({
      success: true,
      statusMap,
    });
  } catch (error) {
    logger.error("Failed to fetch app customer status map", {
      error: {
        message: error.message,
      },
    });

    return res.status(500).json({
      success: false,
      message: "Something went wrong.",
    });
  }
};

export const toggleAppCustomerAccess = async (req, res) => {
  const { customers, authorize } = req.body;

  if (!Array.isArray(customers) || !customers.length) {
    return res.status(400).json({
      success: false,
      message: "customers must be a non-empty array.",
    });
  }

  if (typeof authorize !== "boolean") {
    return res.status(400).json({
      success: false,
      message: "authorize must be a boolean.",
    });
  }

  const invalid = customers.find(
    (c) => !c.customerId || !c.fullName || !c.email,
  );
  if (invalid) {
    return res.status(400).json({
      success: false,
      message: "Each customer requires customerId, fullName, and email.",
    });
  }

  const customerIds = customers.map((c) => String(c.customerId));
  const fullNames = customers.map((c) => c.fullName);
  const emails = customers.map((c) => c.email);
  const accountTypes = customers.map((c) => c.accountType || "receiver");
  const statuses = customers.map(() => authorize);

  try {
    const { rows } = await pool.query(
      `INSERT INTO app_customers (customer_id, "fullName", email, account_type, status)
       SELECT * FROM unnest(
         $1::varchar[],
         $2::varchar[],
         $3::varchar[],
         $4::varchar[],
         $5::boolean[]
       )
       ON CONFLICT (customer_id)
       DO UPDATE SET status = EXCLUDED.status
       RETURNING id, customer_id, (xmax = 0) AS inserted`,
      [customerIds, fullNames, emails, accountTypes, statuses],
    );

    const insertedIds = rows
      .filter((r) => r.inserted)
      .map((r) => r.customer_id);
    const updatedIds = rows
      .filter((r) => !r.inserted)
      .map((r) => r.customer_id);

    logger.info(
      `${authorize ? "Authorized" : "Unauthorized"} ${rows.length} app customer(s)`,
      { insertedIds, updatedIds },
    );

    return res.status(200).json({
      success: true,
      message: `${rows.length} customer${rows.length > 1 ? "s" : ""} ${
        authorize ? "authorized" : "unauthorized"
      }.`,
      insertedIds,
      updatedIds,
    });
  } catch (error) {
    logger.error("Failed to toggle app customer access", {
      error: {
        message: error.message,
      },
    });

    return res.status(500).json({
      success: false,
      message: "Something went wrong.",
    });
  }
};

export async function bulkImportCustomersFromDocs(req, res) {
  const { customers: incoming } = req.body ?? {};

  if (!Array.isArray(incoming) || incoming.length === 0) {
    return res.status(400).json({ error: "No customers provided" });
  }

  const results = [];

  try {
    for (const c of incoming) {
      const name = (c.name || "").trim();
      if (!name) continue;

      const email = c.email || null;
      const phone = c.phone || null;
      const address = c.address || null;
      const contactType = c.contact_type || c.type || "customer";

      let existing = null;
      if (email) {
        const { rows } = await pool.query(
          `SELECT zoho_id FROM customers WHERE email = $1 LIMIT 1`,
          [email],
        );
        existing = rows[0] || null;
      }

      if (existing) {
        const { rows } = await pool.query(
          `UPDATE customers SET
             contact_name = COALESCE(customers.contact_name, $2),
             address = COALESCE(customers.address, $3),
             phone_number = COALESCE(customers.phone_number, $4),
             modified_by = $5
           WHERE zoho_id = $1
           RETURNING zoho_id, contact_name, email, address, phone_number, type, contact_type`,
          [existing.zoho_id, name, address, phone, req.user?.name || "System"],
        );
        results.push({ ...rows[0], _action: "updated" });
        continue;
      }

      const zohoId = `LOCAL-${crypto.randomUUID()}`;
      const { rows } = await pool.query(
        `INSERT INTO customers
           (zoho_id, contact_name, email, address, phone_number, type,
            contact_type, associated_by, status, created_by, modified_by)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, true, $9, $9)
         RETURNING zoho_id, contact_name, email, address, phone_number, type, contact_type`,
        [
          zohoId,
          name,
          email,
          address,
          phone,
          c.type || null,
          contactType,
          "Imported from Booking Form",
          req.user?.name || "System",
        ],
      );
      results.push({ ...rows[0], _action: "created" });
    }

    return res
      .status(201)
      .json({ imported: results.length, customers: results });
  } catch (err) {
    console.error("bulkImportCustomersFromDocs error:", err);
    return res.status(500).json({ error: "Failed to import customers" });
  }
}
