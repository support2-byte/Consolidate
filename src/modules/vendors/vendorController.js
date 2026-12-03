import pool from "../../db/pool.js";
import axios from "axios";
import fs from "fs";
import FormData from "form-data";
import { v4 as uuidv4 } from "uuid";
import path from "path";
import { getZohoAccessToken } from "../../services/getZohoAccessToken.js";
import logger from "../../services/logger.js";

let zohoAccessToken = null;
const ORG_ID = process.env.ZOHO_BOOKS_ORG_ID;

async function logVendorSync(
  req,
  { mode, zohoId = null, status, message = null, fetched = 0 },
) {
  try {
    await pool.query(
      `INSERT INTO vendor_sync_log (mode, zoho_id, status, message, fetched, synced_by)
       VALUES ($1, $2, $3, $4, $5, $6)`,
      [mode, zohoId, status, message, fetched, req.user?.email ?? null],
    );
  } catch (err) {
    logger.warn("Failed to log vendor sync", { message: err.message });
  }
}

export async function getLastVendorSync(req, res) {
  try {
    const { rows } = await pool.query(
      `SELECT l.mode, l.status, l.message, l.fetched, l.synced_at,
              COALESCE(u.name, l.synced_by) AS synced_by
       FROM vendor_sync_log l
       LEFT JOIN users u ON LOWER(u.email) = LOWER(l.synced_by)
       WHERE l.mode IN ('recent', 'full') AND l.status = 'success'
       ORDER BY l.synced_at DESC
       LIMIT 1`,
    );
    res.json(rows[0] || null);
  } catch (err) {
    logger.error("Failed to fetch last vendor sync", { message: err.message });
    res.status(500).json({ error: "Failed to fetch last sync" });
  }
}

// Local DB only - no Zoho call. Used when the Vendors page loads.
export async function getvendors(req, res) {
  try {
    const { rows } = await pool.query(
      "SELECT * FROM vendors ORDER BY created_time DESC",
    );
    res.json(rows);
  } catch (err) {
    logger.error("Failed to fetch vendors", { message: err.message });
    res.status(500).json({ error: "Failed to fetch vendors" });
  }
}

// Zoho sync - only runs when the user clicks "Sync Zoho" (recent) or "Full Sync".
export async function getVendorsPanel(req, res) {
  try {
    const { mode = "recent" } = req.query;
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

    let since = null;
    if (!isFull) {
      const { rows: w } = await pool.query(
        `SELECT MAX(modified_time) AS since FROM vendors`,
      );
      since = w[0].since ? new Date(w[0].since) : null;
    }

    let page = 1;
    const per_page = 200;
    const allVendors = [];
    let hasMore = true;

    while (hasMore) {
      const zohoRes = await axios.get(baseUrl, {
        headers: {
          Authorization: `Zoho-oauthtoken ${token}`,
          "Content-Type": "application/json",
        },
        params: {
          organization_id: process.env.ZOHO_BOOKS_ORG_ID,
          contact_type: "vendor",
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
      allVendors.push(...contacts);

      const pageContext = zohoRes.data.page_context || {};
      hasMore = !reachedOld && (pageContext.has_more_page || false);

      logger.info("Zoho vendor page fetched", {
        page,
        count: contacts.length,
        total: allVendors.length,
        hasMore,
      });

      page++;
      if (hasMore) await new Promise((r) => setTimeout(r, 800));
    }

    for (const c of allVendors) {
      if (!c.contact_id) continue;

      const createdTime = c.created_time
        ? new Date(c.created_time).toISOString()
        : null;
      const modifiedTime = c.last_modified_time
        ? new Date(c.last_modified_time).toISOString()
        : null;

      await pool.query(
        `INSERT INTO vendors
          (zoho_id, contact_name, email, address, zoho_notes, associated_by,
           system_notes, contact_type, status, created_by, modified_by,
           created_time, modified_time)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
         ON CONFLICT (zoho_id) DO UPDATE SET
           contact_name  = COALESCE(EXCLUDED.contact_name, vendors.contact_name),
           email         = COALESCE(EXCLUDED.email, vendors.email),
           zoho_notes    = COALESCE(EXCLUDED.zoho_notes, vendors.zoho_notes),
           contact_type  = COALESCE(EXCLUDED.contact_type, vendors.contact_type),
           status        = COALESCE(EXCLUDED.status, vendors.status),
           created_by    = COALESCE(EXCLUDED.created_by, vendors.created_by),
           modified_by   = COALESCE(vendors.modified_by, EXCLUDED.modified_by),
           created_time  = COALESCE(EXCLUDED.created_time, vendors.created_time),
           modified_time = COALESCE(EXCLUDED.modified_time, vendors.modified_time)`,
        [
          c.contact_id,
          c.contact_name || null,
          c.email || null,
          null,
          c.notes || null,
          null,
          null,
          c.contact_type || null,
          c.status === "active",
          c.created_by_name || null,
          c.custom_fields?.cf_updated_by_name || c.updated_by_name || null,
          createdTime,
          modifiedTime,
        ],
      );
    }

    const { rows } = await pool.query(
      "SELECT * FROM vendors ORDER BY created_time DESC",
    );

    await logVendorSync(req, {
      mode: isFull ? "full" : "recent",
      status: "success",
      fetched: allVendors.length,
    });

    res.json(rows);
  } catch (err) {
    logger.error("Zoho vendor sync failed", {
      message: err.response?.data?.message || err.message,
      status: err.response?.status,
    });
    await logVendorSync(req, {
      mode: req.query.mode === "full" ? "full" : "recent",
      status: "failed",
      message: err.response?.data?.message || err.message,
    });

    const status = err.response?.status || 500;
    const msg = err.response?.data?.message || err.message;
    res.status(status).json({ error: `Failed to sync vendors: ${msg}` });
  }
}

export async function deleteCustomer(req, res) {
  const { zoho_id } = req.params; // we only need zoho_id for contacts
  const token = await getZohoAccessToken();

  try {
    // Delete from Zoho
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

    // Delete from local DB
    const { rows } = await pool.query(
      `DELETE FROM vendors WHERE zoho_id = $1 RETURNING zoho_id, contact_name, contact_type`,
      [zoho_id],
    );

    if (!rows.length) {
      return res.status(404).json({ error: "Customer not found in local DB" });
    }

    res.status(200).json({
      message: "Customer deleted successfully",
      deleted: rows[0],
      zoho_response: zohoRes.data,
    });
  } catch (err) {
    logger.error("Zoho delete failed", {
      zoho_id,
      message: err.response?.data?.message || err.message,
    });
    res.status(err.response?.status || 500).json({
      error: err.response?.data?.message || "Failed to delete contact",
    });
  }
}

export async function saveContacts(req, res) {
  const { zoho_id, contacts } = req.body;

  // Input validation
  if (!zoho_id) {
    logger.warn("Missing zoho_id");
    return res.status(400).json({ error: "zoho_id is required" });
  }
  if (!Array.isArray(contacts) || contacts.length === 0) {
    logger.warn("Invalid or empty contacts array");
    return res
      .status(400)
      .json({ error: "Contacts array is required and must not be empty" });
  }

  try {
    const token = await getZohoAccessToken();
    if (!token) {
      logger.error("Failed to retrieve Zoho access token");
      throw new Error("Failed to retrieve Zoho access token");
    }

    // Verify zoho_id exists in Zoho Books
    try {
      const zohoResponse = await axios.get(
        `https://www.zohoapis.com/books/v3/contacts/${zoho_id}`,
        {
          headers: {
            Authorization: `Zoho-oauthtoken ${token}`,
            "Content-Type": "application/json",
          },
          params: { organization_id: process.env.ZOHO_BOOKS_ORG_ID },
        },
      );
    } catch (err) {
      logger.warn("Invalid zoho_id", {
        zoho_id,
        message: err.response?.data?.message || err.message,
      });
      return res.status(400).json({
        error: `Invalid zoho_id: ${zoho_id}`,
        details: err.response?.data || err.message,
      });
    }

    // Check if contact persons API is restricted
    let isApiRestricted = false;
    try {
      // Test POST request with minimal payload
      await axios.post(
        `https://www.zohoapis.com/books/v3/contacts/${zoho_id}/contactpersons`,
        { first_name: "test" },
        {
          headers: {
            Authorization: `Zoho-oauthtoken ${token}`,
            "Content-Type": "application/json",
          },
          params: { organization_id: process.env.ZOHO_BOOKS_ORG_ID },
        },
      );
    } catch (testErr) {
      if (
        testErr.response?.status === 405 &&
        testErr.response?.data?.code === 37
      ) {
        logger.warn("Contact persons API is restricted");
        isApiRestricted = true;
      }
    }

    if (isApiRestricted) {
      logger.warn("Contact persons API restricted (likely trial account)");
      return res.status(400).json({
        error:
          "Creating or updating contact persons is not allowed, likely due to Zoho Books trial account restrictions",
        details: { code: 37, message: "Contact persons API is restricted" },
      });
    }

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
              // fallback to create
              response = await axios.post(
                `https://www.zohoapis.com/books/v3/contacts/${zoho_id}/contactpersons`,
                payload,
                { headers, params },
              );
            } else throw err;
          }
        }
      } catch (err) {
        logger.error("Zoho contact save failed", {
          zoho_id,
          message: err.response?.data?.message || err.message,
        });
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
    logger.error("Save contacts failed", {
      zoho_id,
      status: err.response?.status,
      message: err.response?.data?.message || err.message,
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
    logger.error("Zoho delete failed", {
      zoho_id,
      message: err.response?.data?.message || err.message,
    });
    res.status(err.response?.status || 500).json({
      error: err.response?.data?.message || "Failed to delete contact",
    });
  }
}

export async function uploadDocument(req, res) {
  const { zoho_id } = req.body;
  const file = req.file;

  if (!zoho_id) {
    logger.warn("Missing zoho_id");
    return res.status(400).json({ error: "zoho_id is required" });
  }
  if (!file) {
    logger.warn("No file uploaded in request");
    return res.status(400).json({ error: "File is required" });
  }

  try {
    await fs.promises.access(file.path, fs.constants.R_OK);
  } catch (err) {
    logger.error("Uploaded file not accessible", {
      zoho_id,
      message: err.message,
    });
    return res
      .status(500)
      .json({ error: "File not accessible", details: err.message });
  }

  try {
    const token = await getZohoAccessToken();
    if (!token) {
      logger.error("Failed to retrieve Zoho access token");
      throw new Error("Failed to retrieve Zoho access token");
    }

    try {
      const contactResponse = await axios.get(
        `https://www.zohoapis.com/books/v3/contacts/${zoho_id}`, // Update to .eu or your region
        {
          headers: {
            Authorization: `Zoho-oauthtoken ${token}`,
            "Content-Type": "application/json",
          },
          params: { organization_id: process.env.ZOHO_BOOKS_ORG_ID },
        },
      );
    } catch (err) {
      logger.warn("Invalid contact_id", {
        zoho_id,
        message: err.response?.data?.message || err.message,
      });
      return res.status(400).json({
        error: `Invalid contact_id: ${zoho_id}`,
        details: err.response?.data || err.message,
      });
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
          contact_id: zoho_id, // Add as query parameter
        },
      },
    );

    if (!response.data.documents) {
      logger.error("Unexpected Zoho upload response structure");
      throw new Error("Zoho API response does not contain 'documents' object");
    }

    const document = response.data.documents;

    // Verify association by fetching document
    const verifyResponse = await axios.get(
      `https://www.zohoapis.com/books/v3/documents/${document.document_id}`,
      {
        headers: {
          Authorization: `Zoho-oauthtoken ${token}`,
          "Content-Type": "application/json",
        },
        params: { organization_id: process.env.ZOHO_BOOKS_ORG_ID },
      },
    );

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
    logger.error("Upload document failed", {
      zoho_id,
      status: err.response?.status,
      message: err.response?.data?.message || err.message,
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
    logger.warn("Missing zoho_id");
    return res.status(400).json({ error: "zoho_id is required" });
  }

  try {
    const token = await getZohoAccessToken();
    if (!token) {
      logger.error("Failed to retrieve Zoho access token");
      throw new Error("Failed to retrieve Zoho access token");
    }

    const response = await axios.get(
      `https://www.zohoapis.com/books/v3/documents`, // Update to .eu or your region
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
    logger.error("Error fetching documents", {
      zoho_id,
      status: err.response?.status,
      message: err.response?.data?.message || err.message,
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
    logger.warn("Missing required parameters", { zoho_id, document_id });
    return res
      .status(400)
      .json({ error: "zoho_id, document_id, and document_name are required" });
  }

  try {
    const token = await getZohoAccessToken();
    if (!token) {
      logger.error("Failed to retrieve Zoho access token");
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
    logger.error("Update document failed", {
      zoho_id,
      document_id,
      status: err.response?.status,
      message: err.response?.data?.message || err.message,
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

    // Fetch document metadata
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
      logger.warn("Document file not found on server", {
        zoho_id,
        document_id,
      });
      res.status(404).json({ error: "File not found on server" });
    }
  } catch (err) {
    logger.error("Error downloading document", {
      status: err.response?.status,
      message: err.response?.data?.message || err.message,
    });
    res.status(err.response?.status || 500).json({
      error: err.response?.data?.message || "Failed to download document",
      details: err.response?.data || err.message,
    });
  }
}
export async function deleteDocument(req, res) {
  const { zoho_id, document_id } = req.params;

  if (!zoho_id || !document_id) {
    logger.warn("Missing required parameters", { zoho_id, document_id });
    return res
      .status(400)
      .json({ error: "zoho_id and document_id are required" });
  }

  try {
    const token = await getZohoAccessToken();
    if (!token) {
      logger.error("Failed to retrieve Zoho access token");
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
    logger.error("Delete document failed", {
      zoho_id,
      document_id,
      status: err.response?.status,
      message: err.response?.data?.message || err.message,
    });
    res.status(err.response?.status || 500).json({
      error: err.response?.data?.message || "Failed to delete document",
      details: err.response?.data || err.message,
    });
  }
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
  } = req.body;

  try {
    const token = await getZohoAccessToken();

    // Build Zoho payload (Zoho needs contact_type)
    const payload = {
      contact_name: contact_name || null,
      email: email || null,
      notes: zoho_notes || "",
      contact_type: "vendor", // always required by Zoho
    };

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

    const zohoCustomer = zohoRes.data.contact;

    const { rows } = await pool.query(
      `INSERT INTO vendors 
        (zoho_id, contact_name, email, address, zoho_notes, associated_by, 
         system_notes, type, contact_type, status, created_by, modified_by)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
       ON CONFLICT (zoho_id) DO UPDATE SET
         contact_name = COALESCE(EXCLUDED.contact_name, vendors.contact_name),
         email = COALESCE(EXCLUDED.email, vendors.email),
         address = COALESCE(EXCLUDED.address, vendors.address),
         zoho_notes = COALESCE(EXCLUDED.zoho_notes, vendors.zoho_notes),
         associated_by = COALESCE(EXCLUDED.associated_by, vendors.associated_by),
         system_notes = COALESCE(EXCLUDED.system_notes, vendors.system_notes),
         type = COALESCE(EXCLUDED.type, vendors.type),
         contact_type = COALESCE(EXCLUDED.contact_type, vendors.contact_type),
         status = COALESCE(EXCLUDED.status, vendors.status),
         created_by = COALESCE(EXCLUDED.created_by, vendors.created_by),
         modified_by = COALESCE(EXCLUDED.modified_by, vendors.modified_by)
       RETURNING zoho_id, contact_name, email, address, zoho_notes, associated_by, 
                 system_notes, type, contact_type, status, created_by, modified_by`,
      [
        zohoCustomer.contact_id,
        contact_name || zohoCustomer.contact_name || null,
        email || zohoCustomer.email || null,
        address || null,
        zoho_notes || zohoCustomer.notes || null,
        associated_by || null,
        system_notes || null,
        type || null, // frontend
        zohoCustomer.contact_type || "vendor", // Zoho
        zohoCustomer.status === "active",
        zohoCustomer.created_by_name || null,
        zohoCustomer.updated_by_name || null,
      ],
    );

    res.json(rows[0]);
  } catch (err) {
    logger.error("Update vendor failed", {
      zoho_id,
      status: err.response?.status,
      message: err.response?.data?.message || err.message,
    });
    const errorMessage = err.response?.data?.message || err.message;
    const statusCode = err.response?.status || 500;
    res.status(statusCode).json({
      error: `Failed to update customer: ${errorMessage}`,
    });
  }
}

// Include createCustomer and getCustomerById from previous messages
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

    // Payload for Zoho API
    const payload = {
      contact_name: `${contact_name.trim()}`,
      company_name: contact_name.trim(),
      contact_type: "vendor", // Zoho requires this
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

    // Insert into DB (12 columns now)
    const { rows } = await pool.query(
      `INSERT INTO vendors 
        (zoho_id, contact_name, email, address, zoho_notes, associated_by, 
         system_notes, type, contact_type, status, created_by, modified_by)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
       ON CONFLICT (zoho_id) DO UPDATE SET
         contact_name = COALESCE(EXCLUDED.contact_name, vendors.contact_name),
         email = COALESCE(vendors.email, EXCLUDED.email),
         address = COALESCE(vendors.address, EXCLUDED.address),
         zoho_notes = COALESCE(EXCLUDED.zoho_notes, vendors.zoho_notes),
         associated_by = COALESCE(vendors.associated_by, EXCLUDED.associated_by),
         system_notes = COALESCE(vendors.system_notes, EXCLUDED.system_notes),
         type = COALESCE(EXCLUDED.type, vendors.type),
         contact_type = COALESCE(EXCLUDED.contact_type, vendors.contact_type),
         status = COALESCE(EXCLUDED.status, vendors.status),
         created_by = COALESCE(EXCLUDED.created_by, vendors.created_by),
         modified_by = COALESCE(vendors.modified_by, EXCLUDED.modified_by)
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
        type || null, // <-- from frontend
        zohoCustomer.contact_type || "vendor", // <-- from Zoho
        zohoCustomer.status === "active",
        zohoCustomer.created_by_name || req.user?.name || "System",
        zohoCustomer.updated_by_name || null,
      ],
    );
    res.status(201).json(rows[0]);
  } catch (err) {
    logger.error("Create vendor failed", {
      status: err.response?.status,
      message: err.response?.data?.message || err.message,
    });
    res.status(err.response?.status || 500).json({
      error: err.response?.data?.message || "Failed to create customer",
    });
  }
}

export async function getCustomerById(req, res) {
  const { id } = req.params;

  try {
    const { rows } = await pool.query(
      `SELECT zoho_id, contact_name, email, address, zoho_notes, associated_by, 
              system_notes, type, contact_type, status, created_by, modified_by 
       FROM vendors WHERE zoho_id = $1`,
      [id],
    );

    if (!rows.length) {
      return res.status(404).json({ error: "Customer not found" });
    }

    const customer = rows[0];
    const token = await getZohoAccessToken();
    const zohoRes = await axios.get(
      `https://www.zohoapis.com/books/v3/contacts/${customer.zoho_id}`,
      {
        headers: {
          Authorization: `Zoho-oauthtoken ${token}`,
          "Content-Type": "application/json",
        },
        params: { organization_id: process.env.ZOHO_BOOKS_ORG_ID },
      },
    );

    const zohoCustomer = zohoRes.data.contact;

    const contactPersons = (zohoCustomer.contact_persons || []).map((cp) => ({
      id: cp.contact_person_id,
      name: `${cp.first_name || ""} ${cp.last_name || ""}`.trim() || null,
      phone: cp.phone || null,
      email: cp.email || null,
    }));

    const { rows: updatedRows } = await pool.query(
      `INSERT INTO vendors 
    (zoho_id, contact_name, email, address, zoho_notes, associated_by, 
     system_notes, type, contact_type, status, created_by, modified_by)
   VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
   ON CONFLICT (zoho_id) DO UPDATE SET
     contact_name = COALESCE(EXCLUDED.contact_name, vendors.contact_name),
     email = COALESCE(vendors.email, EXCLUDED.email),
     address = COALESCE(vendors.address, EXCLUDED.address),
     zoho_notes = COALESCE(EXCLUDED.zoho_notes, vendors.zoho_notes),
     associated_by = COALESCE(vendors.associated_by, EXCLUDED.associated_by),
     system_notes = COALESCE(vendors.system_notes, EXCLUDED.system_notes),
     type = COALESCE(vendors.type, EXCLUDED.type),
     contact_type = COALESCE(vendors.contact_type, EXCLUDED.contact_type),
     status = COALESCE(EXCLUDED.status, vendors.status),
     created_by = COALESCE(EXCLUDED.created_by, vendors.created_by),
     modified_by = COALESCE(vendors.modified_by, EXCLUDED.modified_by)
   RETURNING zoho_id, contact_name, email, address, zoho_notes, associated_by, 
             system_notes, type, contact_type, status, created_by, modified_by`,
      [
        zohoCustomer.contact_id,
        zohoCustomer.contact_name || null,
        zohoCustomer.email || null,
        zohoCustomer.custom_fields?.cf_address || null,
        zohoCustomer.notes || null,
        null,
        null,
        null, // type
        zohoCustomer.contact_type || "vendor",
        zohoCustomer.status === "active",
        zohoCustomer.created_by_name || null,
        zohoCustomer.custom_fields?.cf_updated_by_name ||
          zohoCustomer.updated_by_name ||
          null,
      ],
    );
    res.json({
      ...updatedRows[0],
      contact_persons: contactPersons,
      documents: zohoCustomer.documents || [],
    });
  } catch (err) {
    logger.error("Fetch vendor by ID failed", {
      id,
      status: err.response?.status,
      message: err.response?.data?.message || err.message,
    });
    res.status(err.response?.status || 500).json({
      error: err.response?.data?.message || "Failed to fetch customer",
    });
  }
}
