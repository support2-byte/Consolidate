import axios from "axios";
import fs from "fs";
import path from "path";
import { getZohoAccessToken } from "./getZohoAccessToken.js";
import logger from "../../lib/logger.js";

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
      `https://www.zohoapis.com/books/v3/documents/${document_id}`,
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

    const filePath = path.join(
      process.cwd(),
      "uploads",
      `${zoho_id}-${fileName}`,
    );
    try {
      await fs.promises.access(filePath, fs.constants.R_OK);
      res.download(filePath, fileName);
    } catch {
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
      `https://www.zohoapis.com/books/v3/documents/${document_id}`,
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
