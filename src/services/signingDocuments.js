export const SIGNING_TEMPLATE_VERSION = "2026-12-07.1";

export const REQUIRED_FIELDS = ["signature", "id_document", "trade_license"];

export const FIELD_LABELS = {
  signature: "Your signature",
  id_document: "Passport or CNIC (number and a photo/scan)",
  trade_license: "Trade license (number and a copy)",
};

export const ID_TYPES = ["passport", "cnic", "emirates_id"];

export const SIGNING_DOCUMENTS = [
  {
    key: "anf_third_party_undertaking",
    legacyName: "3rd Party Shipper Undertaking for ANF.pdf",
    title: "3rd Party Shipper Undertaking for ANF",
    role: "sender",
  },
  {
    key: "third_party_shipper_indemnity",
    legacyName: "3rd Party Shipper Indemnity for each order format.pdf",
    title: "3rd Party Shipper Indemnity (each order)",
    role: "sender",
  },
  {
    key: "karachi_stamp_paper_undertaking",
    legacyName: "Karachi Govt. Customs Stamp paper undertaking format.pdf",
    title: "Karachi Govt. Customs Stamp Paper Undertaking",
    role: "sender",
  },
  {
    key: "karachi_customs_undertaking",
    legacyName: "Karachi, Undertaking for Customs, Each sender should give.pdf",
    title: "Karachi Undertaking for Customs",
    role: "sender",
  },
  {
    key: "sender_undertaking_third_party",
    legacyName: "Sender Undertaking for 3rd Party Shipper.pdf",
    title: "Sender Undertaking for 3rd Party Shipper",
    role: "sender",
  },
  {
    key: "dubai_letter_of_indemnity",
    legacyName: "Dubai Letter of Idemnity for Customs.pdf",
    title: "Dubai Letter of Indemnity for Customs",
    role: "receiver",
  },
  {
    key: "receiver_undertaking_dubai_customs",
    legacyName: "Receiver Undertaking for Dubai Customs.pdf",
    title: "Receiver Undertaking for Dubai Customs",
    role: "receiver",
  },
  {
    key: "receiver_undertaking_dubai_anf",
    legacyName: "Receiver Undertaking Dubai ANF.pdf",
    title: "Receiver Undertaking Dubai ANF",
    role: "receiver",
  },
];

const BY_KEY = new Map(SIGNING_DOCUMENTS.map((d) => [d.key, d]));

export const getDocumentByKey = (key) => BY_KEY.get(key) || null;

export const BOOKING_DOCUMENT = {
  key: "booking_confirmation",
  title: "Booking Confirmation",
};
