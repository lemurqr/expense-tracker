import csv
import hashlib
import io
import hmac
import math
import os
import secrets
import sqlite3
import json
import re
import unicodedata
import uuid
from decimal import Decimal
from datetime import date, datetime, timedelta, timezone
from functools import wraps

import click
from flask import (
    Flask,
    flash,
    g,
    redirect,
    render_template,
    request,
    session,
    url_for,
    Response,
    jsonify,
)
from werkzeug.security import generate_password_hash
from itsdangerous import BadData, URLSafeTimedSerializer

from network_access import HOST_KEY, LOGIN_KEY, install_access_policy
from . import auth
from .db import connect_db, parse_database_config
from .db_migrations import apply_migrations, get_db_health, validate_runtime_role
from .spreadsheets import MAX_FILE_BYTES, UploadError, read_transactions


class DatabaseInitError(RuntimeError):
    """Raised when the database cannot be initialized."""



try:
    import psycopg
except ImportError:  # pragma: no cover
    psycopg = None

DB_INTEGRITY_ERRORS = (sqlite3.IntegrityError,) + ((psycopg.IntegrityError,) if psycopg else ())

DEFAULT_CATEGORIES = [
    "Groceries",
    "Restaurants",
    "Bakery & Coffee",
    "Mortgage",
    "Condo Fees",
    "Property Tax",
    "Utilities",
    "Home Maintenance & Repairs",
    "Furniture & Appliances",
    "Gas & Fuel",
    "Car Maintenance & Registration",
    "Insurance",
    "Parking",
    "Public Transit",
    "School & Education",
    "Sports & Activities",
    "Camps & Lessons",
    "Equipment",
    "Pet Food & Care",
    "Entertainment",
    "Subscriptions",
    "Activities & Recreation",
    "Tickets & Events",
    "General Shopping",
    "Electronics",
    "Cosmetics & Personal Care",
    "Clothing",
    "Pharmacy & Medical",
    "Dentist & Dental",
    "Alcohol & Wine",
    "Gifts & Presents",
    "Travel & Vacation",
    "Personal",
    "Credit Card Payments",
    "Transfers",
]
LEGACY_CATEGORY_MAPPING = {
    "food": "Groceries",
    "boulangerie": "Bakery & Coffee",
    "sushi": "Restaurants",
    "eating out": "Restaurants",
    "dine out": "Restaurants",
    "house": "Home Maintenance & Repairs",
    "home": "Home Maintenance & Repairs",
    "furniture": "Furniture & Appliances",
    "appliance": "Furniture & Appliances",
    "deck": "Home Maintenance & Repairs",
    "air conditioner": "Home Maintenance & Repairs",
    "hydro-quebec": "Utilities",
    "internet": "Utilities",
    "virgin": "Utilities",
    "gas": "Gas & Fuel",
    "stm": "Public Transit",
    "parking": "Parking",
    "car registration": "Car Maintenance & Registration",
    "car dl": "Car Maintenance & Registration",
    "david hockey": "Sports & Activities",
    "equipment david": "Equipment",
    "david summer camp": "Camps & Lessons",
    "david piano": "Activities & Recreation",
    "ecole ste-anne": "School & Education",
    "cookie food": "Pet Food & Care",
    "amazon": "General Shopping",
    "electronics": "Electronics",
    "cosmetics": "Cosmetics & Personal Care",
    "cinema": "Entertainment",
    "tickets": "Tickets & Events",
    "aquaparc": "Activities & Recreation",
    "ski": "Activities & Recreation",
    "tennis": "Activities & Recreation",
    "mortgage": "Mortgage",
    "condo fees": "Condo Fees",
    "property tax": "Property Tax",
    "payment thank you": "Credit Card Payments",
    "transfer": "Transfers",
    "return": "Transfers",
    "points": "Transfers",
}
TRANSFER_KEYWORDS = [
    "payment received",
    "credit card payment",
    "transfer",
    "e-transfer",
    "direct deposit",
    "refund",
    "return",
    "points",
]

IMPORT_PREVIEW_DEFAULT_LIMIT = 25
IMPORT_PREVIEW_SHOW_ALL_WARNING_THRESHOLD = 500
IMPORT_REFUND_KEYWORDS = (
    "refund",
    "reimbursement",
    "reimb",
    "credit received",
    "returned",
    "reversal",
)
IMPORT_DISCOUNT_KEYWORDS = (
    "discount",
    "instant savings",
    "coupon",
)
LEARNING_STOPLIST = {
    "shop",
    "store",
    "payment",
    "merci",
    "service",
    "purchase",
    "debit",
    "credit",
    "transaction",
    "interest",
}
LEARNING_SPECIAL_PATTERNS = ["apple.com/bill"]
PAYMENT_KEYWORDS = ["payment received", "thank you", "online payment", "autopay", "payment thank you", "payment"]
PERSONAL_KEYWORDS = ["salon", "spa", "barber", "gym", "hobby", "massage", "openai", "open ai", "chatgpt"]
TAG_KEYWORDS = {"david": "David", "denys": "Denys", "cookie": "Cookie"}
MERCHANT_RULES = [
    ("Groceries", ["metro", "iga", "provigo", "loblaws", "super c"]),
    ("Bakery & Coffee", ["boulangerie", "bakery", "patisserie", "cafe", "coffee", "starbucks", "tim hortons"]),
    ("Gas & Fuel", ["gas", "gasoline", "esso", "shell", "petro"]),
    ("Public Transit", ["stm"]),
    ("General Shopping", ["amazon", "shop", "walmart", "canadian tire"]),
    ("Utilities", ["hydro", "bell", "videotron", "virgin"]),
    ("Sports & Activities", ["hockey", "tennis", "ski", "skiing", "camp", "piano"]),
    ("Subscriptions", ["apple.com/bill", "apple bill", "itunes", "icloud", "apple music", "apple tv", "netflix", "disney", "spotify"]),
]
HEADER_ALIASES = {
    "date": ["date", "transaction date", "posting date", "date processed", "date de transaction"],
    "amount": ["amount"],
    "debit": ["debit", "débit", "withdrawal", "withdrawals", "retrait"],
    "credit": ["credit", "crédit", "deposit", "deposits", "dépôt"],
    "description": ["description", "details", "note", "memo"],
    "vendor": ["vendor", "merchant", "payee", "name", "merchant name", "commerçant"],
    "category": ["category", "catégorie"],
    "subcategory": ["subcategory", "sub category", "sub-category"],
    "paid_by": ["paid by", "paid_by", "payer", "owner"],
    "scope": ["scope", "expense scope", "transaction scope"],
}
VENDOR_NOISE_TOKENS = {
    "pos",
    "purchase",
    "debit",
    "credit",
    "auth",
    "interac",
    "transaction",
    "card",
    "payment",
}
PET_CATEGORIES = [
    "Pet Food & Care",
    "Pet",
    "Vet",
    "Pet Insurance",
]




def format_currency_whole_dollars(value):
    if value in (None, ""):
        return "$0"

    try:
        amount = Decimal(str(value))
    except Exception:
        return "$0"

    rounded = amount.quantize(Decimal("1"))
    whole = int(rounded)
    sign = "-" if whole < 0 else ""
    return f"{sign}${abs(whole):,}"


def normalize_header_name(value):
    return " ".join((value or "").strip().lower().split())


def normalize_header_match_key(value):
    cleaned = re.sub(r"[^a-z0-9]+", " ", (value or "").strip().lower())
    return " ".join(cleaned.split())


AMOUNT_HEADER_CANDIDATES = {
    "amount",
    "montant",
    "total exp",
    "total expense",
    "total expenses",
    "expense total",
    "total",
}

AMOUNT_HEADER_EXCLUSIONS = {
    "yuliana exp",
    "denys exp",
}


def is_amount_like_header(value):
    normalized = normalize_header_match_key(value)
    if not normalized:
        return False
    if normalized in AMOUNT_HEADER_EXCLUSIONS:
        return False
    if normalized.startswith("payable to "):
        return False
    if "split" in normalized:
        return False
    return normalized in AMOUNT_HEADER_CANDIDATES


def parse_money(value):
    text = (value or "").strip()
    if not text:
        return None
    cleaned = text.replace("$", "").strip().replace("\u00a0", "").replace("\u202f", "")
    if cleaned.startswith("(") and cleaned.endswith(")"):
        cleaned = f"-{cleaned[1:-1]}"
    if re.fullmatch(r"[+-]?\d{1,3}(?: \d{3})+(?:[.,]\d{1,2})?", cleaned):
        cleaned = cleaned.replace(" ", "")
    if "," in cleaned:
        if re.fullmatch(r"[+-]?\d+,\d{1,2}", cleaned):
            cleaned = cleaned.replace(",", ".")
        elif re.fullmatch(r"[+-]?\d{1,3}(?:,\d{3})+(?:\.\d+)?", cleaned):
            cleaned = cleaned.replace(",", "")
        else:
            return None
    try:
        amount = float(cleaned)
        return amount if math.isfinite(amount) else None
    except ValueError:
        return None


def parse_positive_money_2dp(value):
    amount = parse_money(value)
    if amount is None or amount <= 0:
        return None
    return round(amount, 2) if abs(amount - round(amount, 2)) < 1e-9 else None


def parse_transaction_date(value):
    cleaned = (value or "").strip()
    if not cleaned:
        return None

    cleaned = cleaned.replace(".", "")
    for fmt in [
        "%Y-%m-%d",
        "%m/%d/%Y",
        "%m/%d/%y",
        "%d/%m/%Y",
        "%d/%m/%y",
        "%d %b %Y",
        "%d %B %Y",
    ]:
        try:
            return datetime.strptime(cleaned, fmt)
        except ValueError:
            continue
    return None


def normalize_paid_by(value):
    cleaned = normalize_header_name(value)
    if cleaned in {"dk", "denys", "d"}:
        return "DK"
    if cleaned in {"yz", "yuliya", "wife", "y"}:
        return "YZ"
    return ""


EXPENSE_SCOPE_OPTIONS = {"shared", "dk_personal", "yz_personal"}


def normalize_expense_scope(value, default="shared"):
    cleaned = (value or "").strip().lower()
    if cleaned in {"shared"}:
        return "shared"
    if cleaned in {"dk personal", "dk_personal", "dk-personal"}:
        return "dk_personal"
    if cleaned in {"yz personal", "yz_personal", "yz-personal"}:
        return "yz_personal"
    if cleaned in EXPENSE_SCOPE_OPTIONS:
        return cleaned
    return default


def resolve_import_scope(mapped_scope, assigned_category, paid_by):
    normalized_scope = normalize_expense_scope(mapped_scope, default="")
    if normalized_scope:
        return normalized_scope
    if assigned_category == "Personal":
        if paid_by == "DK":
            return "dk_personal"
        if paid_by == "YZ":
            return "yz_personal"
    return "shared"


def extract_embedded_amount(description):
    text = (description or "").strip()
    match = re.search(r"(?<!\d)([-+]?\d[\d,]*\.\d{1,2})(?!\d)", text)
    if not match:
        return None, text

    amount = parse_money(match.group(1))
    if amount is None:
        return None, text

    cleaned_description = f"{text[:match.start()]} {text[match.end():]}"
    cleaned_description = re.sub(r"\s+", " ", cleaned_description).strip(" -\t")
    return amount, cleaned_description


def detect_bank_type(header_row):
    normalized_headers = {normalize_header_name(col) for col in (header_row or [])}
    if {"date", "description", "amount"}.issubset(normalized_headers):
        return "amex"
    return "default"


def infer_import_source_type(bank_type, mapping):
    if bank_type == "amex":
        return "bank"
    if (mapping or {}).get("amount"):
        return "manual_tracker"
    return "bank"


def is_refund_or_payment_row(description="", category_name=""):
    normalized_description = normalize_text(description)
    normalized_category = normalize_text(category_name)
    explicit_terms = (
        *IMPORT_REFUND_KEYWORDS,
        "credit",
        "return",
        "payment received",
        "payroll",
        "salary",
        "deposit",
        "online payment",
        "payment thank you",
        "autopay",
    )
    if any(term in normalized_category for term in explicit_terms):
        return True
    if any(term in normalized_description for term in explicit_terms):
        return True
    return False


def is_discount_credit_row(description="", category_name="", vendor=""):
    normalized_description = normalize_text(description)
    normalized_category = normalize_text(category_name)
    normalized_vendor = normalize_text(vendor)
    if normalized_description.startswith("tpd/"):
        return True
    if normalized_vendor.startswith("tpd/"):
        return True
    if any(term in normalized_category for term in IMPORT_DISCOUNT_KEYWORDS):
        return True
    if any(term in normalized_description for term in IMPORT_DISCOUNT_KEYWORDS):
        return True
    if any(term in normalized_vendor for term in IMPORT_DISCOUNT_KEYWORDS):
        return True
    return False


def classify_keyword_credit_row(description="", category_name="", vendor=""):
    if is_refund_or_payment_row(description, category_name):
        return "inflow_keyword"
    if is_discount_credit_row(description, category_name, vendor):
        return "discount_credit"
    return ""


def normalize_amount(parsed_amount, source_type="bank", is_refund_or_payment=False):
    if parsed_amount is None:
        return None, "unknown"

    if is_refund_or_payment:
        return round(abs(parsed_amount), 2), "refund_or_payment"

    if source_type == "manual_tracker":
        return round(-abs(parsed_amount), 2), "expense"

    if parsed_amount < 0:
        return round(-abs(parsed_amount), 2), "expense"
    return round(abs(parsed_amount), 2), "credit"


def normalize_amount_for_confirm(row, amount_override=None):
    if amount_override is not None:
        return round(float(amount_override), 2), "override"

    debit_value = parse_money(str(row.get("debit_value", "")))
    credit_value = parse_money(str(row.get("credit_value", "")))
    debit_present = debit_value is not None and abs(debit_value) > 0
    credit_present = credit_value is not None and abs(credit_value) > 0
    if debit_present and not credit_present:
        return round(-abs(debit_value), 2), "debit"
    if credit_present and not debit_present:
        return round(abs(credit_value), 2), "credit"

    parsed_amount = parse_money(str(row.get("amount", "")))
    if parsed_amount is None:
        return None, "unknown"
    keyword_credit_classification = classify_keyword_credit_row(
        row.get("description", ""),
        row.get("category", ""),
        row.get("vendor", ""),
    )
    if keyword_credit_classification:
        return round(abs(parsed_amount), 2), keyword_credit_classification
    if parsed_amount < 0:
        return round(-abs(parsed_amount), 2), "expense"
    if (row.get("source_type") or "") == "manual_tracker":
        return round(-abs(parsed_amount), 2), "expense"
    return round(-abs(parsed_amount), 2), "expense_default"


def sync_preview_row_amount_fields(row):
    amount_override = row.get("amount_override")
    if amount_override in (None, ""):
        amount_override = None
    else:
        amount_override = parse_money(str(amount_override))
    row["amount_override"] = amount_override
    row["has_override"] = amount_override is not None

    normalized_amount, amount_classification = normalize_amount_for_confirm(row, amount_override=amount_override)
    if normalized_amount is not None:
        row["amount"] = normalized_amount
    row["amount_classification"] = amount_classification
    return normalized_amount, amount_classification


def normalize_description(value):
    normalized = unicodedata.normalize("NFKD", (value or "").strip().lower())
    no_accents = "".join(ch for ch in normalized if not unicodedata.combining(ch))
    return re.sub(r"\s+", " ", no_accents)




def build_transaction_hash(household_id, tx_date, normalized_amount, vendor, description, source_type=""):
    vendor_or_description = normalize_description(vendor) or normalize_description(description)
    source_key = normalize_description(source_type)
    signature = "|".join(
        [
            str(household_id or ""),
            str(tx_date or ""),
            f"{float(normalized_amount):.2f}" if normalized_amount is not None else "",
            vendor_or_description,
            source_key,
        ]
    )
    return hashlib.sha256(signature.encode("utf-8")).hexdigest()

def normalize_csv_category_name(value):
    return re.sub(r"\s+", " ", (value or "").strip())


def resolve_csv_category_mapping(raw_name, category_lookup):
    csv_category_name = normalize_csv_category_name(raw_name)
    if not csv_category_name:
        return "", None, ""
    category = category_lookup.get(normalize_description(csv_category_name))
    if not category:
        return csv_category_name, None, "unknown"
    return csv_category_name, category["id"], "matched"


def build_unknown_category_rows(rows):
    unknown = {}
    for row in rows:
        if row.get("csv_category_match_status") != "unknown":
            continue
        name = row.get("csv_category_name")
        if not name:
            continue
        unknown[name] = row.get("mapped_category_id")
    return [{"name": name, "mapped_category_id": mapped_id} for name, mapped_id in sorted(unknown.items())]


def normalize_text(value):
    normalized = normalize_description(value)
    normalized = re.sub(r"[^\w\s/]", " ", normalized)
    normalized = re.sub(r"\s+", " ", normalized).strip()
    return normalized


def derive_vendor(description):
    normalized = normalize_text(description)
    if not normalized:
        return ""
    tokens = [token for token in normalized.split() if token not in VENDOR_NOISE_TOKENS]
    while tokens and re.fullmatch(r"[a-z]*\d+[a-z\d-]*", tokens[-1]):
        tokens.pop()
    if not tokens:
        return ""
    return " ".join(tokens[:4])


def extract_pattern(value, max_words=3):
    normalized = normalize_text(value)
    if not normalized:
        return ""

    for token in LEARNING_SPECIAL_PATTERNS:
        if token in normalized:
            return token

    words = normalized.split()
    if not words:
        return ""

    word_count = min(max_words, len(words))
    while word_count > 0:
        candidate = " ".join(words[:word_count])
        if candidate not in LEARNING_STOPLIST:
            return candidate
        word_count -= 1
    return ""


def pick_existing_category(preferred, available_categories, fallback=None):
    if not preferred and not fallback:
        return ""

    if not available_categories:
        return preferred or fallback or ""

    available_lookup = {
        normalize_description(category_name): category_name for category_name in available_categories
    }

    for choice in [preferred, fallback]:
        if not choice:
            continue
        found = available_lookup.get(normalize_description(choice))
        if found:
            return found

    return ""


def derive_tags(description):
    normalized = normalize_description(description)
    return [tag for keyword, tag in TAG_KEYWORDS.items() if keyword in normalized]


def map_category_name(raw_category):
    cleaned = (raw_category or "").strip()
    if not cleaned:
        return ""

    if cleaned in DEFAULT_CATEGORIES:
        return cleaned

    normalized = normalize_description(cleaned)
    return LEGACY_CATEGORY_MAPPING.get(normalized, cleaned)


def merchant_keyword_matches(description, keyword):
    return re.search(r"(?<![a-z])" + re.escape(keyword) + r"(?![a-z])", description) is not None


def infer_category(description, raw_category, available_categories=None):
    mapped = map_category_name(raw_category)
    normalized_desc = normalize_description(description)

    if mapped:
        return pick_existing_category(mapped, available_categories) or mapped

    if any(keyword in normalized_desc for keyword in PAYMENT_KEYWORDS):
        return pick_existing_category("Credit Card Payments", available_categories, "Transfers")

    for keyword in PERSONAL_KEYWORDS:
        if merchant_keyword_matches(normalized_desc, keyword):
            return pick_existing_category("Personal", available_categories)

    if "apple online store" in normalized_desc or "apple store" in normalized_desc:
        return pick_existing_category("Electronics", available_categories, "General Shopping")

    if "ikea" in normalized_desc:
        return pick_existing_category("Furniture & Appliances", available_categories, "General Shopping")

    if "costco" in normalized_desc and pick_existing_category("Groceries", available_categories):
        return pick_existing_category("Groceries", available_categories)

    for category, keywords in MERCHANT_RULES:
        if any(merchant_keyword_matches(normalized_desc, keyword) for keyword in keywords):
            return pick_existing_category(category, available_categories)

    if any(keyword in normalized_desc for keyword in TRANSFER_KEYWORDS):
        return pick_existing_category("Transfers", available_categories)

    return ""


def is_transfer_transaction(description, category_name):
    normalized_category = normalize_description(category_name)
    if normalized_category in {"transfers", "credit card payments"}:
        return True
    if normalized_category and normalized_category not in {"transfers", "credit card payments"}:
        return False
    normalized_desc = normalize_description(description)
    transfer_terms = TRANSFER_KEYWORDS + PAYMENT_KEYWORDS
    return any(keyword in normalized_desc for keyword in transfer_terms)


def confidence_label(confidence):
    if confidence >= 80:
        return "High"
    if confidence >= 50:
        return "Medium"
    return "Low"


def transaction_confidence_filter_options():
    return [
        {"value": "", "label": "All"},
        {"value": "high", "label": "High (≥ 80)"},
        {"value": "medium", "label": "Medium (50-79)"},
        {"value": "low", "label": "Low (< 50)"},
        {"value": "transfer", "label": "Transfer"},
        {"value": "unknown", "label": "N/A"},
    ]


def detect_header_and_mapping(rows):
    mapping = {"date": "", "description": "", "vendor": "", "amount": "", "debit": "", "credit": "", "category": "", "subcategory": "", "paid_by": "", "scope": ""}
    if not rows:
        return False, mapping, 0

    header_row_index = 0
    scan_limit = min(len(rows), 50)
    for idx in range(scan_limit):
        candidate = [normalize_header_name(cell) for cell in rows[idx]]
        cells = {cell for cell in candidate if cell}
        has_date = cells.intersection(HEADER_ALIASES["date"])
        has_amount = any(is_amount_like_header(cell) for cell in cells) or cells.intersection(
            HEADER_ALIASES["debit"] + HEADER_ALIASES["credit"]
        )
        has_desc_or_merchant = cells.intersection(HEADER_ALIASES["description"] + HEADER_ALIASES["vendor"])
        if has_date and has_amount and has_desc_or_merchant:
            header_row_index = idx
            break

    first_row = rows[header_row_index] if rows else []
    while first_row and not first_row[-1].strip():
        first_row = first_row[:-1]

    normalized = [normalize_header_name(col) for col in first_row]

    def find_alias_index(field, excluded_indexes=None):
        excluded = excluded_indexes or set()
        aliases = HEADER_ALIASES.get(field, [])
        for alias in aliases:
            for idx, value in enumerate(normalized):
                if idx in excluded:
                    continue
                if value == alias:
                    return str(idx)
        return ""

    mapping["date"] = find_alias_index("date")
    mapping["description"] = find_alias_index("description")
    amount_idx = ""
    for i, col in enumerate(first_row):
        if is_amount_like_header(col):
            amount_idx = str(i)
            break
    mapping["amount"] = amount_idx
    mapping["debit"] = find_alias_index("debit")
    mapping["credit"] = find_alias_index("credit")
    used_indexes = set()
    if mapping["description"] != "":
        used_indexes.add(int(mapping["description"]))
    mapping["vendor"] = find_alias_index("vendor", excluded_indexes=used_indexes)
    mapping["category"] = find_alias_index("category")
    mapping["subcategory"] = find_alias_index("subcategory")
    mapping["paid_by"] = find_alias_index("paid_by")
    mapping["scope"] = find_alias_index("scope")

    has_header = any(mapping[field] != "" for field in ["date", "amount", "debit", "credit", "description"])
    if has_header:
        if mapping["amount"] != "":
            mapping["debit"] = ""
            mapping["credit"] = ""
        return True, mapping, header_row_index

    first_row = rows[0] if rows else []
    first_date = first_row[0] if len(first_row) > 0 else ""
    description = first_row[1].strip() if len(first_row) > 1 else ""

    if parse_transaction_date(first_date) is not None and bool(description):
        dual_amount_mapping = detect_mutually_exclusive_amount_columns(rows)
        if dual_amount_mapping:
            mapping.update({"date": "0", "description": "1", "debit": dual_amount_mapping["debit"], "credit": dual_amount_mapping["credit"], "amount": ""})
            return False, mapping, 0

        debit = first_row[2] if len(first_row) > 2 else ""
        credit = first_row[3] if len(first_row) > 3 else ""
        if parse_money(debit) is not None or parse_money(credit) is not None or (not debit.strip() and not credit.strip()):
            mapping.update({"date": "0", "description": "1", "debit": "2", "credit": "3", "amount": ""})
    return False, mapping, 0


def detect_cibc_headerless_mapping(rows):
    first_non_empty_row = None
    for raw_row in rows:
        trimmed_row = [cell.strip() for cell in raw_row]
        if any(trimmed_row):
            first_non_empty_row = trimmed_row
            break

    if first_non_empty_row is None or len(first_non_empty_row) < 4:
        return None

    if parse_transaction_date(first_non_empty_row[0]) is None:
        return None

    dual_amount_mapping = detect_mutually_exclusive_amount_columns(rows)
    if dual_amount_mapping:
        return {
            "date": "0",
            "description": "1",
            "debit": dual_amount_mapping["debit"],
            "credit": dual_amount_mapping["credit"],
            "amount": "",
            "vendor": "",
            "category": "",
            "subcategory": "",
            "paid_by": "",
            "scope": "",
        }

    # fallback for classic CIBC-like ordering
    return {"date": "0", "description": "1", "debit": "2", "credit": "3", "amount": "", "vendor": "", "category": "", "subcategory": "", "paid_by": "", "scope": ""}


def detect_amex_headered_mapping(rows, header_row_index):
    if not rows:
        return None

    header_row = rows[header_row_index] if 0 <= header_row_index < len(rows) else []
    normalized = [normalize_header_name(col) for col in header_row]

    def find_alias_index(field, excluded_indexes=None):
        excluded = excluded_indexes or set()
        aliases = HEADER_ALIASES.get(field, [])
        for alias in aliases:
            for idx, value in enumerate(normalized):
                if idx in excluded:
                    continue
                if value == alias:
                    return str(idx)
        return ""

    amount_col = find_alias_index("amount")
    if amount_col == "":
        return None

    description_col = find_alias_index("description")
    vendor_col = find_alias_index("vendor", excluded_indexes={int(description_col)}) if description_col != "" else find_alias_index("vendor")

    mapping = {
        "date": find_alias_index("date"),
        "description": description_col,
        "vendor": vendor_col,
        "amount": amount_col,
        "debit": "",
        "credit": "",
        "category": find_alias_index("category"),
        "subcategory": find_alias_index("subcategory"),
        "paid_by": find_alias_index("paid_by"),
        "scope": find_alias_index("scope"),
    }

    if mapping["date"] == "" or mapping["description"] == "":
        return None

    return mapping


def build_csv_mapping_payload(mapping, has_header, detected_format, file_signature=""):
    return {
        "date_col": mapping.get("date", ""),
        "desc_col": mapping.get("description", ""),
        "amount_col": mapping.get("amount", ""),
        "debit_col": mapping.get("debit", ""),
        "credit_col": mapping.get("credit", ""),
        "vendor_col": mapping.get("vendor", ""),
        "category_col": mapping.get("category", ""),
        "subcategory_col": mapping.get("subcategory", ""),
        "paid_by_col": mapping.get("paid_by", ""),
        "scope_col": mapping.get("scope", ""),
        "has_header": bool(has_header),
        "detected_format": detected_format,
        "file_signature": file_signature or "",
    }


def build_file_signature(filename, header_row):
    cleaned_filename = (filename or "").strip().lower()
    cleaned_header = [cell.strip() for cell in (header_row or [])]
    signature_base = f"{cleaned_filename}|{'|'.join(cleaned_header)}"
    return hashlib.sha256(signature_base.encode("utf-8")).hexdigest()


def mapping_from_payload(payload):
    if not payload:
        return {"date": "", "description": "", "vendor": "", "amount": "", "debit": "", "credit": "", "category": "", "subcategory": "", "paid_by": "", "scope": ""}
    return {
        "date": payload.get("date_col", ""),
        "description": payload.get("desc_col", ""),
        "vendor": payload.get("vendor_col", ""),
        "amount": payload.get("amount_col", ""),
        "debit": payload.get("debit_col", ""),
        "credit": payload.get("credit_col", ""),
        "category": payload.get("category_col", ""),
        "subcategory": payload.get("subcategory_col", ""),
        "paid_by": payload.get("paid_by_col", ""),
        "scope": payload.get("scope_col", ""),
    }


def get_saved_csv_mapping_for_user(user_id, file_signature=""):
    mapping_by_user = session.get("csv_mapping_by_user") or {}
    payload = mapping_by_user.get(str(user_id))
    if payload:
        payload_signature = payload.get("file_signature", "")
        if not file_signature or payload_signature == file_signature:
            return payload
        return {}

    legacy_payload = session.get("csv_mapping") or {}
    legacy_signature = legacy_payload.get("file_signature", "")
    if not file_signature or legacy_signature == file_signature:
        return legacy_payload
    return {}


def save_csv_mapping_for_user(user_id, mapping, has_header, detected_format, file_signature=""):
    payload = build_csv_mapping_payload(mapping, has_header, detected_format, file_signature=file_signature)
    mapping_by_user = session.get("csv_mapping_by_user") or {}
    mapping_by_user[str(user_id)] = payload
    session["csv_mapping_by_user"] = mapping_by_user
    # Backward-compatible key used by existing sessions/tests.
    session["csv_mapping"] = payload
    session.modified = True




def cleanup_expired_import_staging(db, max_age_hours=24):
    cutoff = (datetime.utcnow() - timedelta(hours=max_age_hours)).isoformat()
    db.execute("DELETE FROM import_staging WHERE created_at < ?", (cutoff,))


def save_import_preview_state(user_id, rows, preview_id=None):
    # Kept for compatibility with tests/session consumers that only need preview ID.
    generated_preview_id = str(uuid.uuid4()) if preview_id is None else preview_id
    previews = session.get("import_preview_by_user") or {}
    previews[str(user_id)] = {
        "preview_id": generated_preview_id,
        "rows": [],
        "created_at": datetime.utcnow().isoformat(),
    }
    session["import_preview_by_user"] = previews
    session.modified = True
    return generated_preview_id


def get_import_preview_show_all(user_id, import_id):
    by_user = session.get("import_preview_show_all_by_user") or {}
    user_values = by_user.get(str(user_id)) or {}
    return bool(user_values.get(import_id, False))


def save_import_preview_show_all(user_id, import_id, enabled):
    if not import_id:
        return
    by_user = session.get("import_preview_show_all_by_user") or {}
    user_values = by_user.get(str(user_id)) or {}
    user_values[import_id] = bool(enabled)
    by_user[str(user_id)] = user_values
    session["import_preview_show_all_by_user"] = by_user
    session.modified = True


def clear_import_preview_show_all(user_id, import_id):
    by_user = session.get("import_preview_show_all_by_user") or {}
    user_values = by_user.get(str(user_id)) or {}
    if import_id in user_values:
        user_values.pop(import_id, None)
        by_user[str(user_id)] = user_values
        session["import_preview_show_all_by_user"] = by_user
        session.modified = True




def statement_totals(rows):
    amounts = [Decimal(str(row["amount"])) for row in rows]
    return {
        "debits": -sum(value for value in amounts if value < 0),
        "credits": sum(value for value in amounts if value > 0),
    }


def preview_rows_for_display(rows, show_all=False, limit=IMPORT_PREVIEW_DEFAULT_LIMIT):
    total_rows = len(rows)
    if show_all:
        return rows, total_rows, total_rows
    displayed_rows = rows[:limit]
    return displayed_rows, len(displayed_rows), total_rows


def checkbox_flag_from_multidict(values, name):
    entries = values.getlist(name)
    if not entries:
        return False
    return any(entry == "1" for entry in entries)

def stage_import_preview_rows(db, import_id, rows, household_id=None, user_id=None):
    created_at = datetime.utcnow().isoformat()
    for row in rows:
        is_selected = bool(row.get("selected", True))
        db.execute(
            """
            INSERT INTO import_staging (import_id, household_id, user_id, created_at, row_json, status, import_status, skipped_reason, skipped_details, effective_amount, selected, amount_override, has_override)
            VALUES (?, ?, ?, ?, ?, 'preview', NULL, NULL, NULL, NULL, ?, ?, ?)
            """,
            (
                import_id,
                household_id,
                user_id,
                created_at,
                json.dumps({**row, "selected": is_selected}),
                1 if is_selected else 0,
                None,
                0,
            ),
        )


def get_staged_preview_rows(db, import_id, household_id=None, user_id=None):
    records = get_staged_preview_row_records(db, import_id, household_id=household_id, user_id=user_id)
    parsed_rows = []
    for record in records:
        row = dict(record["row"])
        row["staging_id"] = record["id"]
        row["selected"] = bool(record.get("selected", row.get("selected", True)))
        row["import_status"] = record.get("import_status")
        row["skipped_reason"] = record.get("skipped_reason")
        row["skipped_details"] = record.get("skipped_details")
        row["effective_amount"] = record.get("effective_amount")
        row.setdefault("confidence", 50)
        row.setdefault("confidence_label", confidence_label(row.get("confidence", 50)))
        row.setdefault("suggested_source", "unknown")
        parsed_rows.append(row)
    return parsed_rows


def get_staged_preview_row_records(db, import_id, household_id=None, user_id=None):
    filters = ["import_id = ?"]
    params = [import_id]
    if household_id is not None:
        filters.append("household_id = ?")
        params.append(household_id)
    if user_id is not None:
        filters.append("user_id = ?")
        params.append(user_id)

    staged_rows = db.execute(
        f"""
        SELECT id, row_json, selected, amount_override, has_override, import_status, skipped_reason, skipped_details, effective_amount FROM import_staging
        WHERE {' AND '.join(filters)}
        ORDER BY id ASC
        """,
        tuple(params),
    ).fetchall()
    if not staged_rows:
        return []

    parsed_rows = []
    for row in staged_rows:
        try:
            row_payload = json.loads(row["row_json"])
            row_payload["amount_override"] = row["amount_override"]
            row_payload["has_override"] = bool(row["has_override"])
            sync_preview_row_amount_fields(row_payload)
            parsed_rows.append({"id": row["id"], "selected": bool(row["selected"]), "row": row_payload, "import_status": row["import_status"], "skipped_reason": row["skipped_reason"], "skipped_details": row["skipped_details"], "effective_amount": row["effective_amount"]})
        except (TypeError, ValueError, json.JSONDecodeError):
            continue
    return parsed_rows


def update_staged_preview_row(db, staging_id, row):
    def make_json_safe(value):
        if isinstance(value, Decimal):
            return format(value, "f")
        if isinstance(value, dict):
            return {key: make_json_safe(item) for key, item in value.items()}
        if isinstance(value, list):
            return [make_json_safe(item) for item in value]
        if isinstance(value, tuple):
            return [make_json_safe(item) for item in value]
        return value

    sync_preview_row_amount_fields(row)
    is_selected = bool(row.get("selected", True))
    amount_override = row.get("amount_override")
    has_override = 1 if amount_override is not None else 0
    db.execute(
        "UPDATE import_staging SET row_json = ?, selected = ?, amount_override = ?, has_override = ? WHERE id = ?",
        (json.dumps(make_json_safe(row)), 1 if is_selected else 0, amount_override, has_override, staging_id),
    )


def build_subcategory_options_by_category(db, user_id):
    rows = db.execute(
        """
        SELECT c.name AS category_name, sc.name AS subcategory_name
        FROM subcategories sc
        JOIN categories c ON c.id = sc.category_id
        WHERE sc.user_id = ?
        ORDER BY c.name ASC, sc.name ASC
        """,
        (user_id,),
    ).fetchall()
    options = {}
    for row in rows:
        options.setdefault(row["category_name"], []).append(row["subcategory_name"])
    return options


def build_preview_subcategory_suggestions(db, user_id):
    rows = db.execute(
        """
        SELECT c.name AS category_name, LOWER(TRIM(e.vendor)) AS vendor_key, sc.name AS subcategory_name, COUNT(*) AS hits
        FROM expenses e
        JOIN categories c ON c.id = e.category_id
        JOIN subcategories sc ON sc.id = e.subcategory_id
        WHERE e.user_id = ? AND e.vendor IS NOT NULL AND TRIM(e.vendor) != ''
        GROUP BY c.name, LOWER(TRIM(e.vendor)), sc.name
        ORDER BY hits DESC, sc.name ASC
        """,
        (user_id,),
    ).fetchall()

    suggestions = {}
    for row in rows:
        key = (row["category_name"], row["vendor_key"])
        suggestions.setdefault(key, row["subcategory_name"])
    return suggestions


def suggest_preview_subcategory(row, suggestions_by_vendor):
    category_name = (row.get("category") or "").strip()
    vendor_key = normalize_text(row.get("vendor") or "")
    if not category_name or not vendor_key:
        return ""
    return suggestions_by_vendor.get((category_name, vendor_key), "")


def resolve_preview_subcategory(row, suggestions_by_vendor):
    explicit_subcategory = (
        row.get("override_subcategory")
        or row.get("subcategory")
        or ""
    ).strip()
    if explicit_subcategory:
        return explicit_subcategory
    return suggest_preview_subcategory(row, suggestions_by_vendor)


def apply_staged_category_override(row, category_name, category_id=None):
    selected_category_name = (category_name or "").strip()
    row["category"] = selected_category_name
    row["subcategory"] = ""
    row.pop("override_subcategory", None)
    if selected_category_name:
        row["override_category"] = selected_category_name
        row["category_name"] = selected_category_name
        row["category_id"] = category_id
        row["mapped_category_id"] = category_id
        if row.get("csv_category_name"):
            row["csv_category_match_status"] = "mapped"
    else:
        row.pop("override_category", None)
        row.pop("category_name", None)
        row.pop("category_id", None)
        row.pop("mapped_category_id", None)


def set_staged_row_outcome(db, staging_id, import_status, skipped_reason="", skipped_details="", effective_amount=None):
    db.execute(
        "UPDATE import_staging SET import_status = ?, skipped_reason = ?, skipped_details = ?, effective_amount = ? WHERE id = ?",
        (import_status, skipped_reason or None, skipped_details or None, effective_amount, staging_id),
    )


def reset_staged_row_outcomes(db, import_id, household_id=None, user_id=None):
    filters = ["import_id = ?"]
    params = [import_id]
    if household_id is not None:
        filters.append("household_id = ?")
        params.append(household_id)
    if user_id is not None:
        filters.append("user_id = ?")
        params.append(user_id)
    db.execute(
        f"UPDATE import_staging SET import_status = NULL, skipped_reason = NULL, skipped_details = NULL, effective_amount = NULL WHERE {' AND '.join(filters)}",
        tuple(params),
    )


def parse_selected_row_ids(values):
    selected_row_ids = []
    for raw_id in values:
        try:
            parsed_id = int(raw_id)
        except (TypeError, ValueError):
            continue
        if parsed_id > 0:
            selected_row_ids.append(parsed_id)
    return list(dict.fromkeys(selected_row_ids))


def set_staged_row_selection(db, import_id, staging_id, selected, household_id=None, user_id=None):
    filters = ["id = ?", "import_id = ?"]
    params = [staging_id, import_id]
    if household_id is not None:
        filters.append("household_id = ?")
        params.append(household_id)
    if user_id is not None:
        filters.append("user_id = ?")
        params.append(user_id)

    row = db.execute(
        f"SELECT id FROM import_staging WHERE {' AND '.join(filters)}",
        tuple(params),
    ).fetchone()
    if row is None:
        return 0

    selected_value = 1 if bool(selected) else 0
    db.execute(
        f"UPDATE import_staging SET selected = ? WHERE {' AND '.join(filters)}",
        (selected_value, *params),
    )
    return 1


def bulk_set_staged_selection(db, import_id, selected, household_id=None, user_id=None):
    filters = ["import_id = ?"]
    params = [import_id]
    if household_id is not None:
        filters.append("household_id = ?")
        params.append(household_id)
    if user_id is not None:
        filters.append("user_id = ?")
        params.append(user_id)

    selected_value = 1 if bool(selected) else 0
    result = db.execute(
        f"UPDATE import_staging SET selected = ? WHERE {' AND '.join(filters)}",
        (selected_value, *params),
    )
    return result.rowcount


def update_staged_selection(db, import_id, selected_row_ids, household_id=None, user_id=None, displayed_ids=None):
    records = get_staged_preview_row_records(db, import_id, household_id=household_id, user_id=user_id)
    if not records:
        return 0
    selected_set = set(selected_row_ids)
    updated = 0
    for record in records:
        if displayed_ids is not None and record["id"] not in displayed_ids:
            continue
        is_selected = record["id"] in selected_set
        if bool(record.get("selected", True)) == is_selected:
            continue
        db.execute("UPDATE import_staging SET selected = ? WHERE id = ?", (1 if is_selected else 0, record["id"]))
        row = record["row"]
        row["selected"] = is_selected
        update_staged_preview_row(db, record["id"], row)
        updated += 1
    return updated

def placeholder_columns_from_mapping(mapping):
    indices = []
    for value in (mapping or {}).values():
        try:
            index = int(value)
            if 0 <= index < 128:
                indices.append(index)
        except (TypeError, ValueError):
            continue
    if not indices:
        return []
    return [f"Column {i + 1}" for i in range(max(indices) + 1)]


def detect_mutually_exclusive_amount_columns(rows, start_index=2, end_index=7):
    if not rows:
        return None

    max_width = max((len(row) for row in rows), default=0)
    if max_width <= start_index:
        return None

    end = min(max_width, end_index)
    candidates = []
    for left_idx in range(start_index, end):
        for right_idx in range(left_idx + 1, end):
            left_count = 0
            right_count = 0
            both_non_zero = 0
            either_non_zero = 0
            invalid_parse = 0
            for row in rows:
                left_text = row[left_idx] if left_idx < len(row) else ""
                right_text = row[right_idx] if right_idx < len(row) else ""
                left_money = parse_money(left_text)
                right_money = parse_money(right_text)
                left_has_text = bool((left_text or "").strip())
                right_has_text = bool((right_text or "").strip())

                if left_has_text and left_money is None:
                    invalid_parse += 1
                if right_has_text and right_money is None:
                    invalid_parse += 1

                left_present = left_money is not None and abs(left_money) > 0
                right_present = right_money is not None and abs(right_money) > 0
                if left_present:
                    left_count += 1
                if right_present:
                    right_count += 1
                if left_present or right_present:
                    either_non_zero += 1
                if left_present and right_present:
                    both_non_zero += 1

            if either_non_zero == 0:
                continue

            mutual_exclusive_ratio = (either_non_zero - both_non_zero) / either_non_zero
            if left_count == 0 or right_count == 0:
                continue
            if invalid_parse > max(2, len(rows) // 5):
                continue
            if mutual_exclusive_ratio < 0.8:
                continue

            candidates.append((left_idx, right_idx, both_non_zero, invalid_parse))

    if not candidates:
        return None

    left_idx, right_idx, _, _ = sorted(candidates, key=lambda item: (item[0], item[1]))[0]
    return {"debit": str(left_idx), "credit": str(right_idx)}


def amex_statement_rows(rows, headers, mapping):
    """Recover payment rows displaced in Amex Excel and CSV exports."""
    names = [normalize_header_name(value) for value in headers]
    expected = {"date processed", "description", "amount", "merchant address"}
    if not expected.issubset(names):
        yield from rows
        return
    desc, amount, details = (names.index(name) for name in ("description", "amount", "merchant address"))
    if mapping.get("description") != str(desc) or mapping.get("amount") != str(amount):
        yield from rows
        return
    for row in rows:
        if (len(row) > max(desc, amount, details) and not row[amount].strip()
                and "payment received" in normalize_description(row[details])
                and parse_money(row[desc]) is not None):
            row = list(row)
            row[amount], row[desc] = row[desc], row[details]
        yield row


def parse_csv_transactions(rows, mapping, user_id, bank_type="default", skip_payments=False, source_type=None):
    parsed_rows = []
    resolved_source_type = source_type or infer_import_source_type(bank_type, mapping)
    diagnostics = {
        "total_rows_seen": 0,
        "rows_with_debit": 0,
        "rows_with_credit": 0,
        "skipped_invalid_date": 0,
        "skipped_missing_amount": 0,
        "skipped_invalid_amount_parse": 0,
        "skipped_both_debit_and_credit": 0,
        "skipped_payment_rows": 0,
    }

    for row_index, raw_row in enumerate(rows):
        diagnostics["total_rows_seen"] += 1
        row = [cell.strip() for cell in raw_row]

        def get_value(field):
            column = mapping.get(field, "")
            if column == "":
                return ""
            try:
                idx = int(column)
            except ValueError:
                return ""
            return row[idx] if 0 <= idx < len(row) else ""

        parsed_date = parse_transaction_date(get_value("date"))
        row_description = get_value("description") or get_value("vendor")
        row_category = get_value("category")
        row_subcategory = get_value("subcategory")
        csv_category_name = normalize_csv_category_name(row_category)
        normalized_description = normalize_description(row_description)
        row_vendor = get_value("vendor") or derive_vendor(row_description)
        row_paid_by = normalize_paid_by(get_value("paid_by"))
        row_scope = normalize_expense_scope(get_value("scope"), default="")

        amount = None
        debit_value = None
        credit_value = None
        amount_col = mapping.get("amount", "")
        if amount_col != "":
            amount_raw = get_value("amount")
            amount = parse_money(amount_raw)
            if amount_raw.strip() and amount is None:
                diagnostics["skipped_invalid_amount_parse"] += 1
                continue
        else:
            debit_raw = get_value("debit")
            credit_raw = get_value("credit")
            debit_value = parse_money(debit_raw) if debit_raw.strip() else None
            credit_value = parse_money(credit_raw) if credit_raw.strip() else None

            if debit_raw.strip() and debit_value is None:
                diagnostics["skipped_invalid_amount_parse"] += 1
                continue
            if credit_raw.strip() and credit_value is None:
                diagnostics["skipped_invalid_amount_parse"] += 1
                continue

            debit_present = debit_value is not None and abs(debit_value) > 0
            credit_present = credit_value is not None and abs(credit_value) > 0

            if debit_present:
                diagnostics["rows_with_debit"] += 1
            if credit_present:
                diagnostics["rows_with_credit"] += 1

            if debit_present and credit_present:
                diagnostics["skipped_both_debit_and_credit"] += 1
                continue

            if debit_present:
                amount = -abs(debit_value)
            elif credit_present:
                amount = abs(credit_value)
            else:
                diagnostics["skipped_missing_amount"] += 1
                continue

        if amount is None and bank_type == "amex" and any(keyword in normalized_description for keyword in PAYMENT_KEYWORDS):
            extracted_amount, cleaned_description = extract_embedded_amount(row_description)
            if extracted_amount is not None:
                amount = extracted_amount
                row_description = cleaned_description
                normalized_description = normalize_description(row_description)
                row_vendor = get_value("vendor") or derive_vendor(row_description)

        if parsed_date is None:
            diagnostics["skipped_invalid_date"] += 1
            continue
        if amount is None:
            diagnostics["skipped_missing_amount"] += 1
            continue

        if bank_type == "amex":
            if any(keyword in normalized_description for keyword in PAYMENT_KEYWORDS):
                amount = abs(amount)
            else:
                amount = -abs(amount)

        payment_like_description = any(keyword in normalized_description for keyword in PAYMENT_KEYWORDS)
        if skip_payments and payment_like_description:
            diagnostics["skipped_payment_rows"] += 1
            continue

        refund_or_payment = is_refund_or_payment_row(row_description, row_category)
        normalized_amount, amount_classification = normalize_amount_for_confirm(
            {
                "amount": amount,
                "debit_value": debit_value,
                "credit_value": credit_value,
                "description": row_description,
                "category": row_category,
                "source_type": resolved_source_type,
            }
        )

        parsed_rows.append(
            {
                "row_index": row_index,
                "user_id": user_id,
                "date": parsed_date.date().isoformat(),
                "amount": normalized_amount,
                "debit_value": debit_value,
                "credit_value": credit_value,
                "description": row_description,
                "vendor": row_vendor,
                "vendor_key": normalize_text(row_vendor),
                "vendor_rule_key": extract_pattern(row_vendor, max_words=4),
                "normalized_description": normalized_description,
                "description_rule_key": extract_pattern(row_description),
                "category": infer_category(row_description, row_category),
                "csv_category_name": csv_category_name,
                "csv_subcategory_name": (row_subcategory or "").strip(),
                "tags": derive_tags(row_description),
                "paid_by": row_paid_by,
                "scope": row_scope,
                "source_type": resolved_source_type,
                "is_refund_or_payment": refund_or_payment,
                "amount_classification": amount_classification,
            }
        )

    diagnostics["skipped_rows"] = (
        diagnostics["skipped_missing_amount"]
        + diagnostics["skipped_invalid_date"]
        + diagnostics["skipped_invalid_amount_parse"]
        + diagnostics["skipped_both_debit_and_credit"]
        + diagnostics["skipped_payment_rows"]
    )
    return parsed_rows, diagnostics

def spreadsheet_text(value):
    if isinstance(value, str) and (value.startswith(("\t", "\r", "\n")) or
                                   value.lstrip().startswith(("=", "+", "-", "@", "＝", "＋", "－", "＠"))):
        return "'" + value
    return value


def ai_categorize_stub(_description, _vendor):
    return ""


def create_app(test_config=None):
    app = Flask(__name__, instance_relative_config=True)
    app.config.from_mapping(
        SECRET_KEY=os.environ.get("SECRET_KEY"),
        SESSION_COOKIE_HTTPONLY=True,
        SESSION_COOKIE_SAMESITE="Lax",
        SESSION_COOKIE_SECURE=os.environ.get("SESSION_COOKIE_SECURE") == "1",
        MAX_CONTENT_LENGTH=MAX_FILE_BYTES + 512 * 1024,
        DATABASE=os.path.join(app.instance_path, "expense_tracker.sqlite"),
        ENABLE_LEARNING_RULES=True,
        ENABLE_AI_CATEGORIZATION=False,
    )

    app.config[HOST_KEY] = os.environ.get(HOST_KEY, "")
    app.config[LOGIN_KEY] = os.environ.get(LOGIN_KEY, "")
    if test_config is not None:
        app.config.update(test_config)

    if not app.secret_key or (not app.testing and len(app.secret_key.strip()) < 32):
        raise RuntimeError("Set SECRET_KEY to a random secret of at least 32 characters before starting the app.")

    install_access_policy(app)

    @app.template_global()
    def csrf_token():
        if "_csrf" not in session:
            session["_csrf"] = secrets.token_urlsafe(32)
        return session["_csrf"]

    @app.before_request
    def protect_form():
        if request.method in {"POST", "PUT", "PATCH", "DELETE"}:
            token = request.headers.get("X-CSRF-Token") or request.form.get("_csrf", "")
            expected = session.get("_csrf")
            if not expected or not token.isascii() or not hmac.compare_digest(expected, token):
                return "Your form has expired. Reload the page and try again.", 400

    @app.after_request
    def security_headers(response):
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["X-Frame-Options"] = "DENY"
        response.headers["Referrer-Policy"] = "same-origin"
        response.headers["Content-Security-Policy"] = "frame-ancestors 'none'; object-src 'none'; base-uri 'self'; form-action 'self'"
        if request.endpoint != "static":
            response.cache_control.no_store = True
        return response

    @app.errorhandler(413)
    def upload_too_large(_error):
        return "Upload too large. Split the statement into files under 4 MiB and try again.", 413

    os.makedirs(app.instance_path, exist_ok=True)
    app.config.setdefault("DB_INIT_ERROR", None)
    db_config = parse_database_config(
        app.config.get("DATABASE"),
        prefer_test_database_url=bool(app.config.get("TESTING")),
    )
    if os.environ.get("EXPENSE_REQUIRE_POSTGRES") == "1" and db_config["backend"] != "postgres":
        raise RuntimeError("Set up the restricted PostgreSQL login before starting the web service.")
    app.config["DB_BACKEND"] = db_config["backend"]
    app.config["DB_DATABASE_NAME"] = db_config["database_name"]
    app.config["DB_CONFIG"] = db_config
    if db_config["backend"] == "postgres" and app.config.get("DATABASE"):
        sqlite_path = app.config["DATABASE"]
        if os.path.exists(sqlite_path):
            print(f"[DB WARNING] SQLite file exists but DATABASE_URL is set, ignoring: {sqlite_path}")

    @app.teardown_appcontext
    def close_db(_=None):
        db = g.pop("db", None)
        if db is not None:
            db.close()

    def get_db():
        if "db" not in g:
            try:
                g.db = connect_db(app.config["DB_CONFIG"])
            except Exception as exc:
                message = f"Unable to open {app.config['DB_BACKEND']} database: {exc}"
                print(f"[DB ERROR] {message}")
                app.config["DB_INIT_ERROR"] = message
                raise DatabaseInitError(message) from exc
        return g.db


    def init_db():
        try:
            config = app.config["DB_CONFIG"]
            if config["backend"] == "postgres" and not config.get("require_test_database"):
                with connect_db(config) as conn:
                    validate_runtime_role(conn)
            else:
                apply_migrations(config)
                with connect_db(config) as conn:
                    conn.execute("SELECT 1").fetchone()
            app.config["DB_INIT_ERROR"] = None
            print(f"DB backend={app.config['DB_BACKEND']} OK")
        except (OSError, RuntimeError, Exception) as exc:
            message = f"Failed to initialize {app.config['DB_BACKEND']} database: {exc}"
            print(f"[DB INIT ERROR] {message}")
            app.config["DB_INIT_ERROR"] = message
            raise DatabaseInitError(message) from exc

    @app.cli.command("init-db")
    def init_db_command():
        init_db()
        print("Initialized the database.")

    @app.get("/health/db")
    def db_health():
        try:
            health = get_db_health(app.config["DB_CONFIG"])
            return jsonify({
                **health,
                "backend": app.config["DB_BACKEND"],
            })
        except Exception:
            return jsonify({
                "ok": False,
                "backend": app.config.get("DB_BACKEND"),
                "schema_version": 0,
                "missing_tables": [],
                "missing_columns": {},
                "missing_indexes": [],
                "error": "Database unavailable.",
            }), 500

    def login_required(view):
        @wraps(view)
        def wrapped_view(**kwargs):
            if g.user is None:
                return redirect(url_for("login"))
            return view(**kwargs)

        return wrapped_view

    def resolve_dashboard_filters(args, default_to_current_month=True):
        selected_month = (args.get("month") or "").strip()
        start_date = (args.get("start") or "").strip()
        end_date = (args.get("end") or "").strip()
        quick = (args.get("preset") or "").strip()

        tx_date_from = (args.get("tx_date_from") or "").strip()
        tx_date_to = (args.get("tx_date_to") or "").strip()
        tx_amount_min = (args.get("tx_amount_min") or "").strip()
        tx_amount_max = (args.get("tx_amount_max") or "").strip()
        tx_paid_by = (args.get("tx_paid_by") or "").strip().upper()
        tx_scope = normalize_expense_scope(args.get("tx_scope"), default="")
        tx_category_id = (args.get("tx_category_id") or "").strip()
        tx_subcategory_id = (args.get("tx_subcategory_id") or "").strip()
        tx_vendor_q = (args.get("tx_vendor_q") or "").strip()
        tx_description_q = (args.get("tx_description_q") or "").strip()
        tx_q = (args.get("tx_q") or "").strip()
        tx_confidence_bucket = (args.get("tx_confidence_bucket") or "").strip().lower()
        tx_source = (args.get("tx_source") or "").strip()
        tx_transfer_mode = (args.get("tx_transfer_mode") or "all").strip().lower() or "all"

        def parse_date(value):
            if not value:
                return None
            try:
                return datetime.strptime(value, "%Y-%m-%d").date()
            except ValueError:
                return None

        def parse_number(value):
            if value == "":
                return None
            try:
                return float(value)
            except ValueError:
                return None

        today = date.today()
        if quick == "this_month":
            first = today.replace(day=1)
            start_date, end_date = first.isoformat(), today.isoformat()
            selected_month = ""
        elif quick == "last_month":
            first_of_this_month = today.replace(day=1)
            end = first_of_this_month - timedelta(days=1)
            start = end.replace(day=1)
            start_date, end_date = start.isoformat(), end.isoformat()
            selected_month = ""
        elif quick == "last_3_months":
            first_of_this_month = today.replace(day=1)
            start = (first_of_this_month - timedelta(days=1)).replace(day=1)
            start = (start - timedelta(days=1)).replace(day=1)
            start_date, end_date = start.isoformat(), today.isoformat()
            selected_month = ""
        elif quick == "ytd":
            start = today.replace(month=1, day=1)
            start_date, end_date = start.isoformat(), today.isoformat()
            selected_month = ""

        parsed_start = parse_date(start_date)
        parsed_end = parse_date(end_date)

        if start_date and end_date and parsed_start and parsed_end and parsed_start > parsed_end:
            parsed_start, parsed_end = parsed_end, parsed_start
            start_date, end_date = parsed_start.isoformat(), parsed_end.isoformat()

        if selected_month and (parsed_start or parsed_end):
            selected_month = ""

        filter_sql = "e.household_id = ?"
        params = [g.household_id]
        period_label = "All time"

        if parsed_start and parsed_end:
            filter_sql += " AND e.date BETWEEN ? AND ?"
            params.extend([start_date, end_date])
            period_label = f"{start_date} → {end_date}"
        elif selected_month:
            filter_sql += " AND e.date LIKE ?"
            params.append(f"{selected_month}%")
            period_label = selected_month
        else:
            if default_to_current_month:
                selected_month = today.strftime("%Y-%m")
                filter_sql += " AND e.date LIKE ?"
                params.append(f"{selected_month}%")
                period_label = selected_month

        tx_sql_parts = []
        tx_params = []

        tx_parsed_date_from = parse_date(tx_date_from)
        tx_parsed_date_to = parse_date(tx_date_to)
        if tx_date_from and tx_date_to and tx_parsed_date_from and tx_parsed_date_to and tx_parsed_date_from > tx_parsed_date_to:
            tx_parsed_date_from, tx_parsed_date_to = tx_parsed_date_to, tx_parsed_date_from
            tx_date_from, tx_date_to = tx_parsed_date_from.isoformat(), tx_parsed_date_to.isoformat()

        if tx_parsed_date_from:
            tx_sql_parts.append("e.date >= ?")
            tx_params.append(tx_date_from)
        if tx_parsed_date_to:
            tx_sql_parts.append("e.date <= ?")
            tx_params.append(tx_date_to)

        parsed_amount_min = parse_number(tx_amount_min)
        parsed_amount_max = parse_number(tx_amount_max)
        if parsed_amount_min is not None and parsed_amount_max is not None and parsed_amount_min > parsed_amount_max:
            parsed_amount_min, parsed_amount_max = parsed_amount_max, parsed_amount_min
            tx_amount_min, tx_amount_max = str(parsed_amount_min), str(parsed_amount_max)

        if parsed_amount_min is not None:
            tx_sql_parts.append("ABS(e.amount) >= ?")
            tx_params.append(parsed_amount_min)
        if parsed_amount_max is not None:
            tx_sql_parts.append("ABS(e.amount) <= ?")
            tx_params.append(parsed_amount_max)

        if tx_paid_by in {"DK", "YZ"}:
            tx_sql_parts.append("e.paid_by = ?")
            tx_params.append(tx_paid_by)
        elif tx_paid_by == "BLANK":
            tx_sql_parts.append("COALESCE(TRIM(e.paid_by), '') = ''")

        if tx_scope in EXPENSE_SCOPE_OPTIONS:
            tx_sql_parts.append("e.scope = ?")
            tx_params.append(tx_scope)

        if tx_category_id:
            if tx_category_id == "uncategorized":
                tx_sql_parts.append("e.category_id IS NULL")
            else:
                try:
                    tx_category_id_int = int(tx_category_id)
                except ValueError:
                    tx_category_id_int = None
                if tx_category_id_int:
                    tx_sql_parts.append("e.category_id = ?")
                    tx_params.append(tx_category_id_int)
        if tx_subcategory_id:
            if tx_subcategory_id == "none":
                tx_sql_parts.append("e.subcategory_id IS NULL")
            else:
                try:
                    tx_subcategory_id_int = int(tx_subcategory_id)
                except ValueError:
                    tx_subcategory_id_int = None
                if tx_subcategory_id_int:
                    tx_sql_parts.append("e.subcategory_id = ?")
                    tx_params.append(tx_subcategory_id_int)

        if tx_vendor_q:
            tx_sql_parts.append("LOWER(COALESCE(e.vendor, '')) LIKE ?")
            tx_params.append(f"%{tx_vendor_q.lower()}%")

        if tx_description_q:
            tx_sql_parts.append("LOWER(COALESCE(e.description, '')) LIKE ?")
            tx_params.append(f"%{tx_description_q.lower()}%")

        if tx_q and not tx_vendor_q and not tx_description_q:
            tx_sql_parts.append("(LOWER(COALESCE(e.vendor, '')) LIKE ? OR LOWER(COALESCE(e.description, '')) LIKE ?)")
            tx_params.extend([f"%{tx_q.lower()}%", f"%{tx_q.lower()}%"])

        if tx_confidence_bucket == "high":
            tx_sql_parts.append("e.category_confidence >= 80")
        elif tx_confidence_bucket == "medium":
            tx_sql_parts.append("e.category_confidence >= 50 AND e.category_confidence < 80")
        elif tx_confidence_bucket == "low":
            tx_sql_parts.append("e.category_confidence < 50")
        elif tx_confidence_bucket == "transfer":
            tx_sql_parts.append("e.category_source = 'transfer'")
        elif tx_confidence_bucket == "unknown":
            tx_sql_parts.append("e.category_confidence IS NULL")

        if tx_source:
            tx_sql_parts.append("LOWER(COALESCE(e.category_source, '')) LIKE ?")
            tx_params.append(f"%{tx_source.lower()}%")

        if tx_transfer_mode == "only":
            tx_sql_parts.append("e.is_transfer = 1")
        elif tx_transfer_mode == "exclude":
            tx_sql_parts.append("COALESCE(e.is_transfer, 0) = 0")
        else:
            tx_transfer_mode = "all"

        tx_filter_sql = " AND ".join(tx_sql_parts) if tx_sql_parts else "1=1"

        tx_filter_values = {
            "tx_date_from": tx_date_from,
            "tx_date_to": tx_date_to,
            "tx_amount_min": tx_amount_min,
            "tx_amount_max": tx_amount_max,
            "tx_paid_by": tx_paid_by if tx_paid_by in {"DK", "YZ", "BLANK"} else "",
            "tx_scope": tx_scope if tx_scope in EXPENSE_SCOPE_OPTIONS else "",
            "tx_category_id": tx_category_id,
            "tx_subcategory_id": tx_subcategory_id,
            "tx_vendor_q": tx_vendor_q,
            "tx_description_q": tx_description_q,
            "tx_confidence_bucket": tx_confidence_bucket,
            "tx_source": tx_source,
            "tx_transfer_mode": tx_transfer_mode,
        }
        active_tx_filter_count = sum(1 for value in tx_filter_values.values() if value not in {"", "all"})

        return {
            "filter_sql": filter_sql,
            "params": params,
            "selected_month": selected_month,
            "start_date": start_date,
            "end_date": end_date,
            "parsed_start_date": parsed_start,
            "parsed_end_date": parsed_end,
            "period_label": period_label,
            "tx_filter_sql": tx_filter_sql,
            "tx_params": tx_params,
            "tx_filter_values": tx_filter_values,
            "active_tx_filter_count": active_tx_filter_count,
        }

    def current_filter_redirect_params(values_source):
        month = (values_source.get("month") or "").strip()
        start_date = (values_source.get("start") or "").strip()
        end_date = (values_source.get("end") or "").strip()

        params = {}
        if start_date and end_date:
            params["start"] = start_date
            params["end"] = end_date
        elif month:
            params["month"] = month

        for key in [
            "settlement_tab",
            "spend_mode",
            "spend_view",
            "spend_compare",
            "tx_date_from",
            "tx_date_to",
            "tx_amount_min",
            "tx_amount_max",
            "tx_paid_by",
            "tx_scope",
            "tx_category_id",
            "tx_subcategory_id",
            "tx_vendor_q",
            "tx_description_q",
            "tx_confidence_bucket",
            "tx_source",
            "tx_transfer_mode",
        ]:
            value = (values_source.get(key) or "").strip()
            if value:
                params[key] = value
        return params

    BUDGET_TYPES = {"Fixed", "Flexible"}

    def _normalize_budget_type(raw_value, default="Flexible"):
        value = (raw_value or "").strip()
        return value if value in BUDGET_TYPES else default

    def parse_budget_month(raw_value):
        value = (raw_value or "").strip()
        if re.fullmatch(r"\d{4}-\d{2}", value):
            return value
        return date.today().strftime("%Y-%m")

    def normalize_budget_view(raw_value):
        value = (raw_value or "").strip().lower()
        if value in {"household", "dk", "yz"}:
            return value
        return "household"

    def normalize_budget_scope(raw_value):
        value = (raw_value or "").strip().lower()
        if value in {"shared", "personal", "all"}:
            return value
        return "shared"


    BUDGET_IMPORT_COLUMN_ALIASES = {
        "year": {"year"},
        "month": {"month"},
        "view": {"view"},
        "scope": {"scope"},
        "category": {"category"},
        "subcategory": {"subcategory"},
        "type": {"type", "budget type"},
        "budget": {"budget", "monthly budget", "amount"},
        "rollover": {"rollover"},
    }

    def _normalize_budget_import_type(raw_value):
        value = (raw_value or "").strip().lower()
        if value == "fixed":
            return "Fixed"
        if value == "flexible":
            return "Flexible"
        return ""

    def _build_budget_import_column_map(fieldnames):
        normalized_to_original = {}
        for fieldname in fieldnames or ():
            normalized = normalize_header_match_key(fieldname)
            if normalized and normalized not in normalized_to_original:
                normalized_to_original[normalized] = fieldname
        column_map = {}
        for canonical, aliases in BUDGET_IMPORT_COLUMN_ALIASES.items():
            matched_header = ""
            for alias in aliases:
                alias_key = normalize_header_match_key(alias)
                if alias_key in normalized_to_original:
                    matched_header = normalized_to_original[alias_key]
                    break
            column_map[canonical] = matched_header
        return column_map

    def _parse_budget_import_month(raw_year, raw_month):
        year_text = (raw_year or "").strip()
        month_text = (raw_month or "").strip()
        if not year_text and re.fullmatch(r"\d{4}-\d{1,2}", month_text):
            year_text, month_text = month_text.split("-", 1)
        if not re.fullmatch(r"\d{4}", year_text):
            return "", "Year must be a 4-digit year."
        year_value = int(year_text)
        if year_value < 2000 or year_value > 2100:
            return "", "Year is out of supported range."
        month_value = None
        if re.fullmatch(r"\d{1,2}", month_text):
            month_value = int(month_text)
        else:
            month_key = normalize_header_match_key(month_text)
            month_lookup = {
                "jan": 1,
                "january": 1,
                "feb": 2,
                "february": 2,
                "mar": 3,
                "march": 3,
                "apr": 4,
                "april": 4,
                "may": 5,
                "jun": 6,
                "june": 6,
                "jul": 7,
                "july": 7,
                "aug": 8,
                "august": 8,
                "sep": 9,
                "sept": 9,
                "september": 9,
                "oct": 10,
                "october": 10,
                "nov": 11,
                "november": 11,
                "dec": 12,
                "december": 12,
            }
            month_value = month_lookup.get(month_key)
        if month_value is None or month_value < 1 or month_value > 12:
            return "", "Month must be 1-12 or a month name."
        return f"{year_value:04d}-{month_value:02d}", ""

    def _load_budget_import_preview(db, csv_text):
        reader = csv.DictReader(io.StringIO(csv_text))
        fieldnames = reader.fieldnames or []
        column_map = _build_budget_import_column_map(fieldnames)
        missing_headers = [
            header
            for header in ["year", "month", "view", "scope", "category", "type", "budget"]
            if not column_map.get(header)
        ]
        if missing_headers:
            return {
                "rows": [],
                "valid_rows": [],
                "create_count": 0,
                "update_count": 0,
                "error_count": 0,
                "total_budget": 0.0,
                "header_errors": [f"Missing required column: {name}" for name in missing_headers],
            }

        categories = db.execute(
            "SELECT id, name FROM categories WHERE user_id = ?",
            (g.user["id"],),
        ).fetchall()
        category_lookup = {normalize_description(row["name"]): row for row in categories}
        subcategory_rows = db.execute(
            "SELECT id, category_id, name FROM subcategories WHERE user_id = ?",
            (g.user["id"],),
        ).fetchall()
        subcategories_by_category = {}
        for row in subcategory_rows:
            subcategories_by_category.setdefault(row["category_id"], []).append(row)
        subcategory_lookup = {}
        for category_id, rows in subcategories_by_category.items():
            subcategory_lookup[category_id] = {normalize_description(row["name"]): row for row in rows}

        preview_rows = []
        valid_rows = []
        create_count = 0
        update_count = 0
        total_budget = 0.0

        for idx, csv_row in enumerate(reader, start=2):
            row_errors = []
            category_name = (csv_row.get(column_map["category"], "") or "").strip()
            subcategory_name = (csv_row.get(column_map["subcategory"], "") or "").strip() if column_map.get("subcategory") else ""
            month_value, month_error = _parse_budget_import_month(
                csv_row.get(column_map["year"], ""),
                csv_row.get(column_map["month"], ""),
            )
            if month_error:
                row_errors.append(month_error)

            view_raw = (csv_row.get(column_map["view"], "") or "").strip()
            view_mode = normalize_budget_view(view_raw)
            if view_mode != view_raw.lower():
                row_errors.append("View must be household, dk, or yz.")

            scope_raw = (csv_row.get(column_map["scope"], "") or "").strip()
            scope_mode = normalize_budget_scope(scope_raw)
            if scope_mode != scope_raw.lower():
                row_errors.append("Scope must be shared, personal, or all.")

            budget_type = _normalize_budget_import_type(csv_row.get(column_map["type"], ""))
            if not budget_type:
                row_errors.append("Type must be Fixed or Flexible.")

            budget_amount = parse_money(csv_row.get(column_map["budget"], ""))
            if budget_amount is None:
                row_errors.append("Budget must be a number.")
            else:
                budget_amount = round(float(budget_amount), 2)

            rollover_amount = 0.0
            if column_map.get("rollover"):
                rollover_value = (csv_row.get(column_map["rollover"], "") or "").strip()
                if rollover_value:
                    parsed_rollover = parse_money(rollover_value)
                    if parsed_rollover is None:
                        row_errors.append("Rollover must be a number.")
                    else:
                        rollover_amount = round(float(parsed_rollover), 2)

            category = category_lookup.get(normalize_description(category_name))
            category_id = None
            subcategory_id = 0
            if not category:
                row_errors.append("Unknown category.")
            else:
                category_id = category["id"]
                category_subcategories = subcategories_by_category.get(category_id, [])
                if subcategory_name:
                    normalized_subcategory = normalize_description(subcategory_name)
                    if normalized_subcategory == normalize_description("No subcategory"):
                        subcategory_id = 0
                    else:
                        subcategory = (subcategory_lookup.get(category_id) or {}).get(normalized_subcategory)
                        if not subcategory:
                            row_errors.append("Unknown subcategory for category.")
                        else:
                            subcategory_id = subcategory["id"]
                elif category_subcategories:
                    subcategory_id = 0

            exists = False
            if not row_errors and category_id is not None:
                exists = (
                    db.execute(
                        """
                        SELECT 1
                        FROM monthly_budgets
                        WHERE household_id = ? AND month = ? AND view_mode = ? AND scope_mode = ?
                          AND category_id = ? AND subcategory_id = ?
                        """,
                        (g.household_id, month_value, view_mode, scope_mode, category_id, subcategory_id),
                    ).fetchone()
                    is not None
                )

            action = "error" if row_errors else ("update" if exists else "create")
            if action == "create":
                create_count += 1
            elif action == "update":
                update_count += 1
            if not row_errors:
                total_budget += budget_amount
                valid_rows.append(
                    {
                        "month": month_value,
                        "view_mode": view_mode,
                        "scope_mode": scope_mode,
                        "category_id": category_id,
                        "subcategory_id": subcategory_id,
                        "budget_type": budget_type,
                        "budget_amount": budget_amount,
                        "rollover_amount": rollover_amount,
                    }
                )

            preview_rows.append(
                {
                    "line_number": idx,
                    "month": month_value,
                    "view_mode": view_mode,
                    "scope_mode": scope_mode,
                    "category_name": category_name,
                    "subcategory_name": subcategory_name,
                    "budget_type": budget_type or (csv_row.get(column_map["type"], "") or "").strip(),
                    "budget_amount": budget_amount if budget_amount is not None else 0.0,
                    "rollover_amount": rollover_amount,
                    "action": action,
                    "errors": row_errors,
                }
            )

        return {
            "rows": preview_rows,
            "valid_rows": valid_rows,
            "create_count": create_count,
            "update_count": update_count,
            "error_count": len([row for row in preview_rows if row["action"] == "error"]),
            "total_budget": round(total_budget, 2),
            "header_errors": [],
        }

    def _budget_expense_filters(view_mode, scope_mode):
        where_parts = ["e.household_id = ?", "e.is_transfer = 0"]
        params = [g.household_id]
        if view_mode in {"dk", "yz"}:
            where_parts.append("e.paid_by = ?")
            params.append(view_mode.upper())
        if scope_mode == "shared":
            where_parts.append("e.scope = 'shared'")
        elif scope_mode == "personal":
            where_parts.append("e.scope IN ('dk_personal', 'yz_personal')")
        return where_parts, params

    def _fetch_budget_settings(db, month_value, view_mode, scope_mode):
        rows = db.execute(
            """
            SELECT category_id, subcategory_id, budget_type, budget_amount, rollover_amount
            FROM monthly_budgets
            WHERE household_id = ? AND month = ? AND view_mode = ? AND scope_mode = ?
            """,
            (g.household_id, month_value, view_mode, scope_mode),
        ).fetchall()
        return {(row["category_id"], row["subcategory_id"]): row for row in rows}

    def _fetch_budget_settings_for_range(db, start_month, end_month, view_mode, scope_mode):
        rows = db.execute(
            """
            SELECT
                category_id,
                subcategory_id,
                CASE
                    WHEN COUNT(DISTINCT budget_type) = 1 THEN MIN(budget_type)
                    ELSE 'Mixed'
                END AS budget_type,
                COALESCE(SUM(budget_amount), 0) AS budget_amount,
                COALESCE(SUM(rollover_amount), 0) AS rollover_amount
            FROM monthly_budgets
            WHERE household_id = ? AND month >= ? AND month <= ? AND view_mode = ? AND scope_mode = ?
            GROUP BY category_id, subcategory_id
            """,
            (g.household_id, start_month, end_month, view_mode, scope_mode),
        ).fetchall()
        return {(row["category_id"], row["subcategory_id"]): row for row in rows}

    def _expense_allocation_rows_sql(where_sql):
        return """
            SELECT e.id AS expense_id, e.date AS expense_date, e.category_id, e.subcategory_id, e.amount
            FROM expenses e
            WHERE {where_sql}
              AND NOT EXISTS (SELECT 1 FROM expense_splits es WHERE es.expense_id = e.id)
            UNION ALL
            SELECT e.id AS expense_id, e.date AS expense_date, es.category_id, es.subcategory_id, es.amount
            FROM expenses e
            JOIN expense_splits es ON es.expense_id = e.id
            WHERE {where_sql}
        """.format(where_sql=where_sql)

    def _fetch_actual_map(db, month_value, view_mode, scope_mode):
        where_parts, params = _budget_expense_filters(view_mode, scope_mode)
        where_parts.append("e.date LIKE ?")
        params.append(f"{month_value}%")
        rows = db.execute(
            """
            SELECT alloc.category_id, COALESCE(alloc.subcategory_id, 0) AS subcategory_id, COALESCE(SUM(-alloc.amount), 0) AS actual
            FROM ({allocation_sql}) alloc
            GROUP BY alloc.category_id, COALESCE(alloc.subcategory_id, 0)
            """.format(allocation_sql=_expense_allocation_rows_sql(" AND ".join(where_parts))),
            tuple(params + params),
        ).fetchall()
        return {(row["category_id"], row["subcategory_id"]): float(row["actual"] or 0) for row in rows}

    def _fetch_actual_map_for_dates(db, start_date, end_date, view_mode, scope_mode):
        where_parts, params = _budget_expense_filters(view_mode, scope_mode)
        where_parts.append("e.date >= ?")
        where_parts.append("e.date <= ?")
        params.extend([start_date, end_date])
        rows = db.execute(
            """
            SELECT alloc.category_id, COALESCE(alloc.subcategory_id, 0) AS subcategory_id, COALESCE(SUM(-alloc.amount), 0) AS actual
            FROM ({allocation_sql}) alloc
            GROUP BY alloc.category_id, COALESCE(alloc.subcategory_id, 0)
            """.format(allocation_sql=_expense_allocation_rows_sql(" AND ".join(where_parts))),
            tuple(params + params),
        ).fetchall()
        return {(row["category_id"], row["subcategory_id"]): float(row["actual"] or 0) for row in rows}

    def _build_budget_rows(db, month_value, view_mode, scope_mode, period_mode="single", start_month=None, end_month=None):
        categories = db.execute(
            "SELECT id, name FROM categories WHERE user_id = ? ORDER BY name",
            (g.user["id"],),
        ).fetchall()
        subcategories = db.execute(
            "SELECT id, category_id, name FROM subcategories WHERE user_id = ? ORDER BY name",
            (g.user["id"],),
        ).fetchall()
        subcategories_by_category = {}
        for row in subcategories:
            subcategories_by_category.setdefault(row["category_id"], []).append(row)
        for rows in subcategories_by_category.values():
            rows.sort(key=lambda row: row["name"].lower())

        year = int(month_value.split("-")[0])
        period_start_month = month_value
        period_end_month = month_value
        if period_mode == "ytd":
            period_start_month = f"{year}-01"
        elif period_mode == "custom":
            period_start_month = start_month or month_value
            period_end_month = end_month or month_value
        if period_mode == "single":
            settings_map = _fetch_budget_settings(db, month_value, view_mode, scope_mode)
            actual_map = _fetch_actual_map(db, month_value, view_mode, scope_mode)
        else:
            settings_map = _fetch_budget_settings_for_range(db, period_start_month, period_end_month, view_mode, scope_mode)
            actual_map = _fetch_actual_map_for_dates(db, f"{period_start_month}-01", f"{period_end_month}-31", view_mode, scope_mode)
        full_year_settings_map = _fetch_budget_settings_for_range(db, f"{year}-01", f"{year}-12", view_mode, scope_mode)
        year_actual_map = _fetch_actual_map_for_dates(db, f"{year}-01-01", f"{period_end_month}-31", view_mode, scope_mode)

        last_month = (datetime.strptime(f"{month_value}-01", "%Y-%m-%d").date().replace(day=1) - timedelta(days=1)).strftime("%Y-%m")
        last_actual_map = _fetch_actual_map(db, last_month, view_mode, scope_mode)

        default_type = "Flexible"
        parent_rows = []
        full_child_rows = []
        child_rows_by_category = {}

        def build_editable_budget_row(category, subcategory_id, subcategory_name, row_kind):
            key = (category["id"], subcategory_id)
            setting = settings_map.get(key)
            budget_type = _normalize_budget_type(setting["budget_type"] if setting else default_type)
            budget_amount = float(setting["budget_amount"] or 0) if setting else 0.0
            rollover_amount = float(setting["rollover_amount"] or 0) if setting else 0.0
            actual = float(actual_map.get(key, 0.0))
            last_month_actual = float(last_actual_map.get(key, 0.0))
            available = budget_amount + rollover_amount
            full_year_setting = full_year_settings_map.get(key)
            full_year_budget = float(full_year_setting["budget_amount"] or 0) if full_year_setting else 0.0
            year_left = full_year_budget - float(year_actual_map.get(key, 0.0))
            progress_actual = max(0.0, actual)
            return {
                "category_id": category["id"],
                "category_name": category["name"],
                "subcategory_id": subcategory_id,
                "subcategory_name": subcategory_name,
                "budget_type": budget_type,
                "budget_amount": round(budget_amount, 2),
                "actual": round(actual, 2),
                "remaining": round(available - actual, 2),
                "progress": round(0 if available <= 0 else min(200, max(0, (progress_actual / available) * 100)), 1),
                "rollover_amount": round(rollover_amount, 2),
                "last_month_actual": round(last_month_actual, 2),
                "year_budget_left": round(year_left, 2),
                "editable": True,
                "is_rollup": False,
                "row_kind": row_kind,
            }

        for category in categories:
            real_subcategories = subcategories_by_category.get(category["id"], [])
            if not real_subcategories:
                parent_rows.append(build_editable_budget_row(category, 0, "", "category"))
                continue

            category_child_rows = []

            uncategorized_key = (category["id"], 0)
            uncategorized_has_values = (
                uncategorized_key in settings_map
                or abs(float(actual_map.get(uncategorized_key, 0.0))) >= 0.005
                or abs(float(last_actual_map.get(uncategorized_key, 0.0))) >= 0.005
            )
            if uncategorized_has_values:
                category_child_rows.append(build_editable_budget_row(category, 0, "No subcategory", "no_subcategory"))

            for subcategory in real_subcategories:
                category_child_rows.append(
                    build_editable_budget_row(category, subcategory["id"], subcategory["name"], "subcategory")
                )

            parent_budget = round(sum(row["budget_amount"] for row in category_child_rows), 2)
            parent_actual = round(sum(row["actual"] for row in category_child_rows), 2)
            parent_rollover = round(sum(row["rollover_amount"] for row in category_child_rows), 2)
            parent_last_month = round(sum(row["last_month_actual"] for row in category_child_rows), 2)
            parent_year_left = round(sum(row["year_budget_left"] for row in category_child_rows), 2)
            parent_available = parent_budget + parent_rollover
            child_types = {row["budget_type"] for row in category_child_rows}
            if len(child_types) == 1:
                parent_budget_type = next(iter(child_types))
            else:
                parent_budget_type = "Mixed"

            parent_rows.append(
                {
                    "category_id": category["id"],
                    "category_name": category["name"],
                    "subcategory_id": None,
                    "subcategory_name": "",
                    "budget_type": parent_budget_type,
                    "budget_amount": parent_budget,
                    "actual": parent_actual,
                    "remaining": round(parent_available - parent_actual, 2),
                    "progress": round(0 if parent_available <= 0 else min(200, max(0, (max(0.0, parent_actual) / parent_available) * 100)), 1),
                    "rollover_amount": parent_rollover,
                    "last_month_actual": parent_last_month,
                    "year_budget_left": parent_year_left,
                    "editable": False,
                    "is_rollup": True,
                    "row_kind": "rollup",
                }
            )
            sorted_child_rows = tuple(
                sorted(category_child_rows, key=lambda row: (row["subcategory_id"] != 0, row["subcategory_name"].lower()))
            )
            child_rows_by_category[category["id"]] = sorted_child_rows
            full_child_rows.extend(sorted_child_rows)

        groups = {"Fixed": [], "Flexible": [], "Mixed": []}
        for row in parent_rows:
            group_key = row["budget_type"] if row["budget_type"] in groups else "Flexible"
            groups[group_key].append(row)

        grouped_display_rows = {}
        for section_name, section_rows in groups.items():
            section_parent_rows = sorted(section_rows, key=lambda row: row["category_name"].lower())
            section_display_rows = []
            for parent_row in section_parent_rows:
                section_display_rows.append(
                    {
                        "parent": parent_row,
                        "children": list(child_rows_by_category.get(parent_row["category_id"], ())),
                    }
                )
            grouped_display_rows[section_name] = section_display_rows

        editable_rows = [row for row in parent_rows if row["editable"]] + full_child_rows
        budgeted_total = round(sum(row["budget_amount"] for row in editable_rows), 2)
        actual_total = round(sum(row["actual"] for row in editable_rows), 2)
        rollover_total = round(sum(row["rollover_amount"] for row in editable_rows), 2)
        available_total = budgeted_total + rollover_total
        remaining_total = round(available_total - actual_total, 2)
        progress_total = 0 if available_total <= 0 else round(min(200, max(0, (max(0.0, actual_total) / available_total) * 100)), 1)
        fixed_budget_total = round(sum(row["budget_amount"] for row in editable_rows if row["budget_type"] == "Fixed"), 2)
        flexible_left = round(sum(row["remaining"] for row in editable_rows if row["budget_type"] == "Flexible"), 2)
        total_year_budget_left = round(sum(row["year_budget_left"] for row in editable_rows), 2)

        return {
            "groups": groups,
            "display_groups": grouped_display_rows,
            "rows": parent_rows + full_child_rows,
            "summary": {
                "budgeted": budgeted_total,
                "actual": actual_total,
                "remaining": remaining_total,
                "progress": progress_total,
                "fixed_budget": fixed_budget_total,
                "flexible_left": flexible_left,
                "is_over_budget": remaining_total < 0,
                "year_budget_left": total_year_budget_left,
            },
            "last_month": last_month,
        }


    def get_period_start_for_opening(filters):
        if filters["start_date"]:
            return filters["start_date"]
        if filters["selected_month"]:
            return f"{filters['selected_month']}-01"
        return None

    def _fetch_settlement_expense_totals(db, household_id, start_date=None, end_date=None, before_date=None):
        pet_placeholders = ", ".join(["?"] * len(PET_CATEGORIES))
        where_parts = ["e.household_id = ?", "e.is_transfer = 0", "e.scope = 'shared'"]
        params = [household_id]
        if before_date:
            where_parts.append("e.date < ?")
            params.append(before_date)
        else:
            if start_date:
                where_parts.append("e.date >= ?")
                params.append(start_date)
            if end_date:
                where_parts.append("e.date <= ?")
                params.append(end_date)

        where_sql = " AND ".join(where_parts)
        row = db.execute(
            f"""
            SELECT
                COALESCE(SUM(CASE
                    WHEN COALESCE(c.name, '') NOT IN ({pet_placeholders}) AND e.paid_by = 'DK'
                    THEN -e.amount ELSE 0 END), 0) AS dk_paid_shared,
                COALESCE(SUM(CASE
                    WHEN COALESCE(c.name, '') NOT IN ({pet_placeholders}) AND e.paid_by = 'YZ'
                    THEN -e.amount ELSE 0 END), 0) AS yz_paid_shared,
                COALESCE(SUM(CASE
                    WHEN COALESCE(c.name, '') IN ({pet_placeholders}) AND e.paid_by = 'DK'
                    THEN -e.amount ELSE 0 END), 0) AS pet_paid_by_dk,
                COALESCE(SUM(CASE
                    WHEN COALESCE(c.name, '') IN ({pet_placeholders}) AND e.paid_by = 'YZ'
                    THEN -e.amount ELSE 0 END), 0) AS pet_paid_by_yz,
                COALESCE(SUM(CASE
                    WHEN COALESCE(c.name, '') NOT IN ({pet_placeholders})
                    THEN -e.amount ELSE 0 END), 0) AS total_shared,
                COALESCE(SUM(-e.amount), 0) AS total_settlement_expenses
            FROM expenses e
            LEFT JOIN categories c ON e.category_id = c.id
            WHERE {where_sql}
            """,
            tuple(PET_CATEGORIES * 5 + params),
        ).fetchone()

        dk_paid_shared = float(row["dk_paid_shared"] or 0)
        yz_paid_shared = float(row["yz_paid_shared"] or 0)
        total_shared = float(row["total_shared"] or 0)
        each_share = round(total_shared / 2, 2)
        shared_delta = round(dk_paid_shared - each_share, 2)
        pet_paid_by_dk = float(row["pet_paid_by_dk"] or 0)
        pet_paid_by_yz = float(row["pet_paid_by_yz"] or 0)
        pet_delta = round(pet_paid_by_dk, 2)

        return {
            "dk_paid_shared": round(dk_paid_shared, 2),
            "yz_paid_shared": round(yz_paid_shared, 2),
            "total_shared": round(total_shared, 2),
            "each_share": each_share,
            "shared_delta": shared_delta,
            "pet_paid_by_dk": round(pet_paid_by_dk, 2),
            "pet_paid_by_yz": round(pet_paid_by_yz, 2),
            "pet_delta": pet_delta,
            "period_net_delta": round(shared_delta + pet_delta, 2),
            "total_settlement_expenses": round(float(row["total_settlement_expenses"] or 0), 2),
        }

    def _fetch_repayment_totals(db, household_id, start_date=None, end_date=None, before_date=None):
        where_parts = ["household_id = ?"]
        params = [household_id]
        if before_date:
            where_parts.append("date < ?")
            params.append(before_date)
        else:
            if start_date:
                where_parts.append("date >= ?")
                params.append(start_date)
            if end_date:
                where_parts.append("date <= ?")
                params.append(end_date)
        where_sql = " AND ".join(where_parts)
        row = db.execute(
            f"""
            SELECT
                COALESCE(SUM(CASE WHEN from_person = 'DK' AND to_person = 'YZ' THEN amount ELSE 0 END), 0) AS repayments_dk_to_yz,
                COALESCE(SUM(CASE WHEN from_person = 'YZ' AND to_person = 'DK' THEN amount ELSE 0 END), 0) AS repayments_yz_to_dk
            FROM settlement_payments
            WHERE {where_sql}
            """,
            tuple(params),
        ).fetchone()
        dk_to_yz = round(float(row["repayments_dk_to_yz"] or 0), 2)
        yz_to_dk = round(float(row["repayments_yz_to_dk"] or 0), 2)
        return {
            "repayments_dk_to_yz": dk_to_yz,
            "repayments_yz_to_dk": yz_to_dk,
            "repayment_effect": round(dk_to_yz - yz_to_dk, 2),
        }

    def _fetch_shared_spending_by_category(db, filters, top_n=10):
        if db.backend == "postgres":
            rounded_total_sql = "ROUND(SUM(-alloc.amount)::numeric, 2)"
        else:
            rounded_total_sql = "ROUND(SUM(-alloc.amount), 2)"

        allocation_sql = _expense_allocation_rows_sql(
            f"{filters['filter_sql']} AND e.is_transfer = 0 AND e.scope = 'shared'"
        )
        rows = db.execute(
            """
            SELECT COALESCE(c.name, 'Uncategorized') AS category, {rounded_total_sql} AS total
            FROM ({allocation_sql}) alloc
            LEFT JOIN categories c ON alloc.category_id = c.id
            GROUP BY COALESCE(c.name, 'Uncategorized')
            HAVING SUM(-alloc.amount) > 0
            ORDER BY total DESC, category ASC
            """.format(allocation_sql=allocation_sql, rounded_total_sql=rounded_total_sql),
            tuple(filters["params"] + filters["params"]),
        ).fetchall()

        top_rows = rows[:top_n]
        other_total = round(sum(float(row["total"] or 0) for row in rows[top_n:]), 2)

        chart_rows = [
            {"label": row["category"], "value": round(float(row["total"] or 0), 2)}
            for row in top_rows
        ]
        if other_total > 0:
            chart_rows.append({"label": "Other", "value": other_total})
        return chart_rows

    def _resolve_analytics_month(filters):
        selected = (filters.get("selected_month") or "").strip()
        if selected:
            return selected
        if filters.get("end_date"):
            return str(filters["end_date"])[:7]
        if filters.get("start_date"):
            return str(filters["start_date"])[:7]
        return date.today().strftime("%Y-%m")

    def _month_bounds(month_value):
        month_start = datetime.strptime(month_value, "%Y-%m").date().replace(day=1)
        next_month = (month_start.replace(day=28) + timedelta(days=4)).replace(day=1)
        return month_start, next_month - timedelta(days=1)

    def _label_or_fallback(value, fallback):
        text = str(value or "").strip()
        return text or fallback

    def _safe_same_day_last_year(value):
        if value.month == 2 and value.day == 29:
            return value.replace(year=value.year - 1, day=28)
        return value.replace(year=value.year - 1)

    def _build_yoy_rows(current_rows, prior_rows):
        row_keys = set(current_rows.keys()) | set(prior_rows.keys())
        results = []
        for key in row_keys:
            current_value = round(float(current_rows.get(key, {}).get("value", 0.0)), 2)
            prior_value = round(float(prior_rows.get(key, {}).get("value", 0.0)), 2)
            if current_value <= 0 and prior_value <= 0:
                continue
            label = (
                current_rows.get(key, {}).get("label")
                or prior_rows.get(key, {}).get("label")
                or "Uncategorized"
            )
            results.append({
                "id": key,
                "label": _label_or_fallback(label, "Uncategorized"),
                "current_value": current_value,
                "prior_value": prior_value,
            })
        results.sort(key=lambda row: (-row["current_value"], -row["prior_value"], row["label"]))
        return results

    def _build_compact_comparison_rows(rows, top_n=8):
        if len(rows) <= top_n:
            return rows

        top_rows = [dict(row) for row in rows[:top_n]]
        remaining_rows = rows[top_n:]
        other_row = {
            "id": "other",
            "label": "Other",
            "current_value": round(sum(float(row.get("current_value") or 0) for row in remaining_rows), 2),
            "prior_value": round(sum(float(row.get("prior_value") or 0) for row in remaining_rows), 2),
            "children": [dict(row) for row in remaining_rows],
        }
        top_rows.append(other_row)
        return top_rows

    def _fetch_shared_category_totals_for_period(db, household_id, start_date, end_date):
        if db.backend == "postgres":
            rounded_total_sql = "ROUND(SUM(-alloc.amount)::numeric, 2)"
        else:
            rounded_total_sql = "ROUND(SUM(-alloc.amount), 2)"

        allocation_sql = _expense_allocation_rows_sql(
            "e.household_id = ? AND e.is_transfer = 0 AND e.scope = 'shared' AND e.date >= ? AND e.date <= ?"
        )

        rows = db.execute(
            """
            SELECT
                c.id AS category_id,
                COALESCE(NULLIF(TRIM(c.name), ''), 'Uncategorized') AS category,
                {rounded_total_sql} AS total
            FROM ({allocation_sql}) alloc
            LEFT JOIN categories c ON alloc.category_id = c.id
            GROUP BY c.id, COALESCE(NULLIF(TRIM(c.name), ''), 'Uncategorized')
            """.format(rounded_total_sql=rounded_total_sql, allocation_sql=allocation_sql),
            (household_id, start_date.isoformat(), end_date.isoformat(), household_id, start_date.isoformat(), end_date.isoformat()),
        ).fetchall()
        category_totals = {
            (row["category_id"] if row["category_id"] is not None else 0): {
                "id": row["category_id"],
                "label": _label_or_fallback(row["category"], "Uncategorized"),
                "value": round(float(row["total"] or 0), 2),
                "subcategories": [],
            }
            for row in rows
        }

        subcategory_rows = db.execute(
            """
            SELECT
                c.id AS category_id,
                COALESCE(NULLIF(TRIM(sc.name), ''), 'No subcategory') AS subcategory,
                {rounded_total_sql} AS total
            FROM ({allocation_sql}) alloc
            LEFT JOIN categories c ON alloc.category_id = c.id
            JOIN subcategories sc ON alloc.subcategory_id = sc.id
            GROUP BY c.id, sc.id, COALESCE(NULLIF(TRIM(sc.name), ''), 'No subcategory')
            """.format(rounded_total_sql=rounded_total_sql, allocation_sql=allocation_sql),
            (household_id, start_date.isoformat(), end_date.isoformat(), household_id, start_date.isoformat(), end_date.isoformat()),
        ).fetchall()

        for row in subcategory_rows:
            category_key = row["category_id"] if row["category_id"] is not None else 0
            if category_key not in category_totals:
                continue
            value = round(float(row["total"] or 0), 2)
            if value <= 0:
                continue
            category_totals[category_key]["subcategories"].append(
                {
                    "label": _label_or_fallback(row["subcategory"], "No subcategory"),
                    "value": value,
                }
            )

        for category in category_totals.values():
            category["subcategories"].sort(key=lambda item: (-item["value"], item["label"]))

        return category_totals

    def _build_shared_category_analytics(db, filters):
        def _month_sequence(start_date, end_date):
            months = []
            cursor = start_date.replace(day=1)
            limit = end_date.replace(day=1)
            while cursor <= limit:
                months.append(cursor.strftime("%Y-%m"))
                if cursor.month == 12:
                    cursor = cursor.replace(year=cursor.year + 1, month=1)
                else:
                    cursor = cursor.replace(month=cursor.month + 1)
            return months

        def _fetch_shared_monthly_rows_for_period(start_date, end_date):
            if db.backend == "postgres":
                month_sql = "TO_CHAR(DATE_TRUNC('month', alloc.expense_date::date), 'YYYY-MM')"
                rounded_total_sql = "ROUND(SUM(-alloc.amount)::numeric, 2)"
            else:
                month_sql = "SUBSTR(alloc.expense_date, 1, 7)"
                rounded_total_sql = "ROUND(SUM(-alloc.amount), 2)"
            allocation_sql = _expense_allocation_rows_sql(
                "e.household_id = ? AND e.is_transfer = 0 AND e.scope = 'shared' AND e.date >= ? AND e.date <= ?"
            )
            return db.execute(
                """
                SELECT
                    {month_sql} AS month,
                    c.id AS category_id,
                    COALESCE(NULLIF(TRIM(c.name), ''), 'Uncategorized') AS category,
                    COALESCE(NULLIF(TRIM(sc.name), ''), 'No subcategory') AS subcategory,
                    {rounded_total_sql} AS total
                FROM ({allocation_sql}) alloc
                LEFT JOIN categories c ON alloc.category_id = c.id
                LEFT JOIN subcategories sc ON alloc.subcategory_id = sc.id
                GROUP BY {month_sql}, c.id, COALESCE(NULLIF(TRIM(c.name), ''), 'Uncategorized'), COALESCE(NULLIF(TRIM(sc.name), ''), 'No subcategory')
                ORDER BY {month_sql} ASC
                """.format(month_sql=month_sql, rounded_total_sql=rounded_total_sql, allocation_sql=allocation_sql),
                (
                    g.household_id,
                    start_date.isoformat(),
                    end_date.isoformat(),
                    g.household_id,
                    start_date.isoformat(),
                    end_date.isoformat(),
                ),
            ).fetchall()

        def _compact_rows_with_other(rows, value_key, top_n=5):
            top_rows = rows[:top_n]
            other_value = round(sum(float(row.get(value_key) or 0) for row in rows[top_n:]), 2)
            compact_rows = [dict(row) for row in top_rows]
            if other_value > 0:
                compact_rows.append({"label": "Other", value_key: other_value})
            return compact_rows

        def _compact_trend_series(series_rows, top_n=5):
            top_rows = series_rows[:top_n]
            compact_rows = [dict(row) for row in top_rows]
            other_rows = series_rows[top_n:]
            if other_rows:
                if month_keys:
                    other_values = [
                        round(sum(float(row["values"][idx] or 0) for row in other_rows), 2)
                        for idx in range(len(month_keys))
                    ]
                else:
                    other_values = []
                other_total = round(sum(other_values), 2)
                if other_total > 0:
                    compact_rows.append({"label": "Other", "values": other_values, "total": other_total})
            return compact_rows

        analytics_month = _resolve_analytics_month(filters)
        current_start, current_end = _month_bounds(analytics_month)
        last_end = current_start - timedelta(days=1)
        last_start = last_end.replace(day=1)
        ytd_start = current_start.replace(month=1, day=1)

        pie_period_start = current_start
        pie_period_end = current_end
        pie_period_label = analytics_month
        parsed_start_date = filters.get("parsed_start_date")
        parsed_end_date = filters.get("parsed_end_date")
        if parsed_start_date and parsed_end_date:
            pie_period_start = parsed_start_date
            pie_period_end = parsed_end_date
            pie_period_label = filters["period_label"]
        month_keys = _month_sequence(pie_period_start, pie_period_end)

        current_rows = _fetch_shared_category_totals_for_period(db, g.household_id, current_start, current_end)
        last_rows = _fetch_shared_category_totals_for_period(db, g.household_id, last_start, last_end)
        ytd_rows = _fetch_shared_category_totals_for_period(db, g.household_id, ytd_start, current_end)
        pie_period_rows = _fetch_shared_category_totals_for_period(db, g.household_id, pie_period_start, pie_period_end)

        category_keys = set(current_rows.keys()) | set(last_rows.keys()) | set(ytd_rows.keys()) | set(pie_period_rows.keys())
        table_rows = []
        for key in category_keys:
            current_value = round(float(current_rows.get(key, {}).get("value", 0.0)), 2)
            last_value = round(float(last_rows.get(key, {}).get("value", 0.0)), 2)
            ytd_value = round(float(ytd_rows.get(key, {}).get("value", 0.0)), 2)
            if abs(current_value) < 0.005 and abs(last_value) < 0.005 and abs(ytd_value) < 0.005:
                continue
            label = (
                current_rows.get(key, {}).get("label")
                or last_rows.get(key, {}).get("label")
                or ytd_rows.get(key, {}).get("label")
                or pie_period_rows.get(key, {}).get("label")
                or "Uncategorized"
            )
            subcategory_totals = {}
            for period_key, period_rows in (
                ("current_month", current_rows),
                ("last_month", last_rows),
                ("year_to_date", ytd_rows),
            ):
                for subcategory in period_rows.get(key, {}).get("subcategories", []):
                    subcategory_totals.setdefault(
                        subcategory["label"],
                        {"label": subcategory["label"], "current_month": 0.0, "last_month": 0.0, "year_to_date": 0.0},
                    )[period_key] = round(float(subcategory.get("value", 0.0)), 2)

            subcategory_rows = [
                subcategory
                for subcategory in sorted(
                    subcategory_totals.values(),
                    key=lambda item: (-item["current_month"], -item["year_to_date"], item["label"]),
                )
                if abs(subcategory["current_month"]) >= 0.005
                or abs(subcategory["last_month"]) >= 0.005
                or abs(subcategory["year_to_date"]) >= 0.005
            ]

            table_rows.append(
                {
                    "id": key,
                    "label": label,
                    "current_month": current_value,
                    "last_month": last_value,
                    "year_to_date": ytd_value,
                    "subcategories": subcategory_rows,
                }
            )

        table_rows.sort(key=lambda row: (-row["current_month"], -row["year_to_date"], row["label"]))
        positive_current_rows = [
            row for row in sorted(table_rows, key=lambda row: (-row["current_month"], row["label"]))
            if row["current_month"] > 0
        ]
        positive_pie_period_rows = [
            row for row in sorted(pie_period_rows.values(), key=lambda row: (-row["value"], row["label"]))
            if row["value"] > 0
        ]
        positive_ytd_rows = [
            row for row in sorted(table_rows, key=lambda row: (-row["year_to_date"], row["label"]))
            if row["year_to_date"] > 0
        ]
        visible_category_options = [
            {
                "id": str(row["id"]) if row["id"] is not None else "0",
                "label": row["label"],
                "value": round(float(row["value"] or 0), 2),
            }
            for row in positive_pie_period_rows
        ]
        period_total = round(sum(float(row["value"] or 0) for row in positive_pie_period_rows), 2)
        months_count = max(len(month_keys), 1)
        period_average_month = round(period_total / months_count, 2)

        def build_pie_rows(rows, value_key):
            def build_subcategory_breakdown(subcategories, max_rows=5):
                if not subcategories:
                    return []
                valued_rows = []
                for item in subcategories:
                    if "value" in item:
                        value = round(float(item.get("value") or 0), 2)
                    else:
                        value = round(float(item.get(value_key) or 0), 2)
                    if value > 0:
                        valued_rows.append({"label": item["label"], "value": value})
                if not valued_rows:
                    return []
                limited = valued_rows[:max_rows]
                remaining_total = round(sum(item["value"] for item in valued_rows[max_rows:]), 2)
                result = [
                    {"label": item["label"], "value": round(item["value"], 2)}
                    for item in limited
                ]
                if remaining_total > 0:
                    result.append({"label": "Other subcategories", "value": remaining_total})
                return result

            top_rows = rows[:5]
            other_total = round(sum(row[value_key] for row in rows[5:]), 2)
            pie_rows = [
                {
                    "label": row["label"],
                    "value": round(row[value_key], 2),
                    "subcategories": build_subcategory_breakdown(row.get("subcategories") or []),
                }
                for row in top_rows
            ]
            if other_total > 0:
                other_rows = rows[5:]
                other_breakdown = [
                    {"label": row["label"], "value": round(row[value_key], 2)}
                    for row in other_rows[:5]
                    if row[value_key] > 0
                ]
                remaining_other_total = round(sum(row[value_key] for row in other_rows[5:]), 2)
                if remaining_other_total > 0:
                    other_breakdown.append({"label": "Other categories", "value": remaining_other_total})
                pie_rows.append({"label": "Other", "value": other_total})
                pie_rows[-1]["included_categories"] = other_breakdown
            return pie_rows

        mix_category_breakdown = {}
        for row in positive_pie_period_rows:
            category_id = str(row.get("id") if row.get("id") is not None else "0")
            subcategory_rows = row.get("subcategories") or []
            compact_subcategories = _compact_rows_with_other(
                [{"label": item["label"], "value": round(float(item.get("value") or 0), 2)} for item in subcategory_rows if float(item.get("value") or 0) > 0],
                "value",
                top_n=6,
            )
            table_source = next((item for item in table_rows if str(item.get("id")) == category_id), {})
            mix_category_breakdown[category_id] = {
                "category_label": row["label"],
                "total": round(float(row.get("value") or 0), 2),
                "pie_rows": compact_subcategories,
                "table_rows": table_source.get("subcategories", []),
            }

        monthly_rows = _fetch_shared_monthly_rows_for_period(pie_period_start, pie_period_end)
        monthly_category_matrix = {}
        monthly_subcategory_matrix = {}
        category_labels = {}
        for item in monthly_rows:
            month_key = item["month"]
            category_key = str(item["category_id"] if item["category_id"] is not None else "0")
            category_label = _label_or_fallback(item["category"], "Uncategorized")
            subcategory_label = _label_or_fallback(item["subcategory"], "No subcategory")
            value = round(float(item["total"] or 0), 2)
            if value <= 0:
                continue
            category_labels[category_key] = category_label
            monthly_category_matrix.setdefault(category_key, {})
            monthly_category_matrix[category_key][month_key] = round(
                float(monthly_category_matrix[category_key].get(month_key, 0.0)) + value, 2
            )
            monthly_subcategory_matrix.setdefault(category_key, {})
            monthly_subcategory_matrix[category_key].setdefault(subcategory_label, {})
            monthly_subcategory_matrix[category_key][subcategory_label][month_key] = round(
                float(monthly_subcategory_matrix[category_key][subcategory_label].get(month_key, 0.0)) + value, 2
            )

        trend_category_rows = []
        for category_key, month_values in monthly_category_matrix.items():
            values = [round(float(month_values.get(month, 0.0)), 2) for month in month_keys]
            total = round(sum(values), 2)
            if total <= 0:
                continue
            trend_category_rows.append({
                "id": category_key,
                "label": category_labels.get(category_key, "Uncategorized"),
                "values": values,
                "total": total,
            })
        trend_category_rows.sort(key=lambda row: (-row["total"], row["label"]))
        trend_all_series = _compact_trend_series(trend_category_rows, top_n=5)
        trend_total_series = [
            round(sum(float(row["values"][idx] or 0) for row in trend_all_series), 2)
            for idx in range(len(month_keys))
        ]

        trend_category_breakdown = {}
        for category_key, subcategory_map in monthly_subcategory_matrix.items():
            series_rows = []
            for subcategory_label, month_values in subcategory_map.items():
                values = [round(float(month_values.get(month, 0.0)), 2) for month in month_keys]
                total = round(sum(values), 2)
                if total <= 0:
                    continue
                series_rows.append({"label": subcategory_label, "values": values, "total": total})
            series_rows.sort(key=lambda row: (-row["total"], row["label"]))
            compact_rows = _compact_trend_series(series_rows, top_n=6)
            trend_category_breakdown[category_key] = {
                "category_label": category_labels.get(category_key, "Uncategorized"),
                "series": compact_rows,
                "total_series": [
                    round(sum(float(row["values"][idx] or 0) for row in compact_rows), 2)
                    for idx in range(len(month_keys))
                ],
            }

        yoy_period_current_start = pie_period_start
        yoy_period_current_end = pie_period_end
        yoy_period_prior_start = _safe_same_day_last_year(yoy_period_current_start)
        yoy_period_prior_end = _safe_same_day_last_year(yoy_period_current_end)

        yoy_ytd_current_start = current_end.replace(month=1, day=1)
        yoy_ytd_current_end = current_end
        yoy_ytd_prior_start = _safe_same_day_last_year(yoy_ytd_current_start)
        yoy_ytd_prior_end = _safe_same_day_last_year(yoy_ytd_current_end)

        yoy_period_current_rows = _fetch_shared_category_totals_for_period(db, g.household_id, yoy_period_current_start, yoy_period_current_end)
        yoy_period_prior_rows = _fetch_shared_category_totals_for_period(db, g.household_id, yoy_period_prior_start, yoy_period_prior_end)
        yoy_ytd_current_rows = _fetch_shared_category_totals_for_period(db, g.household_id, yoy_ytd_current_start, yoy_ytd_current_end)
        yoy_ytd_prior_rows = _fetch_shared_category_totals_for_period(db, g.household_id, yoy_ytd_prior_start, yoy_ytd_prior_end)

        yoy_category_period = _build_compact_comparison_rows(_build_yoy_rows(yoy_period_current_rows, yoy_period_prior_rows))
        yoy_category_ytd = _build_compact_comparison_rows(_build_yoy_rows(yoy_ytd_current_rows, yoy_ytd_prior_rows))

        def build_yoy_subcategory_rows(current_rows, prior_rows):
            result = {}
            for key in set(current_rows.keys()) | set(prior_rows.keys()):
                label = (
                    current_rows.get(key, {}).get("label")
                    or prior_rows.get(key, {}).get("label")
                    or "Uncategorized"
                )
                current_subs = {
                    item["label"]: round(float(item.get("value") or 0), 2)
                    for item in current_rows.get(key, {}).get("subcategories", [])
                }
                prior_subs = {
                    item["label"]: round(float(item.get("value") or 0), 2)
                    for item in prior_rows.get(key, {}).get("subcategories", [])
                }
                sub_rows = []
                for sub_label in set(current_subs.keys()) | set(prior_subs.keys()):
                    current_value = current_subs.get(sub_label, 0.0)
                    prior_value = prior_subs.get(sub_label, 0.0)
                    if current_value <= 0 and prior_value <= 0:
                        continue
                    sub_rows.append({
                        "label": _label_or_fallback(sub_label, "No subcategory"),
                        "current_value": current_value,
                        "prior_value": prior_value,
                    })
                sub_rows.sort(key=lambda row: (-row["current_value"], -row["prior_value"], row["label"]))
                result[str(key)] = {
                    "category_label": _label_or_fallback(label, "Uncategorized"),
                    "rows": sub_rows,
                }
            return result

        return {
            "month": analytics_month,
            "period_label": pie_period_label,
            "ytd_label": f"year-to-date through {analytics_month}",
            "summary": {
                "period_total": period_total,
                "avg_month": period_average_month,
                "months_count": months_count,
            },
            "category_options": visible_category_options,
            "pie_period": build_pie_rows(positive_pie_period_rows, "value"),
            "pie_ytd": build_pie_rows(positive_ytd_rows, "year_to_date"),
            "mix_by_category": mix_category_breakdown,
            "trend": {
                "months": month_keys,
                "all_categories": {
                    "series": trend_all_series,
                    "total_series": trend_total_series,
                },
                "by_category": trend_category_breakdown,
            },
            "table": table_rows,
            "yoy": {
                "period": {
                    "current_label": f"{yoy_period_current_start.isoformat()} to {yoy_period_current_end.isoformat()}",
                    "prior_label": f"{yoy_period_prior_start.isoformat()} to {yoy_period_prior_end.isoformat()}",
                    "categories": yoy_category_period,
                    "subcategories": build_yoy_subcategory_rows(yoy_period_current_rows, yoy_period_prior_rows),
                },
                "ytd": {
                    "current_label": f"{yoy_ytd_current_start.year} YTD through {yoy_ytd_current_end.isoformat()}",
                    "prior_label": f"{yoy_ytd_prior_start.year} YTD through {yoy_ytd_prior_end.isoformat()}",
                    "categories": yoy_category_ytd,
                    "subcategories": build_yoy_subcategory_rows(yoy_ytd_current_rows, yoy_ytd_prior_rows),
                },
            },
        }

    def calculate_settlement_ledger(db, household_id, filters):
        period = _fetch_settlement_expense_totals(
            db, household_id, start_date=filters["start_date"], end_date=filters["end_date"]
        ) if (filters["start_date"] or filters["end_date"]) else _fetch_settlement_expense_totals(
            db, household_id, start_date=None, end_date=None
        )

        if filters["selected_month"] and not filters["start_date"] and not filters["end_date"]:
            month_prefix = f"{filters['selected_month']}%"
            period = _fetch_settlement_expense_totals_for_month(db, household_id, month_prefix)
            repayments_period = _fetch_repayments_for_month(db, household_id, month_prefix)
        else:
            repayments_period = _fetch_repayment_totals(db, household_id, start_date=filters["start_date"], end_date=filters["end_date"])

        opening_cutoff = get_period_start_for_opening(filters)
        if opening_cutoff:
            opening_expenses = _fetch_settlement_expense_totals(db, household_id, before_date=opening_cutoff)
            opening_repayments = _fetch_repayment_totals(db, household_id, before_date=opening_cutoff)
            opening_balance = round(opening_expenses["period_net_delta"] + opening_repayments["repayment_effect"], 2)
        else:
            opening_balance = 0.0

        closing_balance = round(opening_balance + period["period_net_delta"] + repayments_period["repayment_effect"], 2)
        period.update(repayments_period)
        period.update({
            "opening_balance": opening_balance,
            "closing_balance": closing_balance,
            "dk_owes_now": round(max(0, -closing_balance), 2),
            "yz_owes_now": round(max(0, closing_balance), 2),
        })
        return period

    def _fetch_settlement_expense_totals_for_month(db, household_id, month_prefix):
        return _fetch_settlement_expense_totals_like_month(db, household_id, month_prefix)

    def _fetch_settlement_expense_totals_like_month(db, household_id, month_prefix):
        pet_placeholders = ", ".join(["?"] * len(PET_CATEGORIES))
        row = db.execute(
            f"""
            SELECT
                COALESCE(SUM(CASE WHEN COALESCE(c.name, '') NOT IN ({pet_placeholders}) AND e.paid_by='DK' THEN -e.amount ELSE 0 END), 0) AS dk_paid_shared,
                COALESCE(SUM(CASE WHEN COALESCE(c.name, '') NOT IN ({pet_placeholders}) AND e.paid_by='YZ' THEN -e.amount ELSE 0 END), 0) AS yz_paid_shared,
                COALESCE(SUM(CASE WHEN COALESCE(c.name, '') IN ({pet_placeholders}) AND e.paid_by='DK' THEN -e.amount ELSE 0 END), 0) AS pet_paid_by_dk,
                COALESCE(SUM(CASE WHEN COALESCE(c.name, '') IN ({pet_placeholders}) AND e.paid_by='YZ' THEN -e.amount ELSE 0 END), 0) AS pet_paid_by_yz,
                COALESCE(SUM(CASE WHEN COALESCE(c.name, '') NOT IN ({pet_placeholders}) THEN -e.amount ELSE 0 END), 0) AS total_shared,
                COALESCE(SUM(-e.amount), 0) AS total_settlement_expenses
            FROM expenses e
            LEFT JOIN categories c ON e.category_id = c.id
            WHERE e.household_id = ? AND e.is_transfer = 0 AND e.scope = 'shared' AND e.date LIKE ?
            """,
            tuple(PET_CATEGORIES * 5 + [household_id, month_prefix]),
        ).fetchone()
        dk_paid_shared = float(row["dk_paid_shared"] or 0)
        yz_paid_shared = float(row["yz_paid_shared"] or 0)
        total_shared = float(row["total_shared"] or 0)
        each_share = round(total_shared / 2, 2)
        shared_delta = round(dk_paid_shared - each_share, 2)
        pet_delta = round(float(row["pet_paid_by_dk"] or 0), 2)
        return {
            "dk_paid_shared": round(dk_paid_shared, 2),
            "yz_paid_shared": round(yz_paid_shared, 2),
            "total_shared": round(total_shared, 2),
            "each_share": each_share,
            "shared_delta": shared_delta,
            "pet_paid_by_dk": round(float(row["pet_paid_by_dk"] or 0), 2),
            "pet_paid_by_yz": round(float(row["pet_paid_by_yz"] or 0), 2),
            "pet_delta": pet_delta,
            "period_net_delta": round(shared_delta + pet_delta, 2),
            "total_settlement_expenses": round(float(row["total_settlement_expenses"] or 0), 2),
        }

    def _fetch_repayments_for_month(db, household_id, month_prefix):
        row = db.execute(
            """
            SELECT
                COALESCE(SUM(CASE WHEN from_person='DK' AND to_person='YZ' THEN amount ELSE 0 END), 0) AS repayments_dk_to_yz,
                COALESCE(SUM(CASE WHEN from_person='YZ' AND to_person='DK' THEN amount ELSE 0 END), 0) AS repayments_yz_to_dk
            FROM settlement_payments
            WHERE household_id = ? AND date LIKE ?
            """,
            (household_id, month_prefix),
        ).fetchone()
        dk_to_yz = round(float(row["repayments_dk_to_yz"] or 0), 2)
        yz_to_dk = round(float(row["repayments_yz_to_dk"] or 0), 2)
        return {"repayments_dk_to_yz": dk_to_yz, "repayments_yz_to_dk": yz_to_dk, "repayment_effect": round(dk_to_yz - yz_to_dk, 2)}

    def build_monthly_breakdown(db, household_id, filters, opening_balance):
        month_rows = db.execute(
            """
            SELECT DISTINCT SUBSTR(date, 1, 7) AS month
            FROM expenses
            WHERE household_id = ?
              AND is_transfer = 0
              AND scope = 'shared'
              AND date >= ? AND date <= ?
            ORDER BY month ASC
            """,
            (household_id, filters["start_date"], filters["end_date"]),
        ).fetchall() if (filters["start_date"] and filters["end_date"]) else db.execute(
            """
            SELECT DISTINCT SUBSTR(date, 1, 7) AS month
            FROM expenses
            WHERE household_id = ?
              AND is_transfer = 0
              AND scope = 'shared'
              AND date LIKE ?
            ORDER BY month ASC
            """,
            (household_id, f"{filters['selected_month']}%"),
        ).fetchall() if filters["selected_month"] else []

        running = opening_balance
        rows = []
        totals = {"total_expenses": 0.0, "dk_owes": 0.0, "yz_owes": 0.0, "repayments_dk_to_yz": 0.0, "repayments_yz_to_dk": 0.0, "net_delta": 0.0}
        for m in month_rows:
            month = m["month"]
            expense = _fetch_settlement_expense_totals_like_month(db, household_id, f"{month}%")
            repayments = _fetch_repayments_for_month(db, household_id, f"{month}%")
            month_net_delta = expense["period_net_delta"]
            running = round(running + month_net_delta + repayments["repayment_effect"], 2)
            dk_owes = round(abs(month_net_delta) if month_net_delta < 0 else 0, 2)
            yz_owes = round(month_net_delta if month_net_delta > 0 else 0, 2)
            row = {
                "month": month,
                "total_expenses": expense["total_settlement_expenses"],
                "dk_owes": dk_owes,
                "yz_owes": yz_owes,
                "dk_paid_shared": expense["dk_paid_shared"],
                "yz_paid_shared": expense["yz_paid_shared"],
                "each_share": expense["each_share"],
                "repayments_dk_to_yz": repayments["repayments_dk_to_yz"],
                "repayments_yz_to_dk": repayments["repayments_yz_to_dk"],
                "net_delta": month_net_delta,
                "running_balance": running,
            }
            rows.append(row)
            totals["total_expenses"] += row["total_expenses"]
            totals["dk_owes"] += row["dk_owes"]
            totals["yz_owes"] += row["yz_owes"]
            totals["repayments_dk_to_yz"] += row["repayments_dk_to_yz"]
            totals["repayments_yz_to_dk"] += row["repayments_yz_to_dk"]
            totals["net_delta"] += row["net_delta"]

        return rows, {k: round(v, 2) for k, v in totals.items()}

    def ensure_user_household(user_id, db=None):
        db = db or get_db()
        membership = db.execute(
            """
            SELECT hm.household_id, hm.role
            FROM household_members hm
            WHERE hm.user_id = ?
            ORDER BY hm.id ASC
            LIMIT 1
            """,
            (user_id,),
        ).fetchone()
        if membership is not None:
            db.execute("UPDATE expenses SET household_id = ? WHERE user_id = ? AND household_id IS NULL", (membership["household_id"], user_id))
            return membership["household_id"], membership["role"]

        household_name = f"{user_id}-household"
        db.execute("INSERT INTO households (name) VALUES (?)", (household_name,))
        household_id = db.last_insert_id()
        db.insert_ignore(
            "household_members",
            ["household_id", "user_id", "role"],
            [household_id, user_id, "owner"],
            ["household_id", "user_id"],
        )
        db.execute("UPDATE expenses SET household_id = ? WHERE user_id = ? AND household_id IS NULL", (household_id, user_id))
        return household_id, "owner"

    def get_user_household(user_id, db=None):
        db = db or get_db()
        household_id, role = ensure_user_household(user_id, db)
        return {"household_id": household_id, "role": role}

    def log_audit(action, expense_id=None, details=None, user_id=None, db=None):
        actor_id = user_id or (g.user["id"] if getattr(g, "user", None) else None)
        if actor_id is None:
            return
        db = db or get_db()
        payload = json.dumps(details or {})
        has_expense_id_column = db.has_column("audit_logs", "expense_id")
        if has_expense_id_column:
            db.execute(
                "INSERT INTO audit_logs (user_id, action, expense_id, details) VALUES (?, ?, ?, ?)",
                (actor_id, action, expense_id, payload),
            )
            return
        db.execute(
            """
            INSERT INTO audit_logs (household_id, user_id, action, entity, entity_id, meta_json)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (g.household_id, actor_id, action, "expense" if expense_id is not None else None, expense_id, payload),
        )

    def get_household_expense(expense_id):
        return get_db().execute(
            "SELECT * FROM expenses WHERE id = ? AND household_id = ?",
            (expense_id, g.household_id),
        ).fetchone()

    def render_db_init_error_response():
        return "Database initialization failed. Check the server logs.", 500

    @app.before_request
    def load_logged_in_user():
        if app.config.get("DB_INIT_ERROR"):
            return render_db_init_error_response()

        user_id = session.get("user_id")
        g.household_id = None
        g.household_role = None
        g.user = None
        if user_id is None or request.endpoint == "static":
            return
        g.user = auth.active_user(get_db())
        if g.user is None:
            session.clear()
            if request.endpoint not in {"login", "logout"}:
                flash("Your session ended. Please sign in again.")
            return
        household = get_user_household(g.user["id"])
        g.household_id = household["household_id"]
        g.household_role = household["role"]

    def resolve_learned_category(user_id, key_type, pattern, available_categories, db):
        if not app.config.get("ENABLE_LEARNING_RULES", True):
            return ""
        if not pattern:
            return ""

        rule = db.execute(
            """
            SELECT cr.id, COALESCE(cr.category, c.name) as category_name
            FROM category_rules cr
            LEFT JOIN categories c ON c.id = cr.category_id
            WHERE cr.user_id = ? AND cr.key_type = ? AND cr.pattern = ? AND COALESCE(cr.enabled, cr.is_enabled, 1) = 1
            ORDER BY cr.priority ASC, cr.hits DESC, cr.id DESC
            LIMIT 1
            """,
            (user_id, key_type, pattern),
        ).fetchone()

        if rule is None:
            rule = db.execute(
                """
                SELECT cr.id, COALESCE(cr.category, c.name) as category_name
                FROM category_rules cr
                LEFT JOIN categories c ON c.id = cr.category_id
                WHERE cr.user_id = ? AND cr.key_type = ? AND ? LIKE cr.pattern || '%' AND COALESCE(cr.enabled, cr.is_enabled, 1) = 1
                ORDER BY LENGTH(cr.pattern) DESC, cr.priority ASC, cr.hits DESC
                LIMIT 1
                """,
                (user_id, key_type, pattern),
            ).fetchone()

        if rule is None:
            return ""

        category = pick_existing_category(rule["category_name"], available_categories)
        if not category:
            return ""

        db.execute(
            "UPDATE category_rules SET hits = hits + 1, last_used_at = CURRENT_TIMESTAMP WHERE id = ?",
            (rule["id"],),
        )
        db.commit()
        return category

    def categorize_transaction(user_id, description, vendor, raw_category, available_categories, db):
        transfer_hint = raw_category or infer_category(description, "", available_categories)
        if is_transfer_transaction(description, transfer_hint):
            transfer_category = pick_existing_category("Credit Card Payments", available_categories, "Transfers")
            return {"category": transfer_category, "confidence": 100, "source": "transfer"}

        vendor_pattern = extract_pattern(vendor or derive_vendor(description), max_words=4)
        learned_vendor = resolve_learned_category(user_id, "vendor", vendor_pattern, available_categories, db)
        if learned_vendor:
            return {"category": learned_vendor, "confidence": 95, "source": "learned_vendor"}

        desc_pattern = extract_pattern(description)
        learned_description = resolve_learned_category(user_id, "description", desc_pattern, available_categories, db)
        if learned_description:
            return {"category": learned_description, "confidence": 90, "source": "learned_description"}

        keyword_vendor = infer_category(vendor or "", raw_category, available_categories)
        if keyword_vendor:
            return {"category": keyword_vendor, "confidence": 75, "source": "keyword_vendor"}

        keyword_description = infer_category(description, raw_category, available_categories)
        if keyword_description:
            return {"category": keyword_description, "confidence": 65, "source": "keyword_description"}

        if app.config.get("ENABLE_AI_CATEGORIZATION", False):
            ai_category = ai_categorize_stub(description, vendor or "")
            if ai_category:
                return {"category": ai_category, "confidence": 25, "source": "unknown"}

        return {"category": "", "confidence": 25, "source": "unknown"}

    def suggest_import_category(row, available_names, db):
        suggestion = categorize_transaction(
            g.user["id"], row.get("description", ""), row.get("vendor", ""),
            row.get("csv_category_name", ""), available_names, db,
        )
        row["auto_category"] = suggestion["category"]
        row["suggested_source"] = suggestion["source"]
        row["confidence"] = suggestion["confidence"]
        row["confidence_label"] = confidence_label(suggestion["confidence"])

    def update_preview_vendor(row, vendor, db):
        vendor = vendor.strip() or derive_vendor(row.get("description", ""))
        if vendor == row.get("vendor"):
            return
        row["vendor"] = vendor
        row["vendor_key"] = normalize_text(vendor)
        row["vendor_rule_key"] = extract_pattern(vendor, max_words=4)
        # Statement categories (including unknown ones) require explicit mapping.
        if row.get("csv_category_name"):
            return
        categories = db.execute("SELECT name FROM categories WHERE user_id = ?", (g.user["id"],)).fetchall()
        suggest_import_category(row, [c["name"] for c in categories], db)
        if row.get("override_category") or row.get("mapped_category_id") or row.get("category_id"):
            return
        row["category"] = row["category_name"] = row["auto_category"]
        if not row.get("override_subcategory") and not row.get("csv_subcategory_name"):
            row["subcategory"] = suggest_preview_subcategory(row, build_preview_subcategory_suggestions(db, g.user["id"]))

    def learn_rule(user_id, description, vendor, category_id, source):
        if not app.config.get("ENABLE_LEARNING_RULES", True):
            return
        db = get_db()
        category = db.execute(
            "SELECT name FROM categories WHERE id = ? AND user_id = ?",
            (category_id, user_id),
        ).fetchone()
        if category is None:
            return
        if is_transfer_transaction(description, category["name"]):
            return

        vendor_pattern = extract_pattern(vendor or "", max_words=4)
        description_pattern = extract_pattern(description)

        key_type = "vendor" if vendor_pattern else "description"
        pattern = vendor_pattern if vendor_pattern else description_pattern
        if not pattern or pattern in LEARNING_STOPLIST or len(pattern) < 3:
            return

        has_category_id = db.has_column("category_rules", "category_id")
        has_is_enabled = db.has_column("category_rules", "is_enabled")

        existing = db.execute(
            "SELECT id FROM category_rules WHERE user_id = ? AND key_type = ? AND pattern = ?",
            (user_id, key_type, pattern),
        ).fetchone()
        if existing:
            set_parts = ["category = ?", "source = ?", "enabled = 1"]
            params = [category["name"], source]
            if has_category_id:
                set_parts.append("category_id = ?")
                params.append(category_id)
            if has_is_enabled:
                set_parts.append("is_enabled = 1")
            params.append(existing["id"])
            db.execute(f"UPDATE category_rules SET {', '.join(set_parts)} WHERE id = ?", params)
        else:
            columns = ["user_id", "key_type", "pattern", "category", "source", "enabled"]
            values = [user_id, key_type, pattern, category["name"], source, 1]
            if has_category_id:
                columns.append("category_id")
                values.append(category_id)
            if has_is_enabled:
                columns.append("is_enabled")
                values.append(1)
            placeholders = ", ".join(["?"] * len(values))
            db.execute(
                f"INSERT INTO category_rules ({', '.join(columns)}) VALUES ({placeholders})",
                values,
            )
        db.commit()

    def ensure_default_categories(user_id):
        db = get_db()
        category_count = db.execute(
            "SELECT COUNT(*) AS c FROM categories WHERE user_id = ?",
            (user_id,),
        ).fetchone()["c"]

        if category_count == 0:
            for category in DEFAULT_CATEGORIES:
                db.insert_ignore("categories", ["user_id", "name"], [user_id, category], ["user_id", "name"])

        db.execute(
            """
            UPDATE expenses
            SET is_personal = CASE WHEN category_id = (SELECT id FROM categories WHERE user_id = ? AND name = 'Personal') THEN 1 ELSE 0 END,
                is_transfer = CASE WHEN category_id IN (
                    SELECT id FROM categories WHERE user_id = ? AND name IN ('Transfers', 'Credit Card Payments')
                ) THEN 1 ELSE 0 END
            WHERE user_id = ?
            """,
            (user_id, user_id, user_id),
        )

    @app.route("/")
    def index():
        if g.user:
            return redirect(url_for("dashboard"))
        return redirect(url_for("login"))

    @app.cli.command("create-user")
    @click.argument("username")
    def create_user(username):
        """Provision an account locally without accepting a password on the command line."""
        username = username.strip()
        if not username:
            raise click.ClickException("Username is required.")
        password = auth.prompt_password()
        db = get_db()
        try:
            db.execute(
                "INSERT INTO users (username, password_hash) VALUES (?, ?)",
                (username, generate_password_hash(password)),
            )
        except DB_INTEGRITY_ERRORS:
            db.rollback()
            raise click.ClickException("User already exists.") from None
        user_id = db.last_insert_id()
        ensure_user_household(user_id, db)
        ensure_default_categories(user_id)
        db.commit()
        click.echo("Account created.")

    @app.cli.command("reset-password")
    @click.argument("username")
    def reset_password(username):
        """Recover a local account and revoke every existing session."""
        db = get_db()
        user = db.execute("SELECT id FROM users WHERE username = ?", (username.strip(),)).fetchone()
        if not user:
            raise click.ClickException("Account not found.")
        password = auth.prompt_password()
        auth.reset_account_limit(db, username.strip())
        auth.replace_password(db, user["id"], password)
        click.echo("Password reset. All sessions for this account have ended.")

    def too_many_attempts(template, retry):
        flash(f"Too many attempts. Try again in {math.ceil(retry / 60)} minute(s).")
        return render_template(template), 429, {"Retry-After": str(retry)}

    @app.route("/login", methods=("GET", "POST"))
    def login():
        if request.method == "POST":
            db = get_db()
            user, retry = auth.verify_credentials(
                db, request.form.get("username", "").strip(), request.form.get("password", "")
            )
            if retry:
                return too_many_attempts("login.html", retry)
            if user is not None:
                ensure_default_categories(user["id"])
                auth.start_session(db, user["id"])
                return redirect(url_for("dashboard"))
            flash("Incorrect username or password.")
        return render_template("login.html")

    @app.route("/account/password", methods=("GET", "POST"))
    @login_required
    def change_password():
        if request.method == "POST":
            db = get_db()
            current = request.form.get("current_password", "")
            new = request.form.get("new_password", "")
            user, retry = auth.verify_credentials(db, g.user["username"], current)
            if retry:
                return too_many_attempts("change_password.html", retry)
            if user is None or user["id"] != g.user["id"]:
                flash("Current password is incorrect.")
            elif new != request.form.get("confirm_password", ""):
                flash("New passwords do not match.")
            elif new == current:
                flash("Choose a different password.")
            elif error := auth.password_error(new):
                flash(error)
            else:
                auth.replace_password(db, user["id"], new)
                session.clear()
                flash("Password changed. Sign in again on each device.")
                return redirect(url_for("login"))
            db.rollback()
        return render_template("change_password.html")

    @app.post("/logout")
    def logout():
        if session.get("sid"):
            db = get_db()
            auth.revoke_current(db)
            db.commit()
        session.clear()
        return redirect(url_for("login"))

    def invite_token(user_id, code):
        # Bind codes to an immutable account ID. Legacy plaintext codes never match.
        return "v2:" + hashlib.sha256(f"{user_id}:{code}".encode()).hexdigest()

    @app.route("/household", methods=("GET", "POST"))
    @login_required
    def household_settings():
        db = get_db()
        invite_code = None
        now = datetime.now(timezone.utc)
        if request.method == "POST":
            if g.household_role != "owner":
                flash("Only household owners can manage invitations.")
                return redirect(url_for("household_settings"))
            if "revoke" in request.form:
                db.execute(
                    "UPDATE household_invites SET status = 'revoked' "
                    "WHERE id = ? AND household_id = ? AND status = 'pending'",
                    (request.form.get("revoke", type=int), g.household_id),
                )
                db.commit()
                return redirect(url_for("household_settings"))

            username = request.form.get("invite_username", "").strip()
            recipient = db.execute("SELECT id FROM users WHERE username = ?", (username,)).fetchone()
            if not recipient or request.form.get("confirm_share") != "1":
                flash("Enter an existing username and confirm sharing household history.")
                return redirect(url_for("household_settings"))
            if recipient["id"] == g.user["id"]:
                flash("You cannot invite yourself.")
                return redirect(url_for("household_settings"))
            if db.execute(
                "SELECT 1 FROM household_members WHERE household_id = ? AND user_id = ?",
                (g.household_id, recipient["id"]),
            ).fetchone():
                flash("That user is already in your household.")
                return redirect(url_for("household_settings"))

            invite_code = secrets.token_hex(16)
            digest = invite_token(recipient["id"], invite_code)
            # Older schemas require a unique non-null code. Never store the raw code.
            db.execute(
                """INSERT INTO household_invites
                   (household_id, created_by_user_id, email, code, token, status, expires_at)
                   VALUES (?, ?, ?, ?, ?, 'pending', ?)""",
                (g.household_id, g.user["id"], username, digest, digest,
                 (now + timedelta(hours=24)).isoformat()),
            )
            db.commit()

        members = db.execute(
            """SELECT u.username, hm.role FROM household_members hm
               JOIN users u ON u.id = hm.user_id
               WHERE hm.household_id = ? ORDER BY hm.id ASC""",
            (g.household_id,),
        ).fetchall()
        invites = []
        if g.household_role == "owner":
            invites = db.execute(
                """SELECT id, email AS username FROM household_invites
                   WHERE household_id = ? AND status = 'pending'
                     AND substr(token, 1, 3) = 'v2:' AND expires_at > ? ORDER BY id DESC""",
                (g.household_id, now.isoformat()),
            ).fetchall()
        return render_template("household.html", members=members, invites=invites,
                               invite_code=invite_code, role=g.household_role)

    def accept_household_invite(db, code):
        invalid = "This invitation is invalid, expired, already used or for another account."
        if not re.fullmatch(r"[0-9a-f]{32}", code):
            return invalid
        uid, current = g.user["id"], g.household_id
        digest = invite_token(uid, code)
        invite = db.execute(
            "SELECT id, household_id FROM household_invites WHERE token = ? AND status = 'pending'",
            (digest,),
        ).fetchone()
        if not invite or invite["household_id"] == current:
            return invalid
        target = invite["household_id"]
        # Serialize competing joins in a consistent order, including reciprocal invitations.
        if db.backend == "postgres":
            db.execute("SELECT id FROM households WHERE id IN (?, ?) ORDER BY id FOR UPDATE",
                       (current, target)).fetchall()

        claimed = db.execute(
            """UPDATE household_invites SET status = 'accepted'
               WHERE id = ? AND token = ? AND status = 'pending' AND expires_at > ?
                 AND EXISTS (SELECT 1 FROM household_members hm
                             WHERE hm.household_id = household_invites.household_id
                               AND hm.user_id = household_invites.created_by_user_id
                               AND hm.role = 'owner')""",
            (invite["id"], digest, datetime.now(timezone.utc).isoformat()),
        )
        if claimed.rowcount != 1:
            return invalid

        # Only an empty, single-person household can be left. Never transfer records.
        changed = db.execute(
            """UPDATE household_members SET household_id = ?, role = 'member'
               WHERE user_id = ? AND household_id = ? AND role = 'owner'
                 AND NOT EXISTS (SELECT 1 FROM household_members WHERE household_id = ? AND user_id <> ?)
                 AND NOT EXISTS (SELECT 1 FROM household_members WHERE user_id = ? AND household_id <> ?)
                 AND NOT EXISTS (SELECT 1 FROM expenses WHERE household_id = ? OR user_id = ?)
                 AND NOT EXISTS (SELECT 1 FROM monthly_budgets WHERE household_id = ?)
                 AND NOT EXISTS (SELECT 1 FROM settlement_payments WHERE household_id = ?)
                 AND NOT EXISTS (SELECT 1 FROM import_staging WHERE household_id = ? OR user_id = ?)""",
            (target, uid, current, current, uid, uid, current, current, uid, current, current, current, uid),
        )
        if changed.rowcount != 1:
            return "Only an empty, one-person household can join. Your records and membership are unchanged."
        db.execute(
            "UPDATE household_invites SET status = 'revoked' WHERE household_id = ? AND status = 'pending'",
            (current,),
        )
        return None

    @app.route("/household/join", methods=("GET", "POST"))
    @login_required
    def join_household():
        if request.method == "POST":
            if request.form.get("confirm_join") != "1":
                flash("Confirm that you want to join this household.")
                return redirect(url_for("join_household"))
            db = get_db()
            error = accept_household_invite(db, request.form.get("code", "").strip().lower())
            if error:
                db.rollback()
                flash(error)
                return redirect(url_for("join_household"))
            db.commit()
            flash("Joined household successfully.")
            return redirect(url_for("dashboard"))

        return render_template("join_household.html")

    @app.route("/dashboard")
    @login_required
    def dashboard():
        filters = resolve_dashboard_filters(request.args)
        db = get_db()

        expenses = db.execute(
            """
            SELECT e.id, e.date, e.amount, e.vendor, e.description, c.name as category,
                   sc.name AS subcategory, e.updated_at,
                   e.category_confidence, e.category_source, e.paid_by, e.scope,
                   COALESCE(split_meta.split_count, 0) AS split_count
            FROM expenses e
            LEFT JOIN categories c ON e.category_id = c.id
            LEFT JOIN subcategories sc ON e.subcategory_id = sc.id
            LEFT JOIN (
                SELECT expense_id, COUNT(*) AS split_count
                FROM expense_splits
                GROUP BY expense_id
            ) split_meta ON split_meta.expense_id = e.id
            WHERE {filter_sql} AND {tx_filter_sql}
            ORDER BY e.date DESC, e.id DESC
            """.format(filter_sql=filters["filter_sql"], tx_filter_sql=filters["tx_filter_sql"]),
            tuple(filters["params"] + filters["tx_params"]),
        ).fetchall()

        shared_category_analytics = _build_shared_category_analytics(db, filters)

        settlement = calculate_settlement_ledger(db, g.household_id, filters)
        monthly_breakdown, monthly_totals = build_monthly_breakdown(
            db, g.household_id, filters, settlement["opening_balance"]
        )
        settlement["monthly_breakdown"] = monthly_breakdown
        settlement["monthly_totals"] = monthly_totals

        repayment_filters = [filters["filter_sql"].replace("e.", "")]
        repayment_params = list(filters["params"])
        repayments = db.execute(
            """
            SELECT id, date, from_person, to_person, amount, note
            FROM settlement_payments
            WHERE {where_sql}
            ORDER BY date DESC, id DESC
            """.format(where_sql=" AND ".join(repayment_filters)),
            tuple(repayment_params),
        ).fetchall()
        edit_repayment_id_raw = (request.args.get("edit_repayment_id") or "").strip()
        try:
            edit_repayment_id = int(edit_repayment_id_raw) if edit_repayment_id_raw else None
        except ValueError:
            edit_repayment_id = None

        if edit_repayment_id is not None and not any(row["id"] == edit_repayment_id for row in repayments):
            edit_repayment_id = None

        all_categories = db.execute(
            "SELECT id, name FROM categories WHERE user_id = ? ORDER BY name",
            (g.user["id"],),
        ).fetchall()
        all_subcategories = db.execute(
            """
            SELECT sc.id, sc.category_id, sc.name, c.name AS category_name
            FROM subcategories sc
            JOIN categories c ON c.id = sc.category_id
            WHERE sc.user_id = ? AND c.user_id = ?
            ORDER BY c.name ASC, sc.name ASC
            """,
            (g.user["id"], g.user["id"]),
        ).fetchall()
        tx_source_rows = db.execute(
            """
            SELECT DISTINCT COALESCE(category_source, '') AS source
            FROM expenses
            WHERE household_id = ?
            ORDER BY source ASC
            """,
            (g.household_id,),
        ).fetchall()
        tx_sources = [row["source"] for row in tx_source_rows if row["source"]]

        return render_template(
            "dashboard.html",
            expenses=expenses,
            shared_category_analytics=shared_category_analytics,
            settlement=settlement,
            repayments=repayments,
            selected_month=filters["selected_month"],
            start_date=filters["start_date"],
            end_date=filters["end_date"],
            period_label=filters["period_label"],
            all_categories=all_categories,
            all_subcategories=all_subcategories,
            tx_filter_values=filters["tx_filter_values"],
            active_tx_filter_count=filters["active_tx_filter_count"],
            tx_confidence_options=transaction_confidence_filter_options(),
            tx_sources=tx_sources,
            household_role=g.household_role,
            edit_repayment_id=edit_repayment_id,
            dashboard_state_params=current_filter_redirect_params(request.args),
        )

    @app.route("/budget")
    @login_required
    def budget_page():
        month_value = parse_budget_month(request.args.get("month"))
        view_mode = normalize_budget_view(request.args.get("view"))
        scope_mode = normalize_budget_scope(request.args.get("scope"))
        period_mode = (request.args.get("period") or "single").strip().lower()
        if period_mode not in {"single", "ytd", "custom"}:
            period_mode = "single"
        start_month = parse_budget_month(request.args.get("start_month") or month_value)
        end_month = parse_budget_month(request.args.get("end_month") or month_value)
        if period_mode == "ytd":
            start_month = month_value
            end_month = month_value
        if period_mode == "custom" and end_month < start_month:
            flash("End month cannot be before start month.")
            period_mode = "single"
            start_month = month_value
            end_month = month_value
        show_year_left_values = request.args.getlist("show_year_left")
        show_year_left = "1" in show_year_left_values if show_year_left_values else False
        budget_data = _build_budget_rows(get_db(), month_value, view_mode, scope_mode, period_mode, start_month, end_month)
        return render_template(
            "budget.html",
            month_value=month_value,
            view_mode=view_mode,
            scope_mode=scope_mode,
            period_mode=period_mode,
            start_month=start_month,
            end_month=end_month,
            show_year_left=show_year_left,
            budget_groups=budget_data["groups"],
            budget_display_groups=budget_data["display_groups"],
            summary=budget_data["summary"],
            last_month=budget_data["last_month"],
        )

    @app.route("/budget/import", methods=["GET", "POST"])
    @login_required
    def budget_import_page():
        preview = None
        signer = URLSafeTimedSerializer(app.secret_key, salt=f"budget-import:{g.user['id']}:{g.household_id}")
        if request.method == "POST":
            action = (request.form.get("action") or "preview").strip().lower()
            if action == "preview":
                csv_file = request.files.get("csv_file")
                if not csv_file or not (csv_file.filename or "").strip():
                    flash("Please choose a CSV file.")
                    return render_template("budget_import.html", preview=None)
                csv_text = csv_file.read().decode("utf-8-sig", errors="replace")
                preview = _load_budget_import_preview(get_db(), csv_text)
                preview["token"] = signer.dumps(preview["valid_rows"])
                if preview["header_errors"]:
                    for message in preview["header_errors"]:
                        flash(message)
                elif not preview["rows"]:
                    flash("No rows found in CSV.")
            elif action == "import":
                payload = (request.form.get("preview_payload") or "").strip()
                if not payload:
                    flash("Nothing to import. Please preview a CSV first.")
                    return render_template("budget_import.html", preview=None)
                try:
                    valid_rows = signer.loads(payload, max_age=3600)
                except BadData:
                    flash("Could not read import payload. Please preview again.")
                    return render_template("budget_import.html", preview=None)
                db = get_db()
                created_count = 0
                updated_count = 0
                for row in valid_rows:
                    exists = (
                        db.execute(
                            """
                            SELECT 1
                            FROM monthly_budgets
                            WHERE household_id = ? AND month = ? AND view_mode = ? AND scope_mode = ?
                              AND category_id = ? AND subcategory_id = ?
                            """,
                            (
                                g.household_id,
                                row["month"],
                                row["view_mode"],
                                row["scope_mode"],
                                row["category_id"],
                                row["subcategory_id"],
                            ),
                        ).fetchone()
                        is not None
                    )
                    if exists:
                        updated_count += 1
                    else:
                        created_count += 1
                    db.upsert(
                        "monthly_budgets",
                        [
                            "household_id",
                            "month",
                            "view_mode",
                            "scope_mode",
                            "category_id",
                            "subcategory_id",
                            "budget_type",
                            "budget_amount",
                            "rollover_amount",
                            "updated_at",
                        ],
                        [
                            g.household_id,
                            row["month"],
                            row["view_mode"],
                            row["scope_mode"],
                            row["category_id"],
                            row["subcategory_id"],
                            row["budget_type"],
                            row["budget_amount"],
                            row["rollover_amount"],
                            datetime.utcnow().isoformat(),
                        ],
                        ["household_id", "month", "view_mode", "scope_mode", "category_id", "subcategory_id"],
                        ["budget_type", "budget_amount", "rollover_amount", "updated_at"],
                    )
                db.commit()
                if not valid_rows:
                    flash("No valid rows to import.")
                    return render_template("budget_import.html", preview=None)
                flash(f"Budget import complete. Created {created_count} row(s), updated {updated_count} row(s).")
                first_row = valid_rows[0]
                return redirect(
                    url_for(
                        "budget_page",
                        month=first_row["month"],
                        view=first_row["view_mode"],
                        scope=first_row["scope_mode"],
                    )
                )

        return render_template("budget_import.html", preview=preview)

    @app.post("/budget/save")
    @login_required
    def save_budget_settings():
        month_value = parse_budget_month(request.form.get("month"))
        view_mode = normalize_budget_view(request.form.get("view"))
        scope_mode = normalize_budget_scope(request.form.get("scope"))
        row_keys = request.form.getlist("row_key")
        db = get_db()

        for row_key in row_keys:
            try:
                category_id_raw, subcategory_id_raw = row_key.split(":", 1)
                category_id = int(category_id_raw)
                subcategory_id = int(subcategory_id_raw)
            except (ValueError, TypeError):
                continue
            budget_type = _normalize_budget_type(request.form.get(f"type_{row_key}"))
            budget_amount = parse_money(request.form.get(f"budget_{row_key}") or "")
            rollover_amount = parse_money(request.form.get(f"rollover_{row_key}") or "")
            budget_amount = round(float(budget_amount or 0), 2)
            rollover_amount = round(float(rollover_amount or 0), 2)

            db.upsert(
                "monthly_budgets",
                [
                    "household_id",
                    "month",
                    "view_mode",
                    "scope_mode",
                    "category_id",
                    "subcategory_id",
                    "budget_type",
                    "budget_amount",
                    "rollover_amount",
                    "updated_at",
                ],
                [
                    g.household_id,
                    month_value,
                    view_mode,
                    scope_mode,
                    category_id,
                    subcategory_id,
                    budget_type,
                    budget_amount,
                    rollover_amount,
                    datetime.utcnow().isoformat(),
                ],
                ["household_id", "month", "view_mode", "scope_mode", "category_id", "subcategory_id"],
                ["budget_type", "budget_amount", "rollover_amount", "updated_at"],
            )

        db.commit()
        flash("Budget changes saved.")
        return redirect(url_for("budget_page", month=month_value, view=view_mode, scope=scope_mode))

    @app.post("/budget/copy-last-month")
    @login_required
    def copy_budget_from_last_month():
        month_value = parse_budget_month(request.form.get("month"))
        view_mode = normalize_budget_view(request.form.get("view"))
        scope_mode = normalize_budget_scope(request.form.get("scope"))
        previous_month = (datetime.strptime(f"{month_value}-01", "%Y-%m-%d").date().replace(day=1) - timedelta(days=1)).strftime("%Y-%m")

        db = get_db()
        source_rows = db.execute(
            """
            SELECT category_id, subcategory_id, budget_type, budget_amount, rollover_amount
            FROM monthly_budgets
            WHERE household_id = ? AND month = ? AND view_mode = ? AND scope_mode = ?
            """,
            (g.household_id, previous_month, view_mode, scope_mode),
        ).fetchall()

        for row in source_rows:
            db.upsert(
                "monthly_budgets",
                [
                    "household_id",
                    "month",
                    "view_mode",
                    "scope_mode",
                    "category_id",
                    "subcategory_id",
                    "budget_type",
                    "budget_amount",
                    "rollover_amount",
                    "updated_at",
                ],
                [
                    g.household_id,
                    month_value,
                    view_mode,
                    scope_mode,
                    row["category_id"],
                    row["subcategory_id"],
                    row["budget_type"],
                    row["budget_amount"],
                    row["rollover_amount"],
                    datetime.utcnow().isoformat(),
                ],
                ["household_id", "month", "view_mode", "scope_mode", "category_id", "subcategory_id"],
                ["budget_type", "budget_amount", "rollover_amount", "updated_at"],
            )

        db.commit()
        flash("Copied budget settings from last month." if source_rows else "No budget settings found in last month.")
        return redirect(url_for("budget_page", month=month_value, view=view_mode, scope=scope_mode))

    @app.post("/budget/copy-next-month")
    @login_required
    def copy_budget_to_next_month():
        month_value = parse_budget_month(request.form.get("month"))
        view_mode = normalize_budget_view(request.form.get("view"))
        scope_mode = normalize_budget_scope(request.form.get("scope"))
        source_month_date = datetime.strptime(f"{month_value}-01", "%Y-%m-%d").date().replace(day=1)
        target_month = (source_month_date + timedelta(days=32)).replace(day=1).strftime("%Y-%m")

        db = get_db()
        source_rows = db.execute(
            """
            SELECT category_id, subcategory_id, budget_type, budget_amount, rollover_amount
            FROM monthly_budgets
            WHERE household_id = ? AND month = ? AND view_mode = ? AND scope_mode = ?
            """,
            (g.household_id, month_value, view_mode, scope_mode),
        ).fetchall()

        for row in source_rows:
            db.upsert(
                "monthly_budgets",
                [
                    "household_id",
                    "month",
                    "view_mode",
                    "scope_mode",
                    "category_id",
                    "subcategory_id",
                    "budget_type",
                    "budget_amount",
                    "rollover_amount",
                    "updated_at",
                ],
                [
                    g.household_id,
                    target_month,
                    view_mode,
                    scope_mode,
                    row["category_id"],
                    row["subcategory_id"],
                    row["budget_type"],
                    row["budget_amount"],
                    row["rollover_amount"],
                    datetime.utcnow().isoformat(),
                ],
                ["household_id", "month", "view_mode", "scope_mode", "category_id", "subcategory_id"],
                ["budget_type", "budget_amount", "rollover_amount", "updated_at"],
            )

        db.commit()
        flash(f"Copied this month to next month ({target_month})." if source_rows else "No budget settings found in this month.")
        return redirect(url_for("budget_page", month=month_value, view=view_mode, scope=scope_mode))

    @app.post("/budget/copy-remaining-year")
    @login_required
    def copy_budget_to_remaining_year():
        month_value = parse_budget_month(request.form.get("month"))
        view_mode = normalize_budget_view(request.form.get("view"))
        scope_mode = normalize_budget_scope(request.form.get("scope"))
        source_month_date = datetime.strptime(f"{month_value}-01", "%Y-%m-%d").date().replace(day=1)
        target_year = source_month_date.year

        db = get_db()
        source_rows = db.execute(
            """
            SELECT category_id, subcategory_id, budget_type, budget_amount, rollover_amount
            FROM monthly_budgets
            WHERE household_id = ? AND month = ? AND view_mode = ? AND scope_mode = ?
            """,
            (g.household_id, month_value, view_mode, scope_mode),
        ).fetchall()

        for month_number in range(source_month_date.month + 1, 13):
            target_month = source_month_date.replace(month=month_number).strftime("%Y-%m")
            for row in source_rows:
                db.upsert(
                    "monthly_budgets",
                    [
                        "household_id",
                        "month",
                        "view_mode",
                        "scope_mode",
                        "category_id",
                        "subcategory_id",
                        "budget_type",
                        "budget_amount",
                        "rollover_amount",
                        "updated_at",
                    ],
                    [
                        g.household_id,
                        target_month,
                        view_mode,
                        scope_mode,
                        row["category_id"],
                        row["subcategory_id"],
                        row["budget_type"],
                        row["budget_amount"],
                        row["rollover_amount"],
                        datetime.utcnow().isoformat(),
                    ],
                    ["household_id", "month", "view_mode", "scope_mode", "category_id", "subcategory_id"],
                    ["budget_type", "budget_amount", "rollover_amount", "updated_at"],
                )

        db.commit()
        flash(
            f"Copied this month to the rest of {target_year}."
            if source_rows
            else "No budget settings found in this month."
        )
        return redirect(url_for("budget_page", month=month_value, view=view_mode, scope=scope_mode))

    @app.post("/settlement-payments")
    @login_required
    def create_settlement_payment():
        payment_date = (request.form.get("date") or "").strip()
        from_person = normalize_paid_by(request.form.get("from_person", ""))
        to_person = normalize_paid_by(request.form.get("to_person", ""))
        amount = parse_positive_money_2dp(request.form.get("amount", ""))
        note = (request.form.get("note") or "").strip()

        if not payment_date:
            flash("Repayment date is required.")
            return redirect(url_for("dashboard", **current_filter_redirect_params(request.form)))
        if from_person not in {"DK", "YZ"} or to_person not in {"DK", "YZ"}:
            flash("Repayment parties must be DK or YZ.")
            return redirect(url_for("dashboard", **current_filter_redirect_params(request.form)))
        if from_person == to_person:
            flash("From and To must be different people.")
            return redirect(url_for("dashboard", **current_filter_redirect_params(request.form)))
        if amount is None:
            flash("Repayment amount must be a positive number with up to 2 decimal places.")
            return redirect(url_for("dashboard", **current_filter_redirect_params(request.form)))

        db = get_db()
        db.execute(
            """
            INSERT INTO settlement_payments (household_id, date, from_person, to_person, amount, note, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (g.household_id, payment_date, from_person, to_person, amount, note, datetime.utcnow().isoformat()),
        )
        db.commit()
        flash("Repayment recorded")
        return redirect(url_for("dashboard", **current_filter_redirect_params(request.form)))

    @app.post("/settlement-payments/<int:payment_id>/edit")
    @login_required
    def edit_settlement_payment(payment_id):
        payment_date = (request.form.get("date") or "").strip()
        from_person = normalize_paid_by(request.form.get("from_person", ""))
        to_person = normalize_paid_by(request.form.get("to_person", ""))
        amount = parse_positive_money_2dp(request.form.get("amount", ""))
        note = (request.form.get("note") or "").strip()

        redirect_params = current_filter_redirect_params(request.form)
        redirect_params["edit_repayment_id"] = payment_id

        if not payment_date:
            flash("Repayment date is required.")
            return redirect(url_for("dashboard", **redirect_params))
        if from_person not in {"DK", "YZ"} or to_person not in {"DK", "YZ"}:
            flash("Repayment parties must be DK or YZ.")
            return redirect(url_for("dashboard", **redirect_params))
        if from_person == to_person:
            flash("From and To must be different people.")
            return redirect(url_for("dashboard", **redirect_params))
        if amount is None:
            flash("Repayment amount must be a positive number with up to 2 decimal places.")
            return redirect(url_for("dashboard", **redirect_params))

        db = get_db()
        existing = db.execute(
            "SELECT id FROM settlement_payments WHERE id = ? AND household_id = ?",
            (payment_id, g.household_id),
        ).fetchone()
        if existing is None:
            flash("Repayment not found.")
            return redirect(url_for("dashboard", **current_filter_redirect_params(request.form)))

        db.execute(
            """
            UPDATE settlement_payments
            SET date = ?, from_person = ?, to_person = ?, amount = ?, note = ?
            WHERE id = ? AND household_id = ?
            """,
            (payment_date, from_person, to_person, amount, note, payment_id, g.household_id),
        )
        db.commit()
        flash("Repayment updated")
        return redirect(url_for("dashboard", **current_filter_redirect_params(request.form)))

    @app.post("/settlement-payments/<int:payment_id>/delete")
    @login_required
    def delete_settlement_payment(payment_id):
        db = get_db()
        db.execute("DELETE FROM settlement_payments WHERE id = ? AND household_id = ?", (payment_id, g.household_id))
        db.commit()
        flash("Repayment deleted")
        return redirect(url_for("dashboard", **current_filter_redirect_params(request.form)))

    @app.route("/expenses/new", methods=("GET", "POST"))
    @login_required
    def create_expense():
        db = get_db()
        categories = [
            {"id": row["id"], "name": row["name"]}
            for row in db.execute(
                "SELECT id, name FROM categories WHERE user_id = ? ORDER BY name", (g.user["id"],)
            ).fetchall()
        ]
        subcategory_rows = db.execute(
            """
            SELECT sc.id, sc.category_id, sc.name
            FROM subcategories sc
            JOIN categories c ON c.id = sc.category_id
            WHERE sc.user_id = ? AND c.user_id = ?
            ORDER BY sc.name ASC
            """,
            (g.user["id"], g.user["id"]),
        ).fetchall()
        subcategories_by_category = {}
        for row in subcategory_rows:
            subcategories_by_category.setdefault(row["category_id"], []).append(
                {"id": row["id"], "category_id": row["category_id"], "name": row["name"]}
            )
        if request.method == "POST":
            expense_date = request.form["date"]
            amount = request.form["amount"]
            paid_by = normalize_paid_by(request.form.get("paid_by", ""))
            scope = normalize_expense_scope(request.form.get("scope", ""), default="shared")
            category_id = request.form.get("category_id") or None
            submitted_subcategory_id = request.form.get("subcategory_id") or None
            vendor = request.form.get("vendor", "").strip()
            description = request.form.get("description", "").strip()
            if not vendor:
                flash("Vendor is required.")
                return render_template(
                    "expense_form.html",
                    categories=categories,
                    subcategories_by_category=subcategories_by_category,
                    expense=None,
                )
            category_name = db.execute(
                "SELECT name FROM categories WHERE id = ? AND user_id = ?",
                (category_id, g.user["id"]),
            ).fetchone()
            resolved_category = category_name["name"] if category_name else ""
            if not resolved_category:
                available_category_names = [row["name"] for row in categories]
                categorized = categorize_transaction(g.user["id"], description, vendor, "", available_category_names, db)
                resolved_category = categorized["category"]
                if resolved_category:
                    found = db.execute(
                        "SELECT id FROM categories WHERE user_id = ? AND name = ?",
                        (g.user["id"], resolved_category),
                    ).fetchone()
                    if found:
                        category_id = found["id"]

            subcategory_id = None
            if category_id and submitted_subcategory_id:
                subcategory = db.execute(
                    """
                    SELECT sc.id
                    FROM subcategories sc
                    JOIN categories c ON c.id = sc.category_id
                    WHERE sc.id = ? AND sc.category_id = ? AND sc.user_id = ? AND c.user_id = ?
                    """,
                    (submitted_subcategory_id, category_id, g.user["id"], g.user["id"]),
                ).fetchone()
                if subcategory is not None:
                    subcategory_id = subcategory["id"]

            categorization = categorize_transaction(
                g.user["id"], description, vendor, resolved_category, [row["name"] for row in categories], db
            )
            if resolved_category and categorization["source"] == "unknown":
                categorization = {"category": resolved_category, "confidence": 25, "source": "unknown"}

            try:
                amount_value = float(amount)
            except ValueError:
                flash("Amount must be a valid number.")
                return render_template(
                    "expense_form.html",
                    categories=categories,
                    subcategories_by_category=subcategories_by_category,
                    expense=None,
                )

            if paid_by not in {"", "DK", "YZ"}:
                flash("Paid by must be DK or YZ.")
                return render_template(
                    "expense_form.html",
                    categories=categories,
                    subcategories_by_category=subcategories_by_category,
                    expense=None,
                )
            if scope not in EXPENSE_SCOPE_OPTIONS:
                flash("Scope must be Shared, DK Personal, or YZ Personal.")
                return render_template(
                    "expense_form.html",
                    categories=categories,
                    subcategories_by_category=subcategories_by_category,
                    expense=None,
                )

            db.execute(
                """
                INSERT INTO expenses (
                    user_id, household_id, date, amount, category_id, subcategory_id, description, vendor, paid_by,
                    scope, is_transfer, is_personal, category_confidence, category_source, tags
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    g.user["id"],
                    g.household_id,
                    expense_date,
                    amount_value,
                    category_id,
                    subcategory_id,
                    description,
                    vendor,
                    paid_by,
                    scope,
                    1 if is_transfer_transaction(description, resolved_category) else 0,
                    1 if resolved_category == "Personal" else 0,
                    categorization["confidence"],
                    categorization["source"],
                    json.dumps(derive_tags(description)),
                ),
            )
            expense_id = db.last_insert_id()
            log_audit("create", expense_id=expense_id, details={"description": description, "amount": amount_value}, db=db)
            db.commit()
            flash("Expense added.")
            return redirect(url_for("dashboard"))

        return render_template(
            "expense_form.html",
            categories=categories,
            subcategories_by_category=subcategories_by_category,
            expense=None,
        )

    def get_user_expense(expense_id):
        expense = get_household_expense(expense_id)
        return expense

    @app.get("/expenses/<int:expense_id>")
    @login_required
    def expense_detail(expense_id):
        db = get_db()
        expense = db.execute(
            """
            SELECT e.*, COALESCE(c.name, 'Uncategorized') AS category, COALESCE(sc.name, '') AS subcategory
            FROM expenses e
            LEFT JOIN categories c ON c.id = e.category_id
            LEFT JOIN subcategories sc ON sc.id = e.subcategory_id
            WHERE e.id = ? AND e.household_id = ?
            """,
            (expense_id, g.household_id),
        ).fetchone()
        if expense is None:
            flash("Expense not found.")
            return redirect(url_for("dashboard"))
        split_rows = db.execute(
            """
            SELECT es.id, es.amount, es.note, es.position, c.name AS category_name, sc.name AS subcategory_name
            FROM expense_splits es
            JOIN categories c ON c.id = es.category_id
            LEFT JOIN subcategories sc ON sc.id = es.subcategory_id
            WHERE es.expense_id = ?
            ORDER BY es.position ASC, es.id ASC
            """,
            (expense_id,),
        ).fetchall()

        has_expense_id_column = db.has_column("audit_logs", "expense_id")
        if has_expense_id_column:
            logs = db.execute(
                """
                SELECT al.*, u.username
                FROM audit_logs al
                LEFT JOIN users u ON u.id = al.user_id
                WHERE al.expense_id = ?
                ORDER BY al.created_at DESC, al.id DESC
                """,
                (expense_id,),
            ).fetchall()
        else:
            logs = db.execute(
                """
                SELECT al.*, u.username
                FROM audit_logs al
                LEFT JOIN users u ON u.id = al.user_id
                WHERE al.entity = 'expense' AND al.entity_id = ?
                ORDER BY al.created_at DESC, al.id DESC
                """,
                (expense_id,),
            ).fetchall()
        parsed_logs = []
        for row in logs:
            raw_payload = row["meta_json"] if "meta_json" in row.keys() else row["details"]
            details = raw_payload or ""
            try:
                details = json.loads(details) if details else {}
            except (TypeError, ValueError, json.JSONDecodeError):
                details = {"raw": raw_payload}
            parsed_logs.append({"action": row["action"], "username": row["username"], "created_at": row["created_at"], "details": details})

        return render_template("expense_detail.html", expense=expense, split_rows=split_rows, audit_logs=parsed_logs)

    @app.route("/expenses/<int:expense_id>/edit", methods=("GET", "POST"))
    @login_required
    def edit_expense(expense_id):
        db = get_db()
        expense = get_user_expense(expense_id)
        if expense is None:
            flash("Expense not found.")
            return redirect(url_for("dashboard"))

        categories = [
            {"id": row["id"], "name": row["name"]}
            for row in db.execute(
                "SELECT id, name FROM categories WHERE user_id = ? ORDER BY name", (g.user["id"],)
            ).fetchall()
        ]
        subcategory_rows = db.execute(
            """
            SELECT sc.id, sc.category_id, sc.name
            FROM subcategories sc
            JOIN categories c ON c.id = sc.category_id
            WHERE sc.user_id = ? AND c.user_id = ?
            ORDER BY sc.name ASC
            """,
            (g.user["id"], g.user["id"]),
        ).fetchall()
        subcategories_by_category = {}
        for row in subcategory_rows:
            subcategories_by_category.setdefault(row["category_id"], []).append(
                {"id": row["id"], "category_id": row["category_id"], "name": row["name"]}
            )
        existing_split_rows = [
            {
                "id": row["id"],
                "category_id": row["category_id"],
                "subcategory_id": row["subcategory_id"],
                "amount": row["amount"],
                "note": row["note"],
                "position": row["position"],
            }
            for row in db.execute(
                """
                SELECT id, category_id, subcategory_id, amount, note, position
                FROM expense_splits
                WHERE expense_id = ?
                ORDER BY position ASC, id ASC
                """,
                (expense_id,),
            ).fetchall()
        ]
        default_classification_mode = "split" if existing_split_rows else "single"

        if request.method == "POST":
            expense_date = request.form["date"]
            amount = request.form["amount"]
            paid_by = normalize_paid_by(request.form.get("paid_by", ""))
            scope = normalize_expense_scope(request.form.get("scope", ""), default="shared")
            category_id = request.form.get("category_id") or None
            submitted_subcategory_id = request.form.get("subcategory_id") or None
            classification_mode = (request.form.get("classification_mode") or default_classification_mode).strip().lower()
            if classification_mode not in {"single", "split"}:
                classification_mode = "single"
            vendor = request.form.get("vendor", "").strip()
            description = request.form.get("description", "").strip()
            if not vendor:
                flash("Vendor is required.")
                return render_template(
                    "expense_form.html",
                    categories=categories,
                    subcategories_by_category=subcategories_by_category,
                    expense=expense,
                    split_rows=existing_split_rows,
                    classification_mode=classification_mode,
                    filter_params=current_filter_redirect_params(request.form),
                )
            submitted_updated_at = (request.form.get("updated_at") or "").strip()
            effective_updated_at = submitted_updated_at or (expense["updated_at"] or "")
            redirect_params = current_filter_redirect_params(request.form)
            category_name = db.execute(
                "SELECT name FROM categories WHERE id = ? AND user_id = ?",
                (category_id, g.user["id"]),
            ).fetchone()
            available_category_names = [row["name"] for row in categories]
            previous_category_id = expense["category_id"]
            resolved_category = category_name["name"] if category_name else ""
            if category_name is None:
                categorized = categorize_transaction(g.user["id"], description, vendor or expense["vendor"] or "", "", available_category_names, db)
                resolved_category = categorized["category"]
            if category_name is None and resolved_category:
                found = db.execute(
                    "SELECT id FROM categories WHERE user_id = ? AND name = ?",
                    (g.user["id"], resolved_category),
                ).fetchone()
                if found:
                    category_id = found["id"]

            subcategory_id = None
            if category_id and submitted_subcategory_id:
                subcategory = db.execute(
                    """
                    SELECT sc.id
                    FROM subcategories sc
                    JOIN categories c ON c.id = sc.category_id
                    WHERE sc.id = ? AND sc.category_id = ? AND sc.user_id = ? AND c.user_id = ?
                    """,
                    (submitted_subcategory_id, category_id, g.user["id"], g.user["id"]),
                ).fetchone()
                if subcategory is not None:
                    subcategory_id = subcategory["id"]

            categorization = categorize_transaction(
                g.user["id"], description, vendor or expense["vendor"] or "", resolved_category, available_category_names, db
            )
            if resolved_category and categorization["source"] == "unknown":
                categorization = {"category": resolved_category, "confidence": 25, "source": "unknown"}

            try:
                amount_value = float(amount)
            except ValueError:
                flash("Amount must be a valid number.")
                return render_template(
                    "expense_form.html",
                    categories=categories,
                    subcategories_by_category=subcategories_by_category,
                    expense=expense,
                    split_rows=existing_split_rows,
                    classification_mode=classification_mode,
                    filter_params=redirect_params,
                )

            if paid_by not in {"", "DK", "YZ"}:
                flash("Paid by must be DK or YZ.")
                return render_template(
                    "expense_form.html",
                    categories=categories,
                    subcategories_by_category=subcategories_by_category,
                    expense=expense,
                    split_rows=existing_split_rows,
                    classification_mode=classification_mode,
                    filter_params=redirect_params,
                )
            if scope not in EXPENSE_SCOPE_OPTIONS:
                flash("Scope must be Shared, DK Personal, or YZ Personal.")
                return render_template(
                    "expense_form.html",
                    categories=categories,
                    subcategories_by_category=subcategories_by_category,
                    expense=expense,
                    split_rows=existing_split_rows,
                    classification_mode=classification_mode,
                    filter_params=redirect_params,
                )

            split_rows_to_save = []
            if classification_mode == "split":
                split_category_ids = request.form.getlist("split_category_id[]")
                split_subcategory_ids = request.form.getlist("split_subcategory_id[]")
                split_amounts = request.form.getlist("split_amount[]")
                split_notes = request.form.getlist("split_note[]")
                max_len = max(len(split_category_ids), len(split_subcategory_ids), len(split_amounts), len(split_notes), 0)
                for idx in range(max_len):
                    raw_category_id = (split_category_ids[idx] if idx < len(split_category_ids) else "").strip()
                    raw_subcategory_id = (split_subcategory_ids[idx] if idx < len(split_subcategory_ids) else "").strip()
                    raw_amount = (split_amounts[idx] if idx < len(split_amounts) else "").strip()
                    raw_note = (split_notes[idx] if idx < len(split_notes) else "").strip()
                    if not raw_category_id and not raw_subcategory_id and not raw_amount and not raw_note:
                        continue
                    if not raw_category_id:
                        flash("Each split row must have a category.")
                        return render_template(
                            "expense_form.html",
                            categories=categories,
                            subcategories_by_category=subcategories_by_category,
                            expense=expense,
                            split_rows=split_rows_to_save,
                            classification_mode=classification_mode,
                            filter_params=redirect_params,
                        )
                    split_category = db.execute(
                        "SELECT id FROM categories WHERE id = ? AND user_id = ?",
                        (raw_category_id, g.user["id"]),
                    ).fetchone()
                    if split_category is None:
                        flash("One or more split categories are invalid.")
                        return render_template(
                            "expense_form.html",
                            categories=categories,
                            subcategories_by_category=subcategories_by_category,
                            expense=expense,
                            split_rows=split_rows_to_save,
                            classification_mode=classification_mode,
                            filter_params=redirect_params,
                        )
                    try:
                        split_amount_value = round(float(raw_amount), 2)
                    except (TypeError, ValueError):
                        flash("Each split row must have a valid amount.")
                        return render_template(
                            "expense_form.html",
                            categories=categories,
                            subcategories_by_category=subcategories_by_category,
                            expense=expense,
                            split_rows=split_rows_to_save,
                            classification_mode=classification_mode,
                            filter_params=redirect_params,
                        )
                    split_subcategory_id = None
                    if raw_subcategory_id:
                        split_subcategory = db.execute(
                            """
                            SELECT sc.id
                            FROM subcategories sc
                            JOIN categories c ON c.id = sc.category_id
                            WHERE sc.id = ? AND sc.category_id = ? AND sc.user_id = ? AND c.user_id = ?
                            """,
                            (raw_subcategory_id, raw_category_id, g.user["id"], g.user["id"]),
                        ).fetchone()
                        if split_subcategory is None:
                            flash("One or more split subcategories do not match the selected category.")
                            return render_template(
                                "expense_form.html",
                                categories=categories,
                                subcategories_by_category=subcategories_by_category,
                                expense=expense,
                                split_rows=split_rows_to_save,
                                classification_mode=classification_mode,
                                filter_params=redirect_params,
                            )
                        split_subcategory_id = split_subcategory["id"]
                    split_rows_to_save.append(
                        {
                            "category_id": int(raw_category_id),
                            "subcategory_id": split_subcategory_id,
                            "amount": split_amount_value,
                            "note": raw_note,
                        }
                    )

                if not split_rows_to_save:
                    flash("Please add at least one split row.")
                    return render_template(
                        "expense_form.html",
                        categories=categories,
                        subcategories_by_category=subcategories_by_category,
                        expense=expense,
                        split_rows=[],
                        classification_mode=classification_mode,
                        filter_params=redirect_params,
                    )

                allocated_total = round(sum(float(row["amount"]) for row in split_rows_to_save), 2)
                if abs(allocated_total - round(amount_value, 2)) > 0.005:
                    flash("Split rows must add up exactly to the transaction amount.")
                    return render_template(
                        "expense_form.html",
                        categories=categories,
                        subcategories_by_category=subcategories_by_category,
                        expense=expense,
                        split_rows=split_rows_to_save,
                        classification_mode=classification_mode,
                        filter_params=redirect_params,
                    )

            result = db.execute(
                """
                UPDATE expenses
                SET date = ?, amount = ?, category_id = ?, subcategory_id = ?, description = ?, vendor = ?, is_transfer = ?, is_personal = ?,
                    category_confidence = ?, category_source = ?, tags = ?, paid_by = ?, scope = ?, updated_at = CURRENT_TIMESTAMP
                WHERE id = ? AND household_id = ? AND COALESCE(updated_at, '') = ?
                """,
                (
                    expense_date,
                    amount_value,
                    category_id,
                    subcategory_id,
                    description,
                    vendor,
                    1 if is_transfer_transaction(description, resolved_category) else 0,
                    1 if resolved_category == "Personal" else 0,
                    categorization["confidence"],
                    categorization["source"],
                    json.dumps(derive_tags(description)),
                    paid_by,
                    scope,
                    expense_id,
                    g.household_id,
                    effective_updated_at,
                ),
            )
            if result.rowcount == 0:
                flash("This transaction was edited in another session. Please reload.")
                db.rollback()
                return redirect(url_for("edit_expense", expense_id=expense_id, **redirect_params))
            db.execute("DELETE FROM expense_splits WHERE expense_id = ?", (expense_id,))
            if classification_mode == "split":
                for idx, split_row in enumerate(split_rows_to_save):
                    db.execute(
                        """
                        INSERT INTO expense_splits (expense_id, category_id, subcategory_id, amount, note, position, updated_at)
                        VALUES (?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
                        """,
                        (
                            expense_id,
                            split_row["category_id"],
                            split_row["subcategory_id"],
                            split_row["amount"],
                            split_row["note"] or None,
                            idx,
                        ),
                    )
            log_audit("edit", expense_id=expense_id, details={"description": description, "amount": amount_value}, db=db)
            db.commit()
            if category_id and str(previous_category_id or "") != str(category_id):
                learn_rule(g.user["id"], description, expense["vendor"] or derive_vendor(description), category_id, "manual_edit")
            flash("Expense updated.")
            return redirect(url_for("dashboard", **redirect_params))

        return render_template(
            "expense_form.html",
            categories=categories,
            subcategories_by_category=subcategories_by_category,
            expense=expense,
            split_rows=existing_split_rows,
            classification_mode=default_classification_mode,
            filter_params=current_filter_redirect_params(request.args),
        )

    def delete_household_expenses(db, expense_ids):
        ids = []
        for raw_id in expense_ids:
            try:
                ids.append(int(raw_id))
            except (TypeError, ValueError):
                continue

        ids = list(dict.fromkeys(ids))
        if not ids:
            return {"ok": False, "error": "Please select at least one transaction.", "deleted": 0}

        placeholders = ", ".join(["?"] * len(ids))
        expenses = db.execute(
            f"SELECT id, description, amount FROM expenses WHERE household_id = ? AND id IN ({placeholders})",
            [g.household_id, *ids],
        ).fetchall()
        if len(expenses) != len(ids):
            return {"ok": False, "error": "One or more selected transactions are invalid.", "deleted": 0}

        try:
            with db:
                has_expense_id_column = db.has_column("audit_logs", "expense_id")
                if has_expense_id_column:
                    db.execute(
                        f"DELETE FROM audit_logs WHERE expense_id IN ({placeholders})",
                        ids,
                    )
                result = db.execute(
                    f"DELETE FROM expenses WHERE household_id = ? AND id IN ({placeholders})",
                    [g.household_id, *ids],
                )
                for expense in expenses:
                    log_audit(
                        "delete",
                        expense_id=expense["id"],
                        details={"description": expense["description"], "amount": expense["amount"]},
                        db=db,
                    )
        except DB_INTEGRITY_ERRORS:
            return {
                "ok": False,
                "error": "Unable to delete one or more transactions due to related records. Please try again after refreshing.",
                "deleted": 0,
            }

        return {"ok": True, "deleted": result.rowcount}

    @app.post("/expenses/<int:expense_id>/delete")
    @login_required
    def delete_expense(expense_id):
        db = get_db()
        redirect_params = current_filter_redirect_params(request.form)
        result = delete_household_expenses(db, [expense_id])
        if not result["ok"]:
            app.logger.warning("Single delete failed for expense_id=%s household_id=%s: %s", expense_id, g.household_id, result["error"])
            flash(result["error"])
            return redirect(url_for("dashboard", **redirect_params))

        app.logger.info("Single delete succeeded for expense_id=%s household_id=%s", expense_id, g.household_id)
        flash("Expense deleted.")
        return redirect(url_for("dashboard", **redirect_params))

    @app.post("/expenses/bulk")
    @login_required
    def bulk_expense_action():
        db = get_db()
        action = request.form["action"].strip().lower() if "action" in request.form else ""
        if action in {"delete", "delete_selected", "delete_expense"}:
            action = "delete"
        redirect_params = current_filter_redirect_params(request.form)

        def redirect_dashboard():
            return redirect(url_for("dashboard", **redirect_params))

        raw_ids = []
        for key in ("selected_ids", "expense_ids", "ids"):
            raw_ids.extend(request.form.getlist(key))
        for key in ("single_selected_id", "selected_id", "expense_id", "id"):
            value = request.form.get(key)
            if value:
                raw_ids.append(value)

        ids = []
        for raw_id in raw_ids:
            if raw_id is None:
                continue
            if isinstance(raw_id, str):
                id_chunks = [chunk.strip() for chunk in raw_id.split(",")]
            else:
                id_chunks = [raw_id]

            for chunk in id_chunks:
                if not chunk:
                    continue
                try:
                    ids.append(int(chunk))
                except (TypeError, ValueError):
                    continue

        ids = list(dict.fromkeys(ids))
        if not ids:
            flash("Please select at least one transaction.")
            return redirect_dashboard()

        placeholders = ", ".join(["?"] * len(ids))

        if action == "delete":
            result = delete_household_expenses(db, ids)
            if not result["ok"]:
                app.logger.warning("Bulk delete failed for household_id=%s ids=%s: %s", g.household_id, ids, result["error"])
                flash(result["error"])
                return redirect_dashboard()

            app.logger.info("Bulk delete succeeded for household_id=%s ids=%s deleted=%s", g.household_id, ids, result["deleted"])
            flash(f"Deleted {result['deleted']} transactions")
            return redirect_dashboard()

        owner_count = db.execute(
            f"SELECT COUNT(*) as count FROM expenses WHERE household_id = ? AND id IN ({placeholders})",
            [g.household_id, *ids],
        ).fetchone()["count"]
        if owner_count != len(ids):
            flash("One or more selected transactions are invalid.")
            return redirect_dashboard()

        if action == "set_category":
            category_id = (request.form.get("category_id") or "").strip()
            if not category_id:
                flash("Please choose a category.")
                return redirect_dashboard()
            category = db.execute(
                "SELECT id FROM categories WHERE id = ? AND user_id = ?",
                (category_id, g.user["id"]),
            ).fetchone()
            if category is None:
                flash("Invalid category.")
                return redirect_dashboard()
            result = db.execute(
                f"UPDATE expenses SET category_id = ? WHERE household_id = ? AND id IN ({placeholders})",
                [category_id, g.household_id, *ids],
            )
            db.commit()
            flash(f"Updated {result.rowcount} transactions")
            return redirect_dashboard()

        if action == "set_paid_by":
            paid_by = normalize_paid_by(request.form.get("paid_by", ""))
            if paid_by not in {"", "DK", "YZ"}:
                flash("Invalid Paid by value.")
                return redirect_dashboard()
            result = db.execute(
                f"UPDATE expenses SET paid_by = ? WHERE household_id = ? AND id IN ({placeholders})",
                [paid_by, g.household_id, *ids],
            )
            db.commit()
            flash(f"Updated {result.rowcount} transactions")
            return redirect_dashboard()

        if action == "set_subcategory":
            raw_subcategory_id = (request.form.get("subcategory_id") or "").strip()
            if not raw_subcategory_id:
                flash("Please choose a subcategory.")
                return redirect_dashboard()
            try:
                subcategory_id = int(raw_subcategory_id)
            except (TypeError, ValueError):
                flash("Invalid subcategory.")
                return redirect_dashboard()

            subcategory = db.execute(
                """
                SELECT sc.id, sc.category_id
                FROM subcategories sc
                JOIN categories c ON c.id = sc.category_id
                WHERE sc.id = ? AND sc.user_id = ? AND c.user_id = ?
                """,
                (subcategory_id, g.user["id"], g.user["id"]),
            ).fetchone()
            if subcategory is None:
                flash("Invalid subcategory.")
                return redirect_dashboard()

            invalid_count = db.execute(
                f"SELECT COUNT(*) AS count FROM expenses WHERE household_id = ? AND id IN ({placeholders}) AND (category_id IS NULL OR category_id != ?)",
                [g.household_id, *ids, subcategory["category_id"]],
            ).fetchone()["count"]
            if invalid_count > 0:
                flash("Selected subcategory does not match one or more selected transaction categories. Set category first.")
                return redirect_dashboard()

            result = db.execute(
                f"UPDATE expenses SET subcategory_id = ? WHERE household_id = ? AND id IN ({placeholders})",
                [subcategory_id, g.household_id, *ids],
            )
            db.commit()
            flash(f"Updated {result.rowcount} transactions")
            return redirect_dashboard()

        if action == "set_scope":
            scope = normalize_expense_scope(request.form.get("scope", ""), default="")
            if scope not in {"shared", "dk_personal", "yz_personal"}:
                flash("Invalid scope.")
                return redirect_dashboard()
            result = db.execute(
                f"UPDATE expenses SET scope = ? WHERE household_id = ? AND id IN ({placeholders})",
                [scope, g.household_id, *ids],
            )
            db.commit()
            flash(f"Updated {result.rowcount} transactions")
            return redirect_dashboard()

        if action == "set_transfer":
            is_transfer = 1 if request.form.get("is_transfer") in {"1", "true", "on", "yes"} else 0
            result = db.execute(
                f"UPDATE expenses SET is_transfer = ? WHERE household_id = ? AND id IN ({placeholders})",
                [is_transfer, g.household_id, *ids],
            )
            db.commit()
            flash(f"Updated {result.rowcount} transactions")
            return redirect_dashboard()

        flash("Unknown bulk action.")
        return redirect_dashboard()

    @app.route("/categories", methods=("GET", "POST"))
    @login_required
    def categories():
        db = get_db()
        if request.method == "POST":
            name = request.form["name"].strip()
            if name:
                try:
                    db.execute(
                        "INSERT INTO categories (user_id, name) VALUES (?, ?)", (g.user["id"], name)
                    )
                    db.commit()
                    flash("Category added.")
                except DB_INTEGRITY_ERRORS:
                    flash("Category already exists.")
            else:
                flash("Category name is required.")

        items = db.execute(
            "SELECT * FROM categories WHERE user_id = ? ORDER BY name", (g.user["id"],)
        ).fetchall()
        subcategory_rows = db.execute(
            """
            SELECT sc.id, sc.category_id, sc.name
            FROM subcategories sc
            JOIN categories c ON c.id = sc.category_id
            WHERE sc.user_id = ? AND c.user_id = ?
            ORDER BY sc.name ASC
            """,
            (g.user["id"], g.user["id"]),
        ).fetchall()
        subcategories_by_category = {}
        for row in subcategory_rows:
            subcategories_by_category.setdefault(row["category_id"], []).append(
                {"id": row["id"], "category_id": row["category_id"], "name": row["name"]}
            )

        return render_template(
            "categories.html",
            categories=items,
            subcategories_by_category=subcategories_by_category,
        )

    @app.get("/categories/export.csv")
    @login_required
    def export_categories_csv():
        db = get_db()
        category_rows = db.execute(
            "SELECT id, name FROM categories WHERE user_id = ? ORDER BY name ASC",
            (g.user["id"],),
        ).fetchall()
        subcategory_rows = db.execute(
            """
            SELECT sc.category_id, sc.name
            FROM subcategories sc
            JOIN categories c ON c.id = sc.category_id
            WHERE sc.user_id = ? AND c.user_id = ?
            ORDER BY sc.name ASC
            """,
            (g.user["id"], g.user["id"]),
        ).fetchall()

        subcategories_by_category = {}
        for row in subcategory_rows:
            subcategories_by_category.setdefault(row["category_id"], []).append(row["name"])

        csv_buffer = io.StringIO()
        writer = csv.writer(csv_buffer)
        writer.writerow(["category", "subcategory"])

        for category in category_rows:
            subcategory_names = subcategories_by_category.get(category["id"], [])
            if not subcategory_names:
                writer.writerow([spreadsheet_text(category["name"]), ""])
                continue
            for subcategory_name in subcategory_names:
                writer.writerow([spreadsheet_text(category["name"]), spreadsheet_text(subcategory_name)])

        filename = f"categories-{date.today().isoformat()}.csv"
        return Response(
            csv_buffer.getvalue(),
            mimetype="text/csv; charset=utf-8",
            headers={"Content-Disposition": f'attachment; filename="{filename}"'},
        )

    @app.post("/categories/<int:category_id>/subcategories")
    @login_required
    def create_subcategory(category_id):
        db = get_db()
        category = db.execute(
            "SELECT id FROM categories WHERE id = ? AND user_id = ?",
            (category_id, g.user["id"]),
        ).fetchone()
        if category is None:
            flash("Category not found.")
            return redirect(url_for("categories"))

        name = (request.form.get("name") or "").strip()
        if not name:
            flash("Subcategory name is required.")
            return redirect(url_for("categories"))

        try:
            db.execute(
                "INSERT INTO subcategories (user_id, category_id, name, created_at) VALUES (?, ?, ?, ?)",
                (g.user["id"], category_id, name, datetime.utcnow().isoformat()),
            )
            db.commit()
            flash("Subcategory added.")
        except DB_INTEGRITY_ERRORS:
            flash("Subcategory already exists for this category.")

        return redirect(url_for("categories"))

    @app.post("/subcategories/<int:subcategory_id>/edit")
    @login_required
    def edit_subcategory(subcategory_id):
        db = get_db()
        subcategory = db.execute(
            """
            SELECT sc.id, sc.category_id
            FROM subcategories sc
            JOIN categories c ON c.id = sc.category_id
            WHERE sc.id = ? AND sc.user_id = ? AND c.user_id = ?
            """,
            (subcategory_id, g.user["id"], g.user["id"]),
        ).fetchone()
        if subcategory is None:
            flash("Subcategory not found.")
            return redirect(url_for("categories"))

        name = (request.form.get("name") or "").strip()
        if not name:
            flash("Subcategory name is required.")
            return redirect(url_for("categories"))

        try:
            db.execute(
                "UPDATE subcategories SET name = ? WHERE id = ? AND user_id = ?",
                (name, subcategory_id, g.user["id"]),
            )
            db.commit()
            flash("Subcategory updated.")
        except DB_INTEGRITY_ERRORS:
            flash("Subcategory already exists for this category.")
        return redirect(url_for("categories"))

    @app.post("/subcategories/<int:subcategory_id>/delete")
    @login_required
    def delete_subcategory(subcategory_id):
        db = get_db()
        subcategory = db.execute(
            """
            SELECT sc.id
            FROM subcategories sc
            JOIN categories c ON c.id = sc.category_id
            WHERE sc.id = ? AND sc.user_id = ? AND c.user_id = ?
            """,
            (subcategory_id, g.user["id"], g.user["id"]),
        ).fetchone()
        if subcategory is None:
            flash("Subcategory not found.")
            return redirect(url_for("categories"))

        linked_expenses = db.execute(
            "SELECT COUNT(*) AS c FROM expenses WHERE subcategory_id = ? AND user_id = ?",
            (subcategory_id, g.user["id"]),
        ).fetchone()["c"]
        if linked_expenses:
            flash("Cannot delete subcategory while expenses still reference it.")
            return redirect(url_for("categories"))

        db.execute("DELETE FROM subcategories WHERE id = ? AND user_id = ?", (subcategory_id, g.user["id"]))
        db.commit()
        flash("Subcategory deleted.")
        return redirect(url_for("categories"))

    @app.route("/categories/<int:category_id>/edit", methods=("GET", "POST"))
    @login_required
    def edit_category(category_id):
        db = get_db()
        category = db.execute(
            "SELECT * FROM categories WHERE id = ? AND user_id = ?", (category_id, g.user["id"])
        ).fetchone()
        if category is None:
            flash("Category not found.")
            return redirect(url_for("categories"))

        if request.method == "POST":
            name = request.form["name"].strip()
            if not name:
                flash("Category name is required.")
                return render_template("category_form.html", category=category)
            try:
                db.execute(
                    "UPDATE categories SET name = ? WHERE id = ? AND user_id = ?",
                    (name, category_id, g.user["id"]),
                )
                db.commit()
                flash("Category updated.")
                return redirect(url_for("categories"))
            except DB_INTEGRITY_ERRORS:
                flash("Category already exists.")

        return render_template("category_form.html", category=category)

    @app.post("/categories/<int:category_id>/delete")
    @login_required
    def delete_category(category_id):
        db = get_db()
        category = db.execute(
            "SELECT id FROM categories WHERE id = ? AND user_id = ?",
            (category_id, g.user["id"]),
        ).fetchone()
        if category is None:
            flash("Category not found.")
            return redirect(url_for("categories"))

        linked_expenses = db.execute(
            """
            SELECT COUNT(*) AS c
            FROM expenses e
            LEFT JOIN subcategories sc ON sc.id = e.subcategory_id
            WHERE e.user_id = ? AND (e.category_id = ? OR sc.category_id = ?)
            """,
            (g.user["id"], category_id, category_id),
        ).fetchone()["c"]
        if linked_expenses:
            flash("Cannot delete category while expenses still reference it.")
            return redirect(url_for("categories"))

        subcategory_rows = db.execute(
            "SELECT id FROM subcategories WHERE category_id = ? AND user_id = ?",
            (category_id, g.user["id"]),
        ).fetchall()
        subcategory_ids = [row["id"] for row in subcategory_rows]

        db.execute("DELETE FROM monthly_budgets WHERE category_id = ?", (category_id,))
        if subcategory_ids:
            placeholders = ",".join("?" for _ in subcategory_ids)
            db.execute(
                f"DELETE FROM monthly_budgets WHERE subcategory_id IN ({placeholders})",
                tuple(subcategory_ids),
            )
        db.execute(
            "DELETE FROM subcategories WHERE category_id = ? AND user_id = ?",
            (category_id, g.user["id"]),
        )
        try:
            db.execute("DELETE FROM categories WHERE id = ? AND user_id = ?", (category_id, g.user["id"]))
            db.commit()
            flash("Category deleted.")
        except DB_INTEGRITY_ERRORS:
            db.rollback()
            flash("Category could not be deleted due to related data.")
        return redirect(url_for("categories"))

    @app.route("/export/csv")
    @login_required
    def export_csv():
        filters = resolve_dashboard_filters(request.args, default_to_current_month=False)
        db = get_db()

        query = """
            SELECT
                e.date,
                e.amount,
                e.paid_by,
                CASE
                    WHEN e.scope = 'shared' THEN 'Shared'
                    WHEN e.scope = 'dk_personal' THEN 'DK Personal'
                    WHEN e.scope = 'yz_personal' THEN 'YZ Personal'
                    ELSE 'Unknown'
                END AS scope_label,
                COALESCE(c.name, 'Uncategorized') AS category,
                sc.name AS subcategory,
                e.vendor,
                e.description,
                e.category_confidence AS confidence,
                e.category_source AS source
            FROM expenses e
            LEFT JOIN categories c ON e.category_id = c.id
            LEFT JOIN subcategories sc ON e.subcategory_id = sc.id
            WHERE {filter_sql} AND {tx_filter_sql}
        """
        query = query.format(filter_sql=filters["filter_sql"], tx_filter_sql=filters["tx_filter_sql"])
        params = list(filters["params"] + filters["tx_params"])

        query += " ORDER BY e.date ASC"
        rows = db.execute(query, tuple(params)).fetchall()

        output = io.StringIO()
        writer = csv.writer(output)
        writer.writerow(["date", "amount", "paid_by", "Scope", "category", "subcategory", "vendor", "description", "confidence", "source"])
        for row in rows:
            writer.writerow(
                [
                    row["date"],
                    row["amount"],
                    row["paid_by"],
                    row["scope_label"],
                    spreadsheet_text(row["category"]),
                    spreadsheet_text(row["subcategory"]),
                    spreadsheet_text(row["vendor"]),
                    spreadsheet_text(row["description"]),
                    row["confidence"],
                    spreadsheet_text(row["source"]),
                ]
            )

        return Response(
            output.getvalue(),
            mimetype="text/csv",
            headers={
                "Content-Disposition": (
                    f"attachment; filename=expenses-{filters['selected_month']}.csv"
                    if filters["selected_month"]
                    else f"attachment; filename=expenses-{filters['start_date'] or 'all'}-{filters['end_date'] or 'all'}.csv"
                )
            },
        )

    @app.post("/import/csv/apply_override")
    @login_required
    def apply_preview_category_override():
        payload = request.get_json(silent=True) or {}
        match_type = (payload.get("match_type") or "vendor").strip()
        match_key = normalize_text(payload.get("match_key", ""))
        category_name = (payload.get("category_name") or "").strip()
        if match_type not in {"vendor", "description"} or not match_key or not category_name:
            return jsonify({"updated_count": 0, "updated_rows": []}), 400

        db = get_db()
        category_rows = db.execute("SELECT id, name FROM categories WHERE user_id = ?", (g.user["id"],)).fetchall()
        available_category_names = [row["name"] for row in category_rows]

        import_id = (payload.get("import_id") or "").strip()
        if not import_id:
            return jsonify({"updated_count": 0, "updated_rows": []}), 400

        records = get_staged_preview_row_records(db, import_id, household_id=g.household_id, user_id=g.user["id"])
        updated_rows = []

        for record in records:
            row = record["row"]
            row_match_key = ""
            if match_type == "vendor":
                row_match_key = row.get("vendor_rule_key") or normalize_text(row.get("vendor_key") or row.get("vendor", ""))
            else:
                row_match_key = row.get("description_rule_key") or extract_pattern(row.get("description", ""))
            if row_match_key != match_key:
                continue

            categorized = categorize_transaction(
                g.user["id"],
                row.get("description", ""),
                row.get("vendor", ""),
                category_name,
                available_category_names,
                db,
            )
            row["category"] = category_name
            row["override_category"] = category_name
            row["subcategory"] = ""
            row.pop("override_subcategory", None)
            row["confidence"] = categorized["confidence"]
            row["confidence_label"] = confidence_label(categorized["confidence"])
            row["suggested_source"] = categorized["source"]
            update_staged_preview_row(db, record["id"], row)
            updated_rows.append(
                {
                    "row_index": row.get("row_index"),
                    "category": category_name,
                    "confidence": categorized["confidence"],
                    "confidence_label": confidence_label(categorized["confidence"]),
                    "source": categorized["source"],
                }
            )

        if updated_rows:
            db.commit()
        return jsonify({"updated_count": len(updated_rows), "updated_rows": updated_rows})

    @app.post("/import/csv/apply_preview_edits")
    @login_required
    def apply_preview_edits():
        import_id = (request.form.get("import_id") or "").strip()
        if not import_id:
            flash("Preview expired. Please re-upload the file.")
            return redirect(url_for("import_csv"))

        show_all = checkbox_flag_from_multidict(request.form, "show_all")
        confirm_show_all = checkbox_flag_from_multidict(request.form, "confirm_show_all")
        low_confidence = checkbox_flag_from_multidict(request.form, "low_confidence")

        db = get_db()
        records = get_staged_preview_row_records(db, import_id, household_id=g.household_id, user_id=g.user["id"])
        if not records:
            flash("Preview expired. Please re-upload the file.")
            return redirect(url_for("import_csv"))

        category_rows = db.execute(
            "SELECT id, name FROM categories WHERE user_id = ? ORDER BY name", (g.user["id"],)
        ).fetchall()
        category_lookup = {normalize_description(row["name"]): row for row in category_rows}
        selected_row_ids = parse_selected_row_ids(request.form.getlist("selected_row_ids"))
        selected_set = set(selected_row_ids)

        for record in records:
            row = record["row"]
            row["selected"] = record["id"] in selected_set if selected_row_ids else bool(record.get("selected", True))
            row_index = row.get("row_index")
            if row_index is None:
                continue

            paid_by_override = normalize_paid_by(request.form.get(f"override_paid_by_{row_index}", row.get("paid_by", "")))
            if paid_by_override:
                row["paid_by"] = paid_by_override
            else:
                row.pop("paid_by", None)

            category_override = (request.form.get(f"override_category_{row_index}", "") or "").strip()
            if category_override:
                matched = category_lookup.get(normalize_description(category_override))
                if matched:
                    row["category"] = matched["name"]
                    row["category_name"] = matched["name"]
                    row["override_category"] = matched["name"]
                    row["category_id"] = matched["id"]
                    row["mapped_category_id"] = matched["id"]
                    if row.get("csv_category_name"):
                        row["csv_category_match_status"] = "mapped"
                else:
                    row["subcategory"] = ""
                    row.pop("override_subcategory", None)
            else:
                row.pop("override_category", None)
                row["subcategory"] = ""
                row.pop("override_subcategory", None)

            subcategory_override = (request.form.get(f"override_subcategory_{row_index}", "") or "").strip()
            if subcategory_override:
                row["subcategory"] = subcategory_override
                row["override_subcategory"] = subcategory_override
            else:
                row.pop("override_subcategory", None)
                if row.get("override_category"):
                    row["subcategory"] = ""

            vendor_override = (request.form.get(f"override_vendor_{row_index}", "") or "").strip()
            if vendor_override:
                update_preview_vendor(row, vendor_override, db)

            update_staged_preview_row(db, record["id"], row)

        db.commit()
        save_import_preview_show_all(g.user["id"], import_id, show_all)

        redirect_args = {"import_id": import_id}
        if show_all:
            redirect_args["show_all"] = "1"
        if confirm_show_all:
            redirect_args["confirm_show_all"] = "1"
        if low_confidence:
            redirect_args["low_confidence"] = "1"
        return redirect(url_for("import_csv", **redirect_args))

    @app.post("/import/preview/selection")
    @login_required
    def import_preview_selection():
        payload = request.get_json(silent=True) or {}
        import_id = (payload.get("import_id") or "").strip()
        try:
            row_id = int(payload.get("row_id"))
        except (TypeError, ValueError):
            return jsonify({"ok": False, "error": "invalid_row_id"}), 400

        if not import_id or row_id <= 0:
            return jsonify({"ok": False, "error": "invalid_payload"}), 400

        db = get_db()
        updated = set_staged_row_selection(
            db,
            import_id,
            row_id,
            bool(payload.get("selected", True)),
            household_id=g.household_id,
            user_id=g.user["id"],
        )
        if updated <= 0:
            return jsonify({"ok": False, "error": "not_found"}), 404
        db.commit()
        return jsonify({"ok": True})

    @app.post("/import/preview/selection/bulk")
    @login_required
    def import_preview_selection_bulk():
        payload = request.get_json(silent=True) or {}
        import_id = (payload.get("import_id") or "").strip()
        if not import_id:
            return jsonify({"ok": False, "error": "invalid_payload"}), 400

        scope = (payload.get("scope") or "all").strip().lower()
        if scope != "all":
            return jsonify({"ok": False, "error": "unsupported_scope"}), 400

        db = get_db()
        updated = bulk_set_staged_selection(
            db,
            import_id,
            bool(payload.get("selected", True)),
            household_id=g.household_id,
            user_id=g.user["id"],
        )
        db.commit()
        return jsonify({"ok": True, "updated": updated})

    @app.post("/import/preview/row_update")
    @login_required
    def import_preview_row_update():
        payload = request.get_json(silent=True) or {}
        import_id = (payload.get("import_id") or "").strip()
        try:
            row_id = int(payload.get("row_id"))
        except (TypeError, ValueError):
            return jsonify({"ok": False, "error": "invalid_row_id"}), 400
        if not import_id or row_id <= 0:
            return jsonify({"ok": False, "error": "invalid_payload"}), 400

        db = get_db()
        staged = db.execute(
            "SELECT id, row_json, selected, amount_override, has_override, import_status, skipped_reason, skipped_details, effective_amount FROM import_staging WHERE id = ? AND import_id = ? AND household_id = ? AND user_id = ?",
            (row_id, import_id, g.household_id, g.user["id"]),
        ).fetchone()
        if staged is None:
            return jsonify({"ok": False, "error": "not_found"}), 404

        try:
            row = json.loads(staged["row_json"])
        except (TypeError, ValueError, json.JSONDecodeError):
            return jsonify({"ok": False, "error": "bad_row"}), 400

        if "vendor" in payload:
            update_preview_vendor(row, payload.get("vendor") or "", db)
        if "paid_by" in payload:
            paid_by = normalize_paid_by(payload.get("paid_by") or "")
            if paid_by:
                row["paid_by"] = paid_by
            else:
                row.pop("paid_by", None)
        if "scope" in payload:
            scope_value = normalize_expense_scope(payload.get("scope") or "", default="")
            if scope_value:
                row["scope"] = scope_value
            else:
                row.pop("scope", None)
        if "override_category" in payload:
            apply_staged_category_override(row, payload.get("override_category") or "")
        if "override_subcategory" in payload:
            subcategory_override = (payload.get("override_subcategory") or "").strip()
            if subcategory_override:
                row["subcategory"] = subcategory_override
                row["override_subcategory"] = subcategory_override
            else:
                row.pop("override_subcategory", None)
                row["subcategory"] = ""

        if "date" in payload:
            date_value = (payload.get("date") or "").strip()
            parsed_date = parse_transaction_date(date_value)
            if parsed_date is None:
                return jsonify({"ok": False, "error": "invalid_date"}), 400
            row["date"] = parsed_date.date().isoformat()

        if "amount_override" in payload:
            raw_override = payload.get("amount_override")
            if raw_override in (None, ""):
                row["amount_override"] = None
            else:
                parsed_override = parse_money(str(raw_override))
                if parsed_override is None:
                    return jsonify({"ok": False, "error": "invalid_amount_override"}), 400
                row["amount_override"] = round(parsed_override, 2)
            if row.get("amount_override") is not None:
                row["amount"] = row["amount_override"]

        update_staged_preview_row(db, row_id, row)
        db.commit()
        return jsonify({"ok": True, "row": row})

    @app.post("/import/preview/category_selected")
    @login_required
    def import_preview_category_selected():
        payload = request.get_json(silent=True) or {}
        import_id = (payload.get("import_id") or "").strip()
        if not import_id:
            return jsonify({"ok": False, "error": "invalid_payload"}), 400

        category_id_raw = (payload.get("category_id") or "").strip()
        selected_category_name = ""
        selected_category_id = None

        db = get_db()
        if category_id_raw:
            try:
                selected_category_id = int(category_id_raw)
            except (TypeError, ValueError):
                return jsonify({"ok": False, "error": "invalid_category"}), 400

            category = db.execute(
                "SELECT id, name FROM categories WHERE id = ? AND user_id = ?",
                (selected_category_id, g.user["id"]),
            ).fetchone()
            if not category:
                return jsonify({"ok": False, "error": "category_not_found"}), 404
            selected_category_name = category["name"]

        staged_rows = db.execute(
            """
            SELECT id, row_json FROM import_staging
            WHERE import_id = ? AND household_id = ? AND user_id = ? AND selected = 1
            ORDER BY id
            """,
            (import_id, g.household_id, g.user["id"]),
        ).fetchall()
        if not staged_rows:
            return jsonify({"ok": False, "error": "no_selected_rows"}), 400

        updated = 0
        for staged_row in staged_rows:
            row = json.loads(staged_row["row_json"])
            apply_staged_category_override(row, selected_category_name, selected_category_id)
            update_staged_preview_row(db, staged_row["id"], row)
            updated += 1

        db.commit()
        return jsonify({"ok": True, "updated": updated, "category": selected_category_name})

    @app.post("/import/preview/action")
    @login_required
    def import_preview_action():
        import_id = (request.form.get("import_id") or "").strip()
        action = (request.form.get("action") or "").strip()
        show_all = checkbox_flag_from_multidict(request.form, "show_all")
        confirm_show_all = checkbox_flag_from_multidict(request.form, "confirm_show_all")
        low_confidence = checkbox_flag_from_multidict(request.form, "low_confidence")

        redirect_args = {"import_id": import_id}
        if show_all:
            redirect_args["show_all"] = "1"
        if confirm_show_all:
            redirect_args["confirm_show_all"] = "1"
        if low_confidence:
            redirect_args["low_confidence"] = "1"

        if not import_id:
            flash("Preview expired. Please re-upload the file.")
            return redirect(url_for("import_csv"))

        selected_row_ids = parse_selected_row_ids(request.form.getlist("selected_row_ids"))
        if not selected_row_ids:
            flash("Please select at least one row first.")
            return redirect(url_for("import_csv", **redirect_args))

        db = get_db()
        placeholders = ",".join(["?"] * len(selected_row_ids))
        staged_rows = db.execute(
            f"""
            SELECT id, row_json FROM import_staging
            WHERE import_id = ? AND household_id = ? AND user_id = ? AND id IN ({placeholders})
            ORDER BY id
            """,
            (import_id, g.household_id, g.user["id"], *selected_row_ids),
        ).fetchall()
        if not staged_rows:
            flash("No selected rows were found in this preview.")
            return redirect(url_for("import_csv", **redirect_args))

        try:
            if action == "apply_paid_by_selected":
                paid_by_value = normalize_paid_by(request.form.get("paid_by_value") or request.form.get("import_default_paid_by") or "")
                if not paid_by_value:
                    flash("Choose a Paid by value before applying.")
                    return redirect(url_for("import_csv", **redirect_args))

                for staged_row in staged_rows:
                    row = json.loads(staged_row["row_json"])
                    row["paid_by"] = paid_by_value
                    update_staged_preview_row(db, staged_row["id"], row)

                db.commit()
                flash(f"Updated Paid by for {len(staged_rows)} rows.")

            elif action == "apply_category_selected":
                category_id_raw = (request.form.get("category_id") or "").strip()
                selected_category_name = ""
                selected_category_id = None

                if category_id_raw:
                    try:
                        selected_category_id = int(category_id_raw)
                    except ValueError:
                        flash("Invalid category selection.")
                        return redirect(url_for("import_csv", **redirect_args))

                    category = db.execute(
                        "SELECT id, name FROM categories WHERE id = ? AND user_id = ?",
                        (selected_category_id, g.user["id"]),
                    ).fetchone()
                    if not category:
                        flash("Selected category was not found.")
                        return redirect(url_for("import_csv", **redirect_args))
                    selected_category_name = category["name"]

                for staged_row in staged_rows:
                    row = json.loads(staged_row["row_json"])
                    apply_staged_category_override(row, selected_category_name, selected_category_id)
                    update_staged_preview_row(db, staged_row["id"], row)

                db.commit()
                flash(f"Updated Category for {len(staged_rows)} rows.")
            else:
                flash("Unknown bulk action.")
        except (TypeError, ValueError, json.JSONDecodeError) as exc:
            db.rollback()
            flash(f"Could not update selected rows: {exc}")

        return redirect(url_for("import_csv", **redirect_args))

    @app.route("/import/csv", methods=("GET", "POST"))
    @login_required
    def import_csv():
        default_mapping = {"date": "", "description": "", "vendor": "", "amount": "", "debit": "", "credit": "", "category": "", "subcategory": "", "paid_by": "", "scope": ""}
        import_results = None
        skipped_result_rows = []
        saved_payload = get_saved_csv_mapping_for_user(g.user["id"])
        saved_mapping = mapping_from_payload(saved_payload)

        if request.method == "POST":
            action = request.form.get("action", "preview")
            import_default_paid_by = normalize_paid_by(request.form.get("import_default_paid_by", ""))

            if action == "apply_all_mappings":
                import_id = (request.form.get("import_id") or "").strip()
                if not import_id:
                    flash("Preview expired. Please re-upload the file.")
                    return redirect(url_for("import_csv"))

                db = get_db()
                records = get_staged_preview_row_records(db, import_id, household_id=g.household_id, user_id=g.user["id"])
                if not records:
                    flash("Preview expired. Please re-upload the file.")
                    return redirect(url_for("import_csv"))

                category_rows = db.execute(
                    "SELECT id, name FROM categories WHERE user_id = ? ORDER BY name", (g.user["id"],)
                ).fetchall()
                categories_by_id = {row["id"]: row["name"] for row in category_rows}
                mapping_by_category_name = {}
                for key, value in request.form.items():
                    if not key.startswith("map_unknown::"):
                        continue
                    csv_name = normalize_csv_category_name(key.split("::", 1)[1])
                    apply_all = request.form.get(f"apply_unknown_all::{csv_name}") == "1"
                    if not apply_all:
                        continue
                    try:
                        category_id = int((value or "").strip())
                    except (TypeError, ValueError):
                        continue
                    if category_id not in categories_by_id:
                        continue
                    mapping_by_category_name[csv_name] = {"id": category_id, "name": categories_by_id[category_id]}

                if not mapping_by_category_name:
                    flash("No category mappings were selected.")
                    return redirect(url_for("import_csv", import_id=import_id))

                updated_rows = 0
                for record in records:
                    row = record["row"]
                    csv_name = normalize_csv_category_name(row.get("csv_category_name", ""))
                    mapped = mapping_by_category_name.get(csv_name)
                    if not mapped:
                        continue
                    row["category"] = mapped["name"]
                    row["category_name"] = mapped["name"]
                    row["category_id"] = mapped["id"]
                    row["mapped_category_id"] = mapped["id"]
                    row["override_category"] = mapped["name"]
                    row["csv_category_name"] = csv_name
                    row["csv_category_match_status"] = "mapped"
                    update_staged_preview_row(db, record["id"], row)
                    updated_rows += 1

                db.commit()
                flash(f"Applied mappings to {updated_rows} row(s).")
                return redirect(url_for("import_csv", import_id=import_id))

            if action in {"confirm", "import_skipped_selected"}:
                import_id = request.form.get("import_id", "") or request.form.get("preview_id", "")
                db = get_db()
                if action == "confirm":
                    selected_row_ids = parse_selected_row_ids(request.form.getlist("selected_row_ids"))
                    selected_row_ids_submitted = (
                        request.form.get("selected_row_ids_submitted") == "1"
                        or "selected_row_ids" in request.form
                    )
                    if selected_row_ids_submitted:
                        displayed_ids = (set(parse_selected_row_ids(request.form.getlist("displayed_row_ids")))
                                         if "displayed_row_ids" in request.form else None)
                        update_staged_selection(db, import_id, selected_row_ids, household_id=g.household_id,
                                                user_id=g.user["id"], displayed_ids=displayed_ids)
                        db.commit()
                    reset_staged_row_outcomes(db, import_id, household_id=g.household_id, user_id=g.user["id"])
                    db.commit()

                records = get_staged_preview_row_records(db, import_id, household_id=g.household_id, user_id=g.user["id"])
                if not records:
                    flash("Preview expired. Please re-upload the file.")
                    return redirect(url_for("import_csv"))

                preview_count = len(records)
                imported_count = 0
                skipped_duplicates = 0
                skipped_invalid = 0
                skipped_payments_transfers = 0
                skipped_unselected = 0
                skipped_missing_paid_by = 0

                category_rows = db.execute(
                    "SELECT id, name FROM categories WHERE user_id = ?", (g.user["id"],)
                ).fetchall()
                categories_by_id = {row["id"]: row["name"] for row in category_rows}
                category_rows_by_name = {normalize_description(row["name"]): row for row in category_rows}
                category_id_lookup = {normalize_description(row["name"]): row["id"] for row in category_rows}
                available_category_names = [row["name"] for row in category_rows]
                learned_rule_keys = set()

                rows_updated_from_form = False
                for index, record in enumerate(records):
                    row = record["row"]
                    row_index = row.get("row_index", index)
                    category_key = f"override_category_{row_index}"
                    subcategory_key = f"override_subcategory_{row_index}"
                    scope_key = f"override_scope_{row_index}"
                    if (
                        category_key not in request.form
                        and subcategory_key not in request.form
                        and scope_key not in request.form
                    ):
                        continue

                    category_override = (request.form.get(category_key, "") or "").strip()
                    if category_override:
                        matched = category_rows_by_name.get(normalize_description(category_override))
                        if matched:
                            row["category"] = matched["name"]
                            row["category_name"] = matched["name"]
                            row["override_category"] = matched["name"]
                            row["category_id"] = matched["id"]
                            row["mapped_category_id"] = matched["id"]
                            if row.get("csv_category_name"):
                                row["csv_category_match_status"] = "mapped"
                        else:
                            row["override_category"] = category_override
                            row["category"] = category_override
                            row["subcategory"] = ""
                            row.pop("override_subcategory", None)
                    else:
                        row.pop("override_category", None)
                        row["subcategory"] = ""
                        row.pop("override_subcategory", None)

                    subcategory_override = (request.form.get(subcategory_key, "") or "").strip()
                    if subcategory_override:
                        row["subcategory"] = subcategory_override
                        row["override_subcategory"] = subcategory_override
                    else:
                        row.pop("override_subcategory", None)

                    scope_override = normalize_expense_scope(request.form.get(scope_key, "") or "", default="")
                    if scope_override:
                        row["scope"] = scope_override
                    else:
                        row.pop("scope", None)

                    update_staged_preview_row(db, record["id"], row)
                    rows_updated_from_form = True

                if rows_updated_from_form:
                    db.commit()

                raw_default_paid_by = request.form.get("import_default_paid_by")
                default_paid_by = normalize_paid_by(raw_default_paid_by or "")
                has_paid_by_overrides = any(key.startswith("override_paid_by_") for key in request.form.keys())
                if raw_default_paid_by is None and not has_paid_by_overrides:
                    default_paid_by = "DK"

                selected_override_ids = set(parse_selected_row_ids(request.form.getlist("selected_skipped_row_ids")))
                if action == "import_skipped_selected" and not selected_override_ids:
                    flash("No skipped rows were selected.")
                    return redirect(url_for("import_csv", import_id=import_id))

                selected_count = 0
                uncategorized_unmapped_count = 0
                for index, record in enumerate(records):
                    row = record["row"]
                    row_index = row.get("row_index", index)
                    staging_id = record["id"]
                    is_selected = bool(record.get("selected", True))
                    is_override_selected = staging_id in selected_override_ids

                    if action == "confirm" and not is_selected:
                        skipped_unselected += 1
                        set_staged_row_outcome(db, staging_id, "skipped", "unselected", "Row was not selected for import.")
                        continue
                    if action == "import_skipped_selected" and (not is_override_selected or record.get("import_status") != "skipped"):
                        continue

                    selected_count += 1
                    override = (row.get("override_category", "") or "").strip()
                    paid_by_override = normalize_paid_by(
                        request.form.get(f"override_paid_by_{row_index}", "") or row.get("paid_by", "") or default_paid_by
                    )
                    vendor_override = (request.form.get(f"override_vendor_{row_index}", "") or "").strip()
                    if vendor_override:
                        row["vendor"] = vendor_override
                    elif not row.get("vendor"):
                        row["vendor"] = derive_vendor(row.get("description", ""))
                    if override:
                        row["category"] = override
                    row["paid_by"] = paid_by_override

                    amount_override = parse_money(str(row.get("amount_override"))) if row.get("amount_override") not in (None, "") else None
                    normalized_amount, amount_classification = normalize_amount_for_confirm(row, amount_override=amount_override)
                    if normalized_amount is None:
                        skipped_invalid += 1
                        set_staged_row_outcome(db, staging_id, "skipped", "missing_amount", "Amount is missing or invalid.")
                        continue
                    row_source_type = row.get("source_type") or "bank"
                    row["amount"] = normalized_amount
                    row["amount_classification"] = amount_classification

                    parsed_date = parse_transaction_date(row.get("date", ""))
                    if parsed_date is None:
                        skipped_invalid += 1
                        set_staged_row_outcome(db, staging_id, "skipped", "invalid_date", "Date is missing or invalid.", effective_amount=normalized_amount)
                        continue
                    row["date"] = parsed_date.date().isoformat()

                    if row.get("amount", 0) < 0 and not paid_by_override:
                        skipped_invalid += 1
                        skipped_missing_paid_by += 1
                        set_staged_row_outcome(db, staging_id, "skipped", "validation_error", "Paid by is required for spending rows.", effective_amount=normalized_amount)
                        continue

                    category_id = None
                    subcategory_id = None
                    assigned_category = ""
                    categorized = {"confidence": 25, "source": "unknown"}

                    if override:
                        assigned_category = pick_existing_category(override, available_category_names)
                        if assigned_category:
                            category_id = category_id_lookup.get(normalize_description(assigned_category))
                            categorized = {"confidence": 100, "source": "import_override"}
                    if not category_id:
                        staged_category_id = row.get("mapped_category_id") if row.get("mapped_category_id") is not None else row.get("category_id")
                        try:
                            staged_category_id = int(staged_category_id) if staged_category_id not in (None, "") else None
                        except (TypeError, ValueError):
                            staged_category_id = None
                        if staged_category_id and staged_category_id in categories_by_id:
                            category_id = staged_category_id
                            assigned_category = categories_by_id[staged_category_id]
                            categorized = {"confidence": 100, "source": "csv_mapped"}

                    if not category_id and row.get("csv_category_name"):
                        categorized = {"confidence": 25, "source": "unknown_csv_category"}
                        uncategorized_unmapped_count += 1
                    elif not category_id and "auto_category" in row and not vendor_override:
                        assigned_category = row.get("auto_category", "")
                        category_id = category_id_lookup.get(normalize_description(assigned_category))
                        categorized = {"confidence": row["confidence"], "source": row["suggested_source"]}
                    elif not category_id:
                        categorized_full = categorize_transaction(
                            g.user["id"],
                            row.get("description", ""),
                            row.get("vendor", ""),
                            row.get("csv_category_name", row.get("category", "")),
                            available_category_names,
                            db,
                        )
                        assigned_category = categorized_full["category"]
                        categorized = categorized_full
                        if assigned_category:
                            category_id = category_id_lookup.get(normalize_description(assigned_category))

                    selected_subcategory = (row.get("override_subcategory") or row.get("subcategory") or "").strip()
                    if selected_subcategory and category_id:
                        subcategory_row = db.execute(
                            "SELECT id FROM subcategories WHERE user_id = ? AND category_id = ? AND LOWER(name) = LOWER(?)",
                            (g.user["id"], category_id, selected_subcategory),
                        ).fetchone()
                        if subcategory_row:
                            subcategory_id = subcategory_row["id"]

                    is_personal = assigned_category == "Personal"
                    is_transfer = is_transfer_transaction(row.get("description", ""), assigned_category)

                    row_scope = resolve_import_scope(row.get("scope", ""), assigned_category, row.get("paid_by", ""))

                    txn_hash = build_transaction_hash(
                        g.household_id,
                        row.get("date", ""),
                        row.get("amount"),
                        row.get("vendor", ""),
                        row.get("description", ""),
                        row_source_type,
                    )
                    if action == "import_skipped_selected":
                        txn_hash = hashlib.sha256(f"{import_id}|override|{staging_id}".encode("utf-8")).hexdigest()

                    result = db.insert_ignore(
                        "expenses",
                        [
                            "user_id", "household_id", "date", "amount", "category_id", "subcategory_id", "description", "vendor", "paid_by",
                            "scope", "is_transfer", "is_personal", "category_confidence", "category_source", "tags", "txn_hash",
                        ],
                        [
                            g.user["id"],
                            g.household_id,
                            row["date"],
                            row["amount"],
                            category_id,
                            subcategory_id,
                            row["description"],
                            row.get("vendor", "") or derive_vendor(row.get("description", "")),
                            row.get("paid_by", ""),
                            row_scope,
                            1 if is_transfer else 0,
                            1 if is_personal else 0,
                            categorized["confidence"],
                            categorized["source"],
                            json.dumps(row.get("tags") or derive_tags(row.get("description", ""))),
                            txn_hash,
                        ],
                        ["household_id", "txn_hash"],
                    )
                    if result.rowcount <= 0:
                        skipped_duplicates += 1
                        set_staged_row_outcome(db, staging_id, "skipped", "duplicate", "Duplicate transaction hash matched an existing transaction.", effective_amount=normalized_amount)
                        continue

                    set_staged_row_outcome(db, staging_id, "inserted", "", "", effective_amount=normalized_amount)
                    update_staged_preview_row(db, staging_id, row)

                    if override and category_id and normalize_description(override) != normalize_description(
                        row.get("auto_category", "")
                    ):
                        vendor_pattern = extract_pattern(row.get("vendor", ""), max_words=4)
                        description_pattern = extract_pattern(row.get("description", ""))
                        rule_identity = (vendor_pattern, description_pattern, category_id)
                        if rule_identity not in learned_rule_keys:
                            learn_rule(g.user["id"], row.get("description", ""), row.get("vendor", ""), category_id, "import_override")
                            learned_rule_keys.add(rule_identity)
                    imported_count += 1

                mapping = {
                    "date": request.form.get("map_date", ""),
                    "description": request.form.get("map_description", ""),
                    "vendor": request.form.get("map_vendor", ""),
                    "amount": request.form.get("map_amount", ""),
                    "debit": request.form.get("map_debit", ""),
                    "credit": request.form.get("map_credit", ""),
                    "category": request.form.get("map_category", ""),
                    "subcategory": request.form.get("map_subcategory", ""),
                    "paid_by": request.form.get("map_paid_by", ""),
                    "scope": request.form.get("map_scope", ""),
                }
                detected_format = request.form.get("detected_format", "manual")
                has_header = request.form.get("has_header", "0") == "1"
                save_csv_mapping_for_user(g.user["id"], mapping, has_header, detected_format, file_signature=request.form.get("file_signature", ""))

                summary = {
                    "preview_total_rows": preview_count,
                    "selected_rows": selected_count,
                    "inserted_rows": imported_count,
                    "skipped_unselected": skipped_unselected,
                    "skipped_duplicates": skipped_duplicates,
                    "skipped_invalid": skipped_invalid,
                    "skipped_other": skipped_payments_transfers,
                }
                log_audit("import", details=summary, db=db)
                db.commit()
                save_import_preview_state(g.user["id"], [], preview_id=import_id)

                if action == "import_skipped_selected":
                    flash(f"Imported {imported_count} previously skipped row(s).")
                    return redirect(url_for("import_csv", import_id=import_id))

                flash(f"Imported {imported_count} transaction(s).")
                flash(
                    f"Preview rows: {preview_count} · Selected: {selected_count} · Inserted: {imported_count} · "
                    f"Skipped unselected: {skipped_unselected} · Skipped duplicates: {skipped_duplicates} · "
                    f"Skipped invalid: {skipped_invalid} · Skipped payments/transfers: {skipped_payments_transfers}."
                )
                if uncategorized_unmapped_count:
                    flash(f"{uncategorized_unmapped_count} rows imported as Uncategorized because CSV categories were not mapped.")
                if skipped_missing_paid_by:
                    flash("Cannot import spending rows with missing Paid by. Fill missing values and confirm again.")
                return redirect(url_for("import_csv", import_id=import_id))

            file = request.files.get("csv_file")
            if not file or not file.filename:
                flash("Choose a statement file to preview.")
                return redirect(url_for("import_csv"))
            try:
                rows, worksheet = read_transactions(file, request.form.get("worksheet", ""))
            except UploadError as exc:
                flash(str(exc))
                return redirect(url_for("import_csv"))

            has_header, inferred_mapping, header_row_index = detect_header_and_mapping(rows)
            detected_format = "header" if has_header else "headerless"
            columns = rows[header_row_index] if has_header else [f"Column {i + 1}" for i in range(len(rows[0]))]
            source_name = f"{file.filename}/{worksheet}" if worksheet else file.filename
            file_signature = build_file_signature(source_name, rows[header_row_index] if has_header else [])
            saved_payload = get_saved_csv_mapping_for_user(g.user["id"], file_signature=file_signature)
            saved_mapping = mapping_from_payload(saved_payload)

            amex_mapping = detect_amex_headered_mapping(rows, header_row_index) if has_header else None
            explicit_mapping = {field: request.form.get(f"map_{field}", "") for field in default_mapping}
            # The browser shows the previous preview's column names. They only describe that layout.
            form_signature = request.form.get("mapping_signature")
            if form_signature is not None and (form_signature != file_signature or request.form.get("use_column_mapping") != "1"):
                explicit_mapping = {}
            mapping = dict(amex_mapping or inferred_mapping)
            cibc_mapping = detect_cibc_headerless_mapping(rows) if not has_header else None
            if cibc_mapping:
                mapping.update(cibc_mapping)
                detected_format = "cibc_headerless"
            elif amex_mapping:
                detected_format = "headered"

            if not cibc_mapping:
                mapping.update({field: value for field, value in saved_mapping.items() if value != ""})
            mapping.update({field: value for field, value in explicit_mapping.items() if value != ""})
            if form_signature == file_signature and request.form.get("use_column_mapping") == "1":
                mapping = {field: request.form.get(f"map_{field}", "") for field in default_mapping}

            data_rows = rows[(header_row_index + 1):] if has_header else rows

            def _valid_column_index(value):
                if value is None or value == "":
                    return False
                try:
                    idx = int(value)
                except (TypeError, ValueError):
                    return False
                return 0 <= idx < len(columns)

            debit_col = mapping.get("debit", "")
            credit_col = mapping.get("credit", "")
            if debit_col != "" or credit_col != "":
                if not _valid_column_index(debit_col) or not _valid_column_index(credit_col) or debit_col == credit_col:
                    flash("Invalid debit/credit mapping. Choose two different valid columns.")
                    return render_template(
                        "import_csv.html",
                        preview_rows=[],
                        mapping=mapping,
                        columns=columns,
                        categories=[],
                        preview_id="",
                        detected_mode=None,
                        has_header=has_header,
                        detected_format=detected_format,
                        auto_mapping_applied=False,
                        header_row_index=header_row_index if has_header else None,
                        skipped_rows=0,
                        parse_diagnostics={},
                        auto_mapped_fields={},
                        file_signature=file_signature,
                        import_default_paid_by=import_default_paid_by,
                        show_all_rows=False,
                        displayed_rows_count=0,
                        total_rows_count=0,
                        show_all_warning_threshold=IMPORT_PREVIEW_SHOW_ALL_WARNING_THRESHOLD,
                        requires_show_all_confirmation=False,
                        low_confidence_filter=False,
                        unknown_category_rows=[],
                        skip_payments=request.form.get("skip_payments") == "1",
                    )

            if any(value != "" and not _valid_column_index(value) for value in mapping.values()):
                flash("A mapped column is outside this file. Choose the file again and review its columns.")
                return redirect(url_for("import_csv"))

            bank_type = detect_bank_type(rows[header_row_index] if has_header else [])
            if bank_type == "amex":
                data_rows = amex_statement_rows(data_rows, rows[header_row_index], mapping)
            source_type = infer_import_source_type(bank_type, mapping)
            skip_payments = request.form.get("skip_payments") == "1"
            parsed_rows, diagnostics = parse_csv_transactions(
                data_rows,
                mapping,
                g.user["id"],
                bank_type=bank_type,
                skip_payments=skip_payments,
                source_type=source_type,
            )
            for row in parsed_rows:
                if not row.get("paid_by"):
                    row["paid_by"] = import_default_paid_by
            db = get_db()
            cleanup_expired_import_staging(db)
            category_rows = db.execute(
                "SELECT id, name FROM categories WHERE user_id = ? ORDER BY name", (g.user["id"],)
            ).fetchall()
            category_lookup = {normalize_description(row["name"]): row for row in category_rows}
            available_category_names = [row["name"] for row in category_rows]
            subcategory_suggestions = build_preview_subcategory_suggestions(db, g.user["id"])
            subcategory_options_by_category = build_subcategory_options_by_category(db, g.user["id"])
            for row in parsed_rows:
                suggest_import_category(row, available_category_names, db)

                csv_category_name, csv_matched_category_id, csv_match_status = resolve_csv_category_mapping(
                    row.get("csv_category_name", ""), category_lookup
                )
                row["csv_category_name"] = csv_category_name
                row["csv_category_match_status"] = csv_match_status

                if csv_match_status == "matched":
                    row.update(suggested_source="csv_mapped", confidence=100, confidence_label=confidence_label(100))
                    matched_name = category_lookup[normalize_description(csv_category_name)]["name"]
                    row["category"] = matched_name
                    row["category_name"] = matched_name
                    row["category_id"] = csv_matched_category_id
                    row["mapped_category_id"] = csv_matched_category_id
                elif csv_match_status == "unknown":
                    row["category"] = ""
                    row["category_name"] = ""
                    row["category_id"] = None
                    row["mapped_category_id"] = None
                    row["suggested_source"] = "unknown_csv_category"
                    row["confidence"] = 25
                    row["confidence_label"] = confidence_label(25)
                else:
                    resolved_category = row["auto_category"]
                    row["category"] = resolved_category
                    row["category_name"] = resolved_category
                    row["category_id"] = None
                    row["mapped_category_id"] = None

                imported_subcategory = (row.get("csv_subcategory_name") or "").strip()
                valid_subcategories = subcategory_options_by_category.get(row.get("category", ""), [])
                if imported_subcategory and imported_subcategory in valid_subcategories:
                    row["subcategory"] = imported_subcategory
                elif imported_subcategory:
                    row["subcategory"] = ""
                else:
                    row["subcategory"] = resolve_preview_subcategory(row, subcategory_suggestions)

            import_id = str(uuid.uuid4())
            show_all_requested = checkbox_flag_from_multidict(request.form, "show_all_rows")
            requires_show_all_confirmation = len(parsed_rows) > IMPORT_PREVIEW_SHOW_ALL_WARNING_THRESHOLD
            show_all_confirmed = checkbox_flag_from_multidict(request.form, "confirm_show_all")
            show_all = show_all_requested
            if requires_show_all_confirmation and show_all_requested and not show_all_confirmed:
                show_all = False
                flash("This preview has more than 500 rows. Check 'Confirm show all rows' to render all rows.")
            save_import_preview_show_all(g.user["id"], import_id, show_all)
            stage_import_preview_rows(db, import_id, parsed_rows, household_id=g.household_id, user_id=g.user["id"])
            db.commit()
            save_import_preview_state(g.user["id"], [], preview_id=import_id)
            staged_rows = get_staged_preview_rows(db, import_id, household_id=g.household_id, user_id=g.user["id"])
            preview_rows, displayed_rows_count, total_rows_count = preview_rows_for_display(staged_rows, show_all=show_all)
            unknown_category_rows = build_unknown_category_rows(staged_rows)
            def mapped_column_name(field):
                value = mapping.get(field, "")
                if value == "":
                    return None
                try:
                    idx = int(value)
                except (TypeError, ValueError):
                    return value
                return columns[idx] if 0 <= idx < len(columns) else None

            auto_mapped_fields = {
                "date": mapped_column_name("date"),
                "description": mapped_column_name("description"),
                "amount": mapped_column_name("amount"),
                "vendor": mapped_column_name("vendor"),
                "debit": mapped_column_name("debit"),
                "credit": mapped_column_name("credit"),
                "paid_by": mapped_column_name("paid_by"),
                "scope": mapped_column_name("scope"),
            }

            save_csv_mapping_for_user(g.user["id"], mapping, has_header, detected_format, file_signature=file_signature)

            return render_template(
                "import_csv.html",
                worksheet=worksheet,
                totals=statement_totals(staged_rows),
                filename=file.filename,
                preview_rows=preview_rows,
                mapping=mapping,
                columns=columns,
                categories=category_rows,
                subcategory_options_by_category=build_subcategory_options_by_category(db, g.user["id"]),
                preview_id=import_id,
                detected_mode="headered" if has_header else "headerless",
                has_header=has_header,
                detected_format=detected_format,
                auto_mapping_applied=(detected_format == "cibc_headerless"),
                header_row_index=header_row_index if has_header else None,
                skipped_rows=diagnostics.get("skipped_rows", 0),
                parse_diagnostics=diagnostics,
                skip_payments=skip_payments,
                auto_mapped_fields=auto_mapped_fields,
                file_signature=file_signature,
                import_default_paid_by=import_default_paid_by,
                show_all_rows=show_all,
                show_all_requested_rows=show_all_requested,
                confirm_show_all_rows=show_all_confirmed,
                displayed_rows_count=displayed_rows_count,
                total_rows_count=total_rows_count,
                show_all_warning_threshold=IMPORT_PREVIEW_SHOW_ALL_WARNING_THRESHOLD,
                requires_show_all_confirmation=requires_show_all_confirmation,
                low_confidence_filter=False,
                unknown_category_rows=unknown_category_rows,
                import_results=import_results,
                skipped_result_rows=skipped_result_rows,
            )

        import_id = (request.args.get("import_id") or "").strip()
        if import_id:
            db = get_db()
            parsed_rows = get_staged_preview_rows(db, import_id, household_id=g.household_id, user_id=g.user["id"])
            if not parsed_rows:
                flash("Preview expired. Please re-upload the file.")
                return redirect(url_for("import_csv"))

            show_all_requested = get_import_preview_show_all(g.user["id"], import_id)
            show_all_rows_param = (
                checkbox_flag_from_multidict(request.args, "show_all_rows")
                if "show_all_rows" in request.args
                else None
            )
            show_all_values = request.args.getlist("show_all")
            show_all_param = show_all_values[-1] if show_all_values else None
            low_confidence_filter = checkbox_flag_from_multidict(request.args, "low_confidence")
            if show_all_rows_param is not None:
                show_all_requested = show_all_rows_param
            elif show_all_param is not None:
                show_all_requested = show_all_param == "1"

            requires_show_all_confirmation = len(parsed_rows) > IMPORT_PREVIEW_SHOW_ALL_WARNING_THRESHOLD
            confirm_show_all = checkbox_flag_from_multidict(request.args, "confirm_show_all")
            show_all = show_all_requested
            if requires_show_all_confirmation and show_all_requested and not confirm_show_all:
                show_all = False
                flash("This preview has more than 500 rows. Check 'Confirm show all rows' to render all rows.")

            save_import_preview_show_all(g.user["id"], import_id, show_all)
            preview_rows, displayed_rows_count, total_rows_count = preview_rows_for_display(parsed_rows, show_all=show_all)
            unknown_category_rows = build_unknown_category_rows(parsed_rows)
            category_rows = db.execute(
                "SELECT id, name FROM categories WHERE user_id = ? ORDER BY name", (g.user["id"],)
            ).fetchall()
            result_records = [row for row in parsed_rows if row.get("import_status") in {"inserted", "skipped"}]
            skipped_result_rows = [row for row in result_records if row.get("import_status") == "skipped"]
            import_results = None
            if result_records:
                import_results = {
                    "inserted": len([row for row in result_records if row.get("import_status") == "inserted"]),
                    "skipped": len(skipped_result_rows),
                }

            return render_template(
                "import_csv.html",
                preview_rows=preview_rows,
                totals=statement_totals(parsed_rows),
                mapping=saved_mapping or default_mapping,
                columns=placeholder_columns_from_mapping(saved_mapping),
                categories=category_rows,
                subcategory_options_by_category=build_subcategory_options_by_category(db, g.user["id"]),
                preview_id=import_id,
                detected_mode="staged",
                has_header=saved_payload.get("has_header", False),
                detected_format=saved_payload.get("detected_format", ""),
                auto_mapping_applied=False,
                header_row_index=None,
                skipped_rows=0,
                parse_diagnostics={},
                skip_payments=False,
                auto_mapped_fields={},
                file_signature=saved_payload.get("file_signature", ""),
                import_default_paid_by="",
                show_all_rows=show_all,
                show_all_requested_rows=show_all_requested,
                confirm_show_all_rows=confirm_show_all,
                displayed_rows_count=displayed_rows_count,
                total_rows_count=total_rows_count,
                show_all_warning_threshold=IMPORT_PREVIEW_SHOW_ALL_WARNING_THRESHOLD,
                requires_show_all_confirmation=requires_show_all_confirmation,
                low_confidence_filter=low_confidence_filter,
                unknown_category_rows=unknown_category_rows,
                import_results=import_results,
                skipped_result_rows=skipped_result_rows,
            )

        return render_template(
            "import_csv.html",
            preview_rows=[],
            mapping=saved_mapping or default_mapping,
            columns=placeholder_columns_from_mapping(saved_mapping),
            categories=[],
            subcategory_options_by_category={},
            preview_id="",
            detected_mode=None,
            has_header=saved_payload.get("has_header", False),
            detected_format=saved_payload.get("detected_format", ""),
            auto_mapping_applied=False,
            header_row_index=None,
            skipped_rows=0,
            parse_diagnostics={},
            skip_payments=False,
            auto_mapped_fields={},
            file_signature=saved_payload.get("file_signature", ""),
            import_default_paid_by="",
            show_all_rows=False,
            show_all_requested_rows=False,
            confirm_show_all_rows=False,
            displayed_rows_count=0,
            total_rows_count=0,
            show_all_warning_threshold=IMPORT_PREVIEW_SHOW_ALL_WARNING_THRESHOLD,
            requires_show_all_confirmation=False,
            low_confidence_filter=False,
            unknown_category_rows=[],
            import_results=None,
            skipped_result_rows=[],
        )

    @app.route("/rules")
    @login_required
    def rules():
        db = get_db()
        rules = db.execute(
            """
            SELECT cr.id, cr.key_type, cr.pattern, cr.hits, cr.last_used_at, cr.source,
                   COALESCE(cr.enabled, cr.is_enabled, 1) as is_enabled,
                   COALESCE(cr.category, c.name) as category
            FROM category_rules cr
            LEFT JOIN categories c ON c.id = cr.category_id
            WHERE cr.user_id = ?
            ORDER BY cr.priority ASC, cr.hits DESC, cr.id DESC
            """,
            (g.user["id"],),
        ).fetchall()
        categories = db.execute(
            "SELECT id, name FROM categories WHERE user_id = ? ORDER BY name", (g.user["id"],)
        ).fetchall()
        return render_template("rules.html", rules=rules, categories=categories)

    @app.post("/rules/<int:rule_id>/delete")
    @login_required
    def delete_rule(rule_id):
        db = get_db()
        db.execute("DELETE FROM category_rules WHERE id = ? AND user_id = ?", (rule_id, g.user["id"]))
        db.commit()
        flash("Rule deleted.")
        return redirect(url_for("rules"))

    @app.post("/rules/<int:rule_id>/update")
    @login_required
    def update_rule(rule_id):
        db = get_db()
        category_id = request.form.get("category_id")
        is_enabled = 1 if request.form.get("is_enabled") == "1" else 0
        category = db.execute(
            "SELECT id, name FROM categories WHERE id = ? AND user_id = ?",
            (category_id, g.user["id"]),
        ).fetchone()
        if category is None:
            flash("Invalid category.")
            return redirect(url_for("rules"))

        has_category_id = db.has_column("category_rules", "category_id")
        has_is_enabled = db.has_column("category_rules", "is_enabled")
        set_parts = ["category = ?", "enabled = ?"]
        params = [category["name"], is_enabled]
        if has_category_id:
            set_parts.append("category_id = ?")
            params.append(category["id"])
        if has_is_enabled:
            set_parts.append("is_enabled = ?")
            params.append(is_enabled)

        params.extend([rule_id, g.user["id"]])
        db.execute(
            f"UPDATE category_rules SET {', '.join(set_parts)} WHERE id = ? AND user_id = ?",
            params,
        )
        db.commit()
        flash("Rule updated.")
        return redirect(url_for("rules"))


    with app.app_context():
        try:
            init_db()
            print(f"[DB] backend={app.config['DB_BACKEND']} database={app.config['DB_DATABASE_NAME']}")
        except DatabaseInitError:
            if db_config["backend"] == "postgres" and not app.testing:
                raise

    app.jinja_env.filters["money"] = format_currency_whole_dollars
    app.get_db = get_db
    app.init_db = init_db
    return app
