"""Load the CSIC 2010 CSV into the silver_csic_requests columns.

Source header:
,Method,User-Agent,Pragma,Cache-Control,Accept,Accept-encoding,Accept-charset,
language,host,cookie,content-type,connection,lenght,content,classification,URL

Output columns: method, url, user_agent, cookie, content_type,
content_length, body, label (0 = normal, 1 = anomalous).
"""
import csv

# silver column -> CSIC column
COLUMN_MAP = {
    "method": "Method",
    "url": "URL",
    "user_agent": "User-Agent",
    "cookie": "cookie",
    "content_type": "content-type",
    "content_length": "lenght",   # typo in the original dataset
    "body": "content",
    "label": "classification",
}

SILVER_COLUMNS = list(COLUMN_MAP.keys())


def _text(value):
    """Empty or missing text becomes None."""
    if value is None:
        return None
    value = value.strip()
    return value if value else None


def _int(value):
    """'68', '68.0' or '' -> 68 or None."""
    value = _text(value)
    if value is None:
        return None
    try:
        return int(float(value))
    except ValueError:
        return None


def parse_row(row):
    """Convert one CSV row (dict) into a silver_csic_requests record."""
    label = _int(row.get(COLUMN_MAP["label"]))
    if label not in (0, 1):
        return None  # unusable row: no valid label
    return {
        "method": _text(row.get(COLUMN_MAP["method"])),
        "url": _text(row.get(COLUMN_MAP["url"])),
        "user_agent": _text(row.get(COLUMN_MAP["user_agent"])),
        "cookie": _text(row.get(COLUMN_MAP["cookie"])),
        "content_type": _text(row.get(COLUMN_MAP["content_type"])),
        "content_length": _int(row.get(COLUMN_MAP["content_length"])),
        "body": _text(row.get(COLUMN_MAP["body"])),
        "label": label,
    }


def load_csic(path):
    """Read the whole CSV and return a list of records (invalid rows skipped)."""
    csv.field_size_limit(10_000_000)  # some request bodies are long
    records = []
    with open(path, newline="", encoding="utf-8", errors="replace") as f:
        for row in csv.DictReader(f):
            rec = parse_row(row)
            if rec is not None:
                records.append(rec)
    return records
