"""SEC structured-disclosure metadata only; no document/attachment fetching."""
import os
import re
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from urllib.parse import urlsplit
import xml.etree.ElementTree as ET

FORMS = {"8-K", "6-K", "10-Q", "10-K", "20-F"}
FEED_URL = "https://www.sec.gov/Archives/edgar/xbrlrss.all.xml"
CURRENT_URL = "https://www.sec.gov/cgi-bin/browse-edgar?action=getcurrent&company=&count=100&dateb=&output=atom&owner=exclude&start=0&type="
FEEDS = {"SEC_XBRL": FEED_URL, "SEC_CURRENT": CURRENT_URL}
SOURCE_NAME = "U.S. Securities and Exchange Commission"


class NotConfigured(ValueError):
    pass


def user_agent():
    value = os.environ.get("GMI_SEC_USER_AGENT", "").strip()
    # Project identification and contact mailbox required; never include value in errors.
    if not re.fullmatch(r"GlobalMarketIntelligence(?:/[0-9.]+)? [A-Za-z0-9.!#$%&'*+/=?^_`{|}~-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}", value):
        raise NotConfigured("SEC user agent is missing or invalid")
    if len(value) > 240:
        raise NotConfigured("SEC user agent is missing or invalid")
    return value


def configured():
    try:
        user_agent()
        return True
    except NotConfigured:
        return False


def official_link(value):
    try:
        parts = urlsplit(value)
        return (parts.scheme in ("http", "https") and parts.hostname in ("www.sec.gov", "sec.gov")
                and not parts.username and not parts.password
                and parts.port in (None, 443 if parts.scheme == "https" else 80)
                and parts.path.startswith("/Archives/edgar/"))
    except ValueError:
        return False


def parse(payload, fetched_at):
    if len(payload) > 5 * 1024 * 1024 or b"<!DOCTYPE" in payload.upper() or b"<!ENTITY" in payload.upper() or b"\x00" in payload:
        raise ValueError("Unsafe XML")
    try:
        root = ET.fromstring(payload)
    except LookupError:
        raise ValueError("Unsupported encoding") from None
    if root.tag != "rss" or root.find("channel") is None:
        raise ValueError("Expected SEC RSS")
    records, warnings = [], []
    for index, item in enumerate(root.findall("./channel/item"), 1):
        filing = next((node for node in item if node.tag in (
            "{http://www.sec.gov/Archives/edgar}xbrlFiling",
            "{https://www.sec.gov/Archives/edgar}xbrlFiling")), None)
        if filing is None:
            warnings.append("Item {} skipped: structured metadata missing".format(index))
            continue
        fields = {node.tag.rsplit("}", 1)[-1]: (node.text or "").strip() or None for node in filing}
        form = fields.get("formType") or fields.get("documentType")
        if form not in FORMS:
            continue  # Including amendments and unknown types: never infer from title.
        accession = fields.get("accessionNumber")
        if not accession or not re.fullmatch(r"\d{10}-\d{2}-\d{6}", accession):
            warnings.append("Item {} skipped: accession missing or invalid".format(index))
            continue
        cik = fields.get("cikNumber")
        cik = cik.zfill(10) if cik and re.fullmatch(r"\d{1,10}", cik) else None
        raw_filing_date = fields.get("filingDate")
        filing_date = None
        for pattern in ("%Y-%m-%d", "%m/%d/%Y", "%Y%m%d"):
            try:
                filing_date = datetime.strptime(raw_filing_date or "", pattern).date().isoformat()
                break
            except ValueError:
                pass
        accepted = fields.get("acceptanceDatetime")
        accepted_utc = None
        if accepted:
            try:
                date = datetime.fromisoformat(accepted.replace("Z", "+00:00"))
                if date.tzinfo is not None:
                    accepted_utc = date.astimezone(timezone.utc).isoformat()
            except ValueError:
                pass
        raw_pub = (item.findtext("pubDate") or "").strip() or None
        published = None
        try:
            date = parsedate_to_datetime(raw_pub) if raw_pub else None
            if date is not None and date.tzinfo is not None:
                published = date.astimezone(timezone.utc).isoformat()
        except (TypeError, ValueError, OverflowError):
            pass
        link = (item.findtext("link") or "").strip() or None
        if link and not official_link(link):
            warnings.append("Item {}: invalid original link stored as null".format(index))
            link = None
        records.append({
            "id": "SEC:" + accession, "accession_number": accession,
            "company_name": fields.get("companyName"), "cik": cik, "form_type": form,
            "filing_date": filing_date, "filing_date_raw": raw_filing_date,
            "acceptance_datetime": accepted, "acceptance_datetime_utc": accepted_utc,
            "title": (item.findtext("title") or "").strip() or None,
            "url": link, "published_at": published, "published_at_raw": raw_pub,
            "fetched_at": fetched_at, "source_name": SOURCE_NAME, "source_code": "SEC",
            "source_feed_url": FEED_URL, "country_region": "US", "category": "company_filing",
        })
    return records, warnings


def create_table(connection):
    connection.execute("""CREATE TABLE IF NOT EXISTS sec_filings (
        accession_number TEXT PRIMARY KEY, id TEXT NOT NULL UNIQUE,
        company_name TEXT, cik TEXT, form_type TEXT NOT NULL,
        filing_date TEXT, filing_date_raw TEXT, acceptance_datetime TEXT,
        acceptance_datetime_utc TEXT, title TEXT, url TEXT, published_at TEXT,
        published_at_raw TEXT, fetched_at TEXT NOT NULL, source_name TEXT NOT NULL,
        source_code TEXT NOT NULL, source_feed_url TEXT NOT NULL,
        country_region TEXT NOT NULL, category TEXT NOT NULL
    )""")
    connection.execute("""CREATE TABLE IF NOT EXISTS sec_discoveries (
        accession_number TEXT NOT NULL, feed_code TEXT NOT NULL,
        first_seen_at TEXT NOT NULL, PRIMARY KEY(accession_number, feed_code))""")
    connection.execute("""INSERT OR IGNORE INTO sec_discoveries
        SELECT accession_number, 'SEC_XBRL', fetched_at FROM sec_filings
        WHERE source_feed_url=?""", (FEED_URL,))


def insert(connection, records):
    before = connection.total_changes
    connection.executemany("""INSERT INTO sec_filings VALUES (
        :accession_number, :id, :company_name, :cik, :form_type, :filing_date,
        :filing_date_raw, :acceptance_datetime, :acceptance_datetime_utc,
        :title, :url, :published_at, :published_at_raw, :fetched_at,
        :source_name, :source_code, :source_feed_url, :country_region, :category
    ) ON CONFLICT(accession_number) DO NOTHING""", records)
    inserted = connection.total_changes - before
    # A Current entry can arrive first with missing fields. Fill only null values
    # from explicit metadata on a later sighting; retain the original identity.
    for row in records:
        fields = ("company_name", "cik", "filing_date", "filing_date_raw",
                  "acceptance_datetime", "acceptance_datetime_utc", "url", "published_at", "published_at_raw")
        connection.execute("UPDATE sec_filings SET " + ", ".join(
            field + "=COALESCE(" + field + ", :" + field + ")" for field in fields)
            + " WHERE accession_number=:accession_number", row)
    connection.executemany("""INSERT OR IGNORE INTO sec_discoveries VALUES
        (:accession_number, :feed_code, :fetched_at)""",
        [dict(row, feed_code=row.get("feed_code", "SEC_XBRL")) for row in records])
    return inserted


def parse_current(payload, fetched_at):
    """Only structured Atom fields and explicitly labelled summary metadata.

    Atom updated is not documented as an acceptance timestamp. Never infer it.
    Company names are not extracted from display titles.
    """
    if len(payload) > 5 * 1024 * 1024 or b"<!DOCTYPE" in payload.upper() or b"<!ENTITY" in payload.upper() or b"\x00" in payload:
        raise ValueError("Unsafe XML")
    try:
        root = ET.fromstring(payload)
    except LookupError:
        raise ValueError("Unsupported encoding") from None
    atom = "{http://www.w3.org/2005/Atom}"
    if root.tag != atom + "feed":
        raise ValueError("Expected SEC Atom")
    records, warnings = [], []
    for item in root.findall(atom + "entry"):
        form = next((node.get("term") for node in item.findall(atom + "category") if node.get("term") in FORMS), None)
        if not form:
            continue
        identity = item.findtext(atom + "id") or ""
        match = re.fullmatch(r"urn:tag:sec.gov,2008:accession-number=(\d{10}-\d{2}-\d{6})", identity)
        if not match:
            warnings.append("Current entry skipped: invalid accession id")
            continue
        accession = match.group(1)
        link = next((node.get("href") for node in item.findall(atom + "link") if node.get("rel", "alternate") == "alternate"), None)
        link = link if link and official_link(link) else None
        cik_match = re.match(r"/Archives/edgar/data/(\d{1,10})/", urlsplit(link).path) if link else None
        # The Filed label is provided in the feed's summary; no document fetch.
        from html.parser import HTMLParser
        class Text(HTMLParser):
            def __init__(self):
                super().__init__()
                self.parts = []
            def handle_data(self, data):
                self.parts.append(data)
        summary = Text()
        summary.feed(item.findtext(atom + "summary") or "")
        date_match = re.search(r"\bFiled:\s*(\d{4}-\d{2}-\d{2})\b", " ".join(summary.parts))
        filing_date = None
        if date_match:
            try:
                filing_date = datetime.strptime(date_match.group(1), "%Y-%m-%d").date().isoformat()
            except ValueError:
                pass
        records.append(dict(
            accession_number=accession, id="SEC:" + accession, company_name=None,
            cik=cik_match.group(1).zfill(10) if cik_match else None, form_type=form,
            filing_date=filing_date, filing_date_raw=date_match.group(1) if date_match else None,
            acceptance_datetime=None, acceptance_datetime_utc=None,
            title=item.findtext(atom + "title"), url=link, published_at=None, published_at_raw=None,
            fetched_at=fetched_at, source_name=SOURCE_NAME, source_code="SEC",
            source_feed_url=CURRENT_URL, country_region="US", category="company_filing", feed_code="SEC_CURRENT"))
    return records, warnings
