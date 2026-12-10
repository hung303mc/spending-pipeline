"""
Spending pipeline — chạy hàng tháng, fetch giao dịch từ Gmail (VCB + TPBank),
parse sao kê TPBank TKTT PDF, categorize, upload Google Sheet, gửi email.

MODES:
    preliminary  (default): full pipeline + detect ambiguous + Telegram ask + PRELIM email
    final                 : re-run with updated overrides + FINAL email + clear Pending tab

USAGE (local):
    python spending_pipeline.py                          # auto previous month, prelim
    python spending_pipeline.py --mode final
    python spending_pipeline.py --month 2026-04 --include-quarter

USAGE (cloud — env vars):
    TOKEN_JSON      = nội dung token.json
    SHEET_ID        = Google Sheet master ID
    NOTIFY_EMAILS   = "to1@gmail.com,to2@gmail.com" (comma-sep)
    OVERRIDES_JSON  = (optional) overrides per txn_id
    TELEGRAM_TOKEN  = bot token
    TELEGRAM_CHAT_ID = chat ID

AMBIGUOUS DETECTION:
    category == "Khác / Chuyển khoản cá nhân" AND amount >= 2M VND
    → list in Telegram + sheet tab "Pending YYYY-MM" + PRELIM email note
"""
import argparse
import base64
import calendar
import csv
import html as html_lib
import io
import json
import os
import re
import sys
import tempfile
import time
from collections import defaultdict
from datetime import date, datetime, timedelta
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from pathlib import Path

sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8")
sys.stderr = io.TextIOWrapper(sys.stderr.buffer, encoding="utf-8")

from google.auth.transport.requests import Request
from google.oauth2.credentials import Credentials
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError

import pdfplumber
import pypdf
import requests
from bs4 import BeautifulSoup  # for HTML email body

HERE = Path(__file__).parent

# ---------------- Config ----------------
SCOPES = [
    "https://www.googleapis.com/auth/gmail.readonly",
    "https://www.googleapis.com/auth/gmail.send",
    "https://www.googleapis.com/auth/spreadsheets",
    "https://www.googleapis.com/auth/drive",
]
DEFAULT_USD_VND = 26000
TPBANK_CARDS = {"7606": "Visa Platinum", "8272": "JCB Cashback"}
UNKNOWN_CATEGORY = "Chưa rõ"
AMBIGUOUS_CATEGORY = UNKNOWN_CATEGORY  # giữ tên cũ cho code/routine đang import
AMBIGUOUS_MIN_VND = 500_000            # khoản "Chưa rõ" từ mức này trở lên → tra cứu + hỏi Hùng
EXCLUDE_PREFIX = "Loại:"               # category bắt đầu bằng "Loại:" = không tính vào chi tiêu
MOMO_TOPUP_CATEGORY = "Loại: Nạp ví MoMo"
MOMO_SPEND_CATEGORY = "Chi qua MoMo (ăn uống, chợ…)"
MOMO_ESTIMATE_CATEGORY = "Chi qua MoMo (ước theo số nạp)"
RENT_CATEGORY = "Nhà (thuê + phí Vinhomes + điện)"


# ---------------- Auth ----------------
def get_creds():
    """Load creds from env (cloud) or token.json (local)."""
    token_data = os.environ.get("TOKEN_JSON")
    if token_data:
        info = json.loads(token_data)
        creds = Credentials.from_authorized_user_info(info, SCOPES)
    else:
        token_path = HERE / "token.json"
        if not token_path.exists():
            print("ERROR: no token. Run auth.py first or set TOKEN_JSON env.", file=sys.stderr)
            sys.exit(1)
        creds = Credentials.from_authorized_user_file(str(token_path), SCOPES)
    if not creds.valid:
        if creds.expired and creds.refresh_token:
            creds.refresh(Request())
        else:
            raise SystemExit("Token invalid — re-run auth.py")
    return creds


def svc(name, ver, creds): return build(name, ver, credentials=creds, cache_discovery=False)


# ---------------- Gmail helpers ----------------
def b64url_decode(data):
    pad = (4 - len(data) % 4) % 4
    return base64.urlsafe_b64decode(data + "=" * pad)


def walk_parts(payload):
    yield payload
    for p in payload.get("parts", []) or []:
        yield from walk_parts(p)


def get_text(payload):
    """Extract text/plain + text/html body concatenated."""
    out = []
    for part in walk_parts(payload):
        mt = part.get("mimeType", "")
        body = part.get("body", {})
        data = body.get("data")
        if not data:
            continue
        if mt.startswith("text/"):
            raw = b64url_decode(data).decode("utf-8", errors="replace")
            if mt == "text/html":
                soup = BeautifulSoup(raw, "html.parser")
                raw = soup.get_text("\n", strip=True)
            out.append(raw)
    return "\n".join(out)


def gmail_search(gmail, query, max_results=500):
    """List message IDs matching query (paginated)."""
    ids = []
    token = None
    while True:
        kw = dict(userId="me", q=query, maxResults=min(500, max_results - len(ids)))
        if token: kw["pageToken"] = token
        res = gmail.users().messages().list(**kw).execute()
        ids += [m["id"] for m in res.get("messages", [])]
        token = res.get("nextPageToken")
        if not token or len(ids) >= max_results:
            break
    return ids


def _is_rate_limit_error(err):
    if not isinstance(err, HttpError) or err.resp.status not in (403, 429):
        return False
    reason = ""
    try:
        reason = err.error_details[0].get("reason", "")
    except Exception:
        reason = str(err)
    return "rateLimitExceeded" in reason or "quotaExceeded" in reason or "rateLimitExceeded" in str(err) or "Quota exceeded" in str(err)


def _with_retry(fn, max_attempts=6, base_delay=2):
    for attempt in range(max_attempts):
        try:
            return fn()
        except HttpError as err:
            if not _is_rate_limit_error(err) or attempt == max_attempts - 1:
                raise
            delay = base_delay * (2 ** attempt)
            print(f"  Gmail rate limit hit, retrying in {delay}s (attempt {attempt + 1}/{max_attempts})...")
            time.sleep(delay)


def gmail_get(gmail, mid):
    time.sleep(0.15)  # pace requests to stay under per-minute quota
    return _with_retry(lambda: gmail.users().messages().get(userId="me", id=mid, format="full").execute())


def gmail_get_attachment(gmail, mid, aid):
    time.sleep(0.15)
    att = _with_retry(lambda: gmail.users().messages().attachments().get(userId="me", messageId=mid, id=aid).execute())
    return b64url_decode(att["data"])


def gmail_send(gmail, to_list, subject, html_body, text_body):
    """to_list: list of email addresses (first = To, rest = Cc)."""
    if isinstance(to_list, str):
        to_list = [to_list]
    msg = MIMEMultipart("alternative")
    msg["to"] = to_list[0]
    if len(to_list) > 1:
        msg["cc"] = ", ".join(to_list[1:])
    msg["subject"] = subject
    msg.attach(MIMEText(text_body, "plain", "utf-8"))
    msg.attach(MIMEText(html_body, "html", "utf-8"))
    raw = base64.urlsafe_b64encode(msg.as_bytes()).decode()
    gmail.users().messages().send(userId="me", body={"raw": raw}).execute()


# ---------------- Telegram ----------------
def telegram_send(text, parse_mode="HTML"):
    """Send Telegram message. Returns message_id."""
    token = os.environ.get("TELEGRAM_TOKEN")
    chat_id = os.environ.get("TELEGRAM_CHAT_ID")
    if not token or not chat_id:
        print("  Telegram skipped (no TELEGRAM_TOKEN/CHAT_ID env)")
        return None
    r = requests.post(
        f"https://api.telegram.org/bot{token}/sendMessage",
        data={"chat_id": chat_id, "text": text, "parse_mode": parse_mode,
              "disable_web_page_preview": "true"},
        timeout=20,
    )
    r.raise_for_status()
    return r.json()["result"]["message_id"]


# ---------------- Date helpers ----------------
def previous_month(today=None):
    today = today or date.today()
    first = today.replace(day=1)
    last_prev = first - timedelta(days=1)
    return last_prev.year, last_prev.month


def month_range(y, m):
    first = date(y, m, 1)
    _, last_day = calendar.monthrange(y, m)
    return first, date(y, m, last_day)


def gmail_range_q(start, end):
    """Inclusive start, EXCLUSIVE end. Add 1 day to end for Gmail query."""
    return f"after:{start.strftime('%Y/%m/%d')} before:{(end + timedelta(days=1)).strftime('%Y/%m/%d')}"


# ---------------- Parsers ----------------
def parse_vcb_transfer(text, msg_date):
    """Parse 1 VCB Digibank chuyển khoản email.

    Body has bilingual labels: "Tên người hưởng\nBeneficiary Name\n<VALUE>".
    Anchor on English label (more reliable separator).
    """
    def grab(label):
        m = re.search(rf"{label}\s*\n+([^\n]+)", text)
        return m.group(1).strip() if m else ""

    amt_m = re.search(r"([\d,\.]+)\s*VND", text)
    if not amt_m: return None
    amount = int(amt_m.group(1).replace(",", "").replace(".", ""))

    time_m = re.search(r"(\d{2}:\d{2})\s+\S+\s+(\d{2}/\d{2}/\d{4})", text)
    if time_m:
        t = time_m.group(1)
        dd, mm, yy = time_m.group(2).split("/")
        iso_date = f"{yy}-{mm}-{dd}"
    else:
        t, iso_date = "", msg_date

    recipient = grab("Beneficiary Name")
    bank = grab("Beneficiary Bank")
    content = grab("Content")
    order_m = re.search(r"Order Number[^\d]*(\d+)", text) or re.search(r"(\d{10,14})", text)
    return {
        "source": "VCB_TRANSFER", "date": iso_date, "time": t,
        "amount_vnd": amount,
        "recipient": recipient, "bank": bank, "content": content,
        "order_number": order_m.group(1) if order_m else "",
    }


def parse_vcb_card(text, msg_date):
    """Parse 1 VCB card transaction email."""
    card_m = re.search(r"Visa\s+(\d{6})\D+(\d{4})", text)
    used_m = re.search(r"Sử dụng tại\s+At\s+([^\n]+)", text)
    amt_m = re.search(r"Transaction Amount\s+([\d,\.]+)\s+(\w+)", text) or \
            re.search(r"Số tiền[^\d]*([\d,\.]+)\s+(\w+)", text)
    time_m = re.search(r"(\d{2}:\d{2})\s+\S+\s+(\d{2}/\d{2}/\d{4})", text)
    if not amt_m: return None
    a = amt_m.group(1).replace(",", "")
    cur = amt_m.group(2)
    amount = float(a) if cur == "USD" else int(float(a))
    if time_m:
        t, d = time_m.group(1), time_m.group(2)
        dd, mm, yy = d.split("/")
        iso_date = f"{yy}-{mm}-{dd}"
    else:
        t, iso_date = "", msg_date
    return {
        "source": "VCB_CARD", "date": iso_date, "time": t,
        "amount": amount, "currency": cur,
        "card_last4": card_m.group(2) if card_m else "",
        "card_prefix": card_m.group(1) if card_m else "",
        "merchant_raw": (used_m.group(1) if used_m else "").strip(),
    }


def parse_tpbank_card(text, msg_date):
    """Parse 1 TPBank credit card transaction email."""
    card_m = re.search(r"Số thẻ:\s*(\d{6})\*+(\d{4})", text)
    if not card_m: return None
    # TPBank format: "Giá trị giao dịch:\n529,000VND" or "27.50USD"
    amt_m = re.search(r"Giá trị giao dịch:\s*([\d,\.]+)\s*(VND|USD|EUR|JPY)", text)
    merch_m = re.search(r"Nội dung giao dịch:\s*([^\n]+)", text)
    time_m = re.search(r"Thời gian thực hiện giao dịch:\s*(\d{2}/\d{2}/\d{4})\s+(\d{2}:\d{2})(?::\d{2})?", text)
    type_m = re.search(r"Loại giao dịch:\s*([^\n]+)", text)
    if not amt_m: return None
    a = amt_m.group(1)
    cur = amt_m.group(2)
    if cur == "USD":
        amount = float(a.replace(",", ""))
    else:
        # VND amount: 529,000 or 1,420,000 (comma thousands sep)
        amount = int(a.replace(",", "").replace(".", ""))
    if time_m:
        dd, mm, yy = time_m.group(1).split("/")
        iso_date = f"{yy}-{mm}-{dd}"
        t = time_m.group(2)
    else:
        t, iso_date = "", msg_date
    last4 = card_m.group(2)
    return {
        "source": "TPBANK_VISA" if last4 == "7606" else "TPBANK_JCB",
        "card_last4": last4, "card_prefix": card_m.group(1),
        "date": iso_date, "time": t,
        "amount": amount, "currency": cur,
        "merchant_raw": (merch_m.group(1) if merch_m else "").strip(),
        "txn_type": (type_m.group(1) if type_m else "").strip(),
    }


def parse_binance_card(text, subject):
    """Parse 1 Binance Card email (Transaction Successful / Reverse Successful).

    Body: "You've paid 3667422 VND at CO-OP XTRA LONG BINH." hoặc
          "You have been reversed 1000 VND from OP *Green SM."
    Subject có giờ UTC: "... - 2026-10-31 02:37:01 (UTC)" → đổi sang giờ VN.
    Reverse ghi số âm để bù trừ giao dịch gốc.
    """
    paid_m = re.search(r"You.{1,3}ve paid\s+([\d,\.]+)\s+([A-Z]{3})\s+at\s+(.+?)\.\s+If this", text, re.S)
    rev_m = re.search(r"You have been reversed\s+([\d,\.]+)\s+([A-Z]{3})\s+from\s+(.+?)\.\s+View", text, re.S)
    m = paid_m or rev_m
    if not m: return None
    a, cur, merch = m.group(1).replace(",", ""), m.group(2), " ".join(m.group(3).split())
    amount = float(a) if cur != "VND" else int(float(a))
    if rev_m: amount = -amount
    time_m = re.search(r"(\d{4}-\d{2}-\d{2}) (\d{2}:\d{2}):\d{2} \(UTC\)", subject)
    if not time_m: return None
    vn = datetime.strptime(f"{time_m.group(1)} {time_m.group(2)}", "%Y-%m-%d %H:%M") + timedelta(hours=7)
    return {
        "source": "BINANCE_CARD", "card_last4": "2484",
        "date": vn.strftime("%Y-%m-%d"), "time": vn.strftime("%H:%M"),
        "amount": amount, "currency": cur,
        "merchant_raw": merch,
        "txn_type": "Reverse" if rev_m else "",
    }


def parse_tpbank_tktt_pdf(pdf_bytes):
    """Extract giao dịch từ sao kê TPBank TKTT PDF."""
    with tempfile.NamedTemporaryFile(suffix=".pdf", delete=False) as f:
        f.write(pdf_bytes); tmp = f.name
    try:
        reader = pypdf.PdfReader(tmp)
        if reader.is_encrypted:
            # try common passwords
            for pw in ["07091992", "7091992", "19920907"]:
                if reader.decrypt(pw): break
        with pdfplumber.open(tmp) as pdf:
            tables = []
            for p in pdf.pages:
                for t in (p.extract_tables() or []):
                    tables.append(t)
    finally:
        os.unlink(tmp)

    rows = []
    for t in tables:
        for row in t:
            if not row: continue
            first = (row[0] or "").strip()
            if not re.match(r"^\d+$", first): continue
            if len(row) < 8: continue
            try:
                dd_mm_yy = (row[1] or "").strip().split("/")
                iso = f"{dd_mm_yy[2]}-{dd_mm_yy[1]}-{dd_mm_yy[0]}" if len(dd_mm_yy) == 3 else ""
                debit = float((row[5] or "0").replace(",", ""))
                if debit <= 0: continue
                descr = (row[4] or "").replace("\n", " ").strip()
                descr_u = descr.upper()
                is_cc = "TT QUA TPBANK EBANKING" in descr_u
                is_savings = "TIET KIEM" in descr_u
                exclude = is_cc or is_savings
                reason = "Trả dư nợ thẻ tín dụng" if is_cc else ("Gửi tiết kiệm (nội bộ, không phải chi tiêu)" if is_savings else "")
                rows.append({
                    "source": "TPBANK_TKTT", "date": iso, "time": "",
                    "amount_vnd": int(debit),
                    "merchant_raw": descr,
                    "txn_id": (row[3] or "").strip(),
                    "exclude_from_spending": exclude,
                    "exclude_reason": reason,
                })
            except (ValueError, IndexError):
                continue
    return rows


# ---------------- Categorization ----------------
RULES = [
    # Thứ tự quan trọng: rule đầu tiên khớp sẽ thắng.
    ("Loại: Trả thẻ tín dụng", [r"tt qua tpbank ebanking"]),
    ("Loại: Gửi tiết kiệm",    [r"tiet kiem"]),
    ("Di chuyển (Grab/Xanh SM)", [r"grab", r"xanh ?sm", r"green ?sm", r"\bbe group", r"gojek"]),
    ("Mua sắm online",         [r"shopee", r"speepay", r"lazada", r"tiki", r"etsy", r"tiktok ?shop", r"amazon"]),
    ("Đi chợ / Siêu thị",      [r"co-?op ?xtra", r"co\.?op", r"saigon co-op", r"kfm_", r"kfmkp", r"king food", r"ministop",
                                r"kmarket", r"bach ?hoa", r"bachhoaxanh", r"winmart", r"langfarm", r"eb my tho", r"emart",
                                r"lotte mart", r"aeon", r"fairprice", r"go! ", r"mm mega"]),
    (RENT_CATEGORY,            [r"vinhomes", r"\bevn\b", r"phi dich vu", r"phí dịch vụ", r"tien dien", r"tien nuoc"]),
    ("Ăn uống ngoài",          [r"coffee", r"highland", r"viva ?star", r"bits ?coffee", r"dan vinh", r"quan an", r"hu tieu",
                                r"^pho", r" pho ", r"nha hang", r"restaurant", r"som tum", r"papaxot", r"cot dien", r"han yen",
                                r"co loc da lat", r"kfc", r"lotteria", r"jollibee", r"pizza", r"phuc long", r"katinat", r"starbucks"]),
    ("Công việc: AI / Tools",  [r"anthropic", r"claude\.ai", r"openai", r"chatgpt", r"perplexity", r"kanbanflow",
                                r"google ?\*?one", r"github", r"cloudzone", r"openclaw", r"digitalocean", r"vultr", r"hetzner",
                                r"\baws\b"]),
    ("Giải trí: Subscription", [r"netflix", r"spotify", r"youtube", r"headspace", r"google payment", r"apple\.com/bill"]),
    ("Sách / Học tập",         [r"readwise", r"medium", r"fahasa", r"alphabooks", r"udemy", r"coursera"]),
    ("Sức khoẻ & Thể thao",    [r"yoga", r"decathlon", r"mat hai yen", r"pharmacity", r"long chau", r"gym", r"megane",
                                r"matkinh", r"optic"]),
    ("Y tế / Viện phí",        [r"benh vien", r"phong kham", r"vien phi", r"hospital", r"clinic"]),
    ("Xe ô tô",                [r"bcons", r"vetc", r"\bplx\b", r"petrolimex", r"petrol", r"bao hiem xe", r"rua xe", r"gui xe"]),
    ("Đi chơi / Du lịch",      [r"vietjet", r"vietnam ?air", r"bamboo", r"agoda", r"booking\.com", r"airbnb", r"traveloka",
                                r"vexere", r"klook", r"dat phong", r"coc phong", r"coc xe", r"vé máy bay", r"vincom retail"]),
    ("Phí ngân hàng",          [r"ecounter", r"phi thuong nien", r"annual fee"]),
    ("Đất / BĐS",              [r"thue dat"]),
]


def categorize(text, amount_vnd=0, source=""):
    t = (text or "").lower().strip()
    # Tiền thuê nhà: CK qua Zalo, 12–18tr
    if source == "TPBANK_TKTT" and "zalo" in t and 12_000_000 <= (amount_vnd or 0) <= 18_000_000:
        return RENT_CATEGORY
    # Nạp ví MoMo: CK "…CHUYEN TIEN" (không phải "CHUYEN TIEN QR") đúng 5tr sang TK Techcombank.
    # Số tiền khác → để "Chưa rõ" cho bước tra cứu.
    if source == "TPBANK_TKTT" and re.search(r"(?<!qr )chuyen tien\s*$", t) and amount_vnd == 5_000_000:
        return MOMO_TOPUP_CATEGORY
    for cat, patterns in RULES:
        for p in patterns:
            if re.search(p, t):
                return cat
    return UNKNOWN_CATEGORY


# ---------------- Pipeline ----------------
def normalize_row(rec, usd_vnd=DEFAULT_USD_VND):
    """Convert to standardized row format."""
    vnd = rec.get("amount_vnd")
    if vnd is None:
        cur = rec.get("currency", "VND")
        amt = rec.get("amount", 0)
        vnd = int(round(amt * usd_vnd)) if cur == "USD" else int(amt)
    merch = rec.get("merchant_raw") or rec.get("recipient") or ""
    category = categorize(merch, vnd, rec["source"])
    excl = rec.get("exclude_from_spending", False) or category.startswith(EXCLUDE_PREFIX)
    return {
        "date": rec["date"], "time": rec.get("time", ""),
        "source": rec["source"],
        "category": category,
        "amount_vnd": vnd,
        "amount_orig": rec.get("amount", rec.get("amount_vnd")),
        "currency": rec.get("currency", "VND"),
        "merchant": merch,
        "note": rec.get("content", "") or rec.get("txn_id", ""),
        "exclude_from_spending": excl,
        "exclude_reason": rec.get("exclude_reason", "") or (category[len(EXCLUDE_PREFIX):].strip() if excl else ""),
        "purpose": "",
        "auto_category": category,
        "raw": rec,
    }


def fetch_month(gmail, year, month, overrides, momo_spend=None):
    """Fetch all transactions in given month."""
    start, end = month_range(year, month)
    print(f"== Fetching {year}-{month:02d} ({start} → {end}) ==")
    rng = gmail_range_q(start, end)
    sources = []

    # 1. VCB transfers
    q = f"from:VCBDigibank@info.vietcombank.com.vn {rng}"
    ids = gmail_search(gmail, q)
    print(f"  VCB transfers: {len(ids)} emails")
    for mid in ids:
        msg = gmail_get(gmail, mid)
        txt = get_text(msg.get("payload", {}))
        rec = parse_vcb_transfer(txt, f"{year}-{month:02d}-01")
        if rec: sources.append(rec)

    # 2. VCB card
    q = f'from:info@info.vietcombank.com.vn subject:"Thông báo giao dịch thẻ" {rng}'
    ids = gmail_search(gmail, q)
    print(f"  VCB card: {len(ids)} emails")
    for mid in ids:
        msg = gmail_get(gmail, mid)
        txt = get_text(msg.get("payload", {}))
        rec = parse_vcb_card(txt, f"{year}-{month:02d}-01")
        if rec: sources.append(rec)

    # 3. TPBank credit cards (both 7606 and 8272)
    q = f'from:tpbank@tpb.com.vn subject:"giao dịch thẻ tín dụng" {rng}'
    ids = gmail_search(gmail, q)
    print(f"  TPBank credit cards: {len(ids)} emails")
    for mid in ids:
        msg = gmail_get(gmail, mid)
        txt = get_text(msg.get("payload", {}))
        rec = parse_tpbank_card(txt, f"{year}-{month:02d}-01")
        if rec: sources.append(rec)

    # 3b. Binance Card (2484) — không có sao kê tháng, chỉ có mail từng giao dịch
    q = f'from:do-not-reply@ses.binance.com subject:("Binance Card - Transaction Successful" OR "Binance Card - Transaction Reverse Successful") {gmail_range_q(start - timedelta(days=1), end + timedelta(days=1))}'
    ids = gmail_search(gmail, q)
    print(f"  Binance Card: {len(ids)} emails")
    for mid in ids:
        msg = gmail_get(gmail, mid)
        txt = get_text(msg.get("payload", {}))
        subj = next((h["value"] for h in msg.get("payload", {}).get("headers", [])
                     if h["name"].lower() == "subject"), "")
        rec = parse_binance_card(txt, subj)
        # Query nới ±1 ngày vì subject giờ UTC; lọc lại theo ngày giờ VN
        if rec and rec["date"].startswith(f"{year}-{month:02d}"): sources.append(rec)

    # 4. TPBank TKTT PDF (gửi mùng 1-5 tháng sau)
    next_start = (end + timedelta(days=1))
    next_end = next_start + timedelta(days=15)
    pdf_q = f'from:tpbank@tpb.com.vn subject:"sao kê tài khoản" after:{next_start.strftime("%Y/%m/%d")} before:{next_end.strftime("%Y/%m/%d")}'
    pdf_ids = gmail_search(gmail, pdf_q)
    print(f"  TPBank TKTT statement: {len(pdf_ids)} email(s)")
    for mid in pdf_ids:
        msg = gmail_get(gmail, mid)
        for part in walk_parts(msg.get("payload", {})):
            if part.get("filename", "").lower().endswith(".pdf"):
                aid = part["body"]["attachmentId"]
                pdf_bytes = gmail_get_attachment(gmail, mid, aid)
                tktt_rows = parse_tpbank_tktt_pdf(pdf_bytes)
                # filter to month
                tktt_rows = [r for r in tktt_rows if r["date"].startswith(f"{year}-{month:02d}")]
                print(f"    Extracted {len(tktt_rows)} TKTT rows")
                sources.extend(tktt_rows)
                break

    # Normalize + apply overrides
    rows = [normalize_row(r) for r in sources]
    for r in rows:
        tid = r["raw"].get("txn_id")
        key2 = f"{r['date']}|{r['amount_vnd']}"  # GD thẻ không có txn_id → khoá theo ngày|số tiền
        ov = overrides.get(tid) if tid and tid in overrides else overrides.get(key2)
        if ov:
            if ov.get("date"): r["date"] = ov["date"]  # sửa ngày parse sai (vd VCB không có giờ → mùng 1)
            if ov.get("category"):
                r["category"] = ov["category"]
                if ov["category"].startswith(EXCLUDE_PREFIX):
                    r["exclude_from_spending"] = True
                    r["exclude_reason"] = ov.get("user_note") or ov["category"][len(EXCLUDE_PREFIX):].strip()
            if ov.get("user_note"):
                r["note"] = f"{r['note']} | {ov['user_note']}"
                r["purpose"] = ov["user_note"]
            # amount_vnd: số chi thực sau khi trừ tiền người khác trả lại (vd chia tiền)
            if ov.get("amount_vnd") is not None: r["amount_vnd"] = int(ov["amount_vnd"])
            if ov.get("exclude"):
                r["exclude_from_spending"] = True
                r["exclude_reason"] = ov.get("user_note", "user override")

    enrich_shopee(gmail, rows, start, end)
    apply_momo(rows, year, month, momo_spend)
    enrich_email_hints(gmail, rows)

    rows.sort(key=lambda r: (r["date"], r["time"]))
    return rows


# ---------------- Enrichment ----------------
def _html_to_text(h):
    return html_lib.unescape(re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " | ", h or "")))


def fetch_shopee_orders(gmail, start, end):
    """Mail Shopee "Xác nhận thanh toán thành công" → [{date, amount, shop, desc}]."""
    q = (f'from:info@mail.shopee.vn subject:"thanh toán thành công" '
         f'{gmail_range_q(start - timedelta(days=3), end + timedelta(days=3))}')
    orders = []
    for mid in gmail_search(gmail, q):
        msg = gmail_get(gmail, mid)
        raw_html = ""
        for part in walk_parts(msg.get("payload", {})):
            if part.get("mimeType") == "text/html" and part.get("body", {}).get("data"):
                raw_html = b64url_decode(part["body"]["data"]).decode("utf-8", errors="replace"); break
        t = _html_to_text(raw_html)
        paid = re.search(r"Ngày thanh toán: [ |]*(\d+) Th ?(\d+) (\d{4})", t)
        amt = re.search(r"Số tiền thanh toán: [ |]*₫([\d,.]+)", t)
        if not (paid and amt):
            continue
        shop = re.search(r"Người bán: [ |]*([^|]+)", t)
        items = re.findall(r"\|\s*\d+\.\s+([^|]+?)\s*\|[ |]*(?:Mẫu mã: [ |]*([^|]+?)\s*\|[ |]*)?"
                           r"Số lượng: [ |]*(\d+)[ |]*Giá: [ |]*₫([\d,.]+)", t)
        desc = "; ".join(
            f"{n.strip()[:70]}{' (' + v.strip()[:30] + ')' if v else ''}{' x' + q_ if q_ != '1' else ''}"
            for n, v, q_, _ in items)
        d, m_, y_ = paid.groups()
        orders.append({"date": date(int(y_), int(m_), int(d)),
                       "amount": int(re.sub(r"[,.]", "", amt.group(1))),
                       "shop": shop.group(1).strip() if shop else "", "desc": desc})
    return orders


def enrich_shopee(gmail, rows, start, end):
    """Ghi tên món Shopee vào purpose bằng cách khớp số tiền + ngày (±2) với mail Shopee."""
    shopee_rows = [r for r in rows if re.search(r"shopee|speepay", r["merchant"] or "", re.I) and not r["purpose"]]
    if not shopee_rows:
        return
    try:
        orders = fetch_shopee_orders(gmail, start, end)
    except Exception as e:  # enrichment không được làm hỏng cả pipeline
        print(f"  Shopee enrich lỗi: {e}"); return
    used = set()
    for r in shopee_rows:
        rd = date.fromisoformat(r["date"])
        for i, o in enumerate(orders):
            if i not in used and o["amount"] == r["amount_vnd"] and abs((o["date"] - rd).days) <= 2:
                used.add(i)
                r["purpose"] = f"Shopee {o['shop']}: {o['desc']}"
                break
    print(f"  Shopee: {len(orders)} mail đơn, khớp {len(used)}/{len(shopee_rows)} GD")


def load_momo_spend(year, month, cli_value=None):
    """Chi tiêu MoMo thực tế (lấy từ app MoMo): CLI > momo.local.json {"YYYY-MM": amount}."""
    if cli_value:
        return int(cli_value)
    f = HERE / "momo.local.json"
    if f.exists():
        v = json.loads(f.read_text(encoding="utf-8")).get(f"{year}-{month:02d}")
        if v:
            return int(v["amount"] if isinstance(v, dict) else v)
    return None


def apply_momo(rows, year, month, momo_spend):
    """Có số MoMo thực tế → loại các khoản nạp ví, thêm 1 dòng MOMO = chi thực tế.
    Chưa có → tạm tính số nạp ví là chi tiêu (ước lượng)."""
    topups = [r for r in rows if r["category"] == MOMO_TOPUP_CATEGORY]
    if momo_spend:
        for r in topups:
            r["exclude_from_spending"] = True
            r["exclude_reason"] = "Nạp ví MoMo – chi thực tế lấy theo app MoMo (dòng MOMO)"
            r["purpose"] = r["purpose"] or "Nạp ví MoMo (qua TK Techcombank)"
        last = calendar.monthrange(year, month)[1]
        rows.append({"date": f"{year}-{month:02d}-{last:02d}", "time": "", "source": "MOMO",
                     "category": MOMO_SPEND_CATEGORY, "amount_vnd": int(momo_spend), "amount_orig": int(momo_spend),
                     "currency": "VND", "merchant": "MoMo – chi tiêu thực tế theo app", "note": "",
                     "exclude_from_spending": False, "exclude_reason": "",
                     "purpose": "Tổng chi tháng trong app MoMo (Hùng gửi)", "raw": {}})
    else:
        for r in topups:
            r["category"] = MOMO_ESTIMATE_CATEGORY
            r["exclude_from_spending"] = False
            r["exclude_reason"] = ""
            r["purpose"] = r["purpose"] or "Nạp ví MoMo – chưa có số chi thực tế, tạm tính bằng số nạp"


BANK_SENDERS = ["tpb.com.vn", "vietcombank.com.vn", "mail.shopee.vn", "binance.com"]


def enrich_email_hints(gmail, rows):
    """Khoản "Chưa rõ" ≥ AMBIGUOUS_MIN_VND: tìm mail khác (không phải bank) có đúng số tiền quanh ngày GD."""
    targets = [r for r in rows if r["category"] == UNKNOWN_CATEGORY and not r["exclude_from_spending"]
               and r["amount_vnd"] >= AMBIGUOUS_MIN_VND and not r["purpose"]]
    for r in targets:
        a = r["amount_vnd"]
        rd = date.fromisoformat(r["date"])
        variants = {f"{a:,}", f"{a:,}".replace(",", "."), str(a)}
        q = ("(" + " OR ".join(f'"{v}"' for v in sorted(variants)) + ") "
             + gmail_range_q(rd - timedelta(days=3), rd + timedelta(days=6))
             + "".join(f" -from:{d}" for d in BANK_SENDERS) + " -category:promotions -category:social")
        try:
            ids = gmail_search(gmail, q, max_results=3)
        except Exception as e:
            print(f"  email hint lỗi {a:,}: {e}"); continue
        hints = []
        for mid in ids[:2]:
            msg = gmail_get(gmail, mid)
            hd = {h["name"].lower(): h["value"] for h in msg.get("payload", {}).get("headers", [])}
            frm = re.sub(r"\s*<.*>", "", hd.get("from", "")).strip('" ')
            hints.append(f"{frm} – {hd.get('subject', '')[:80]}")
        if hints:
            r["purpose"] = "Gợi ý từ email (chưa chắc): " + " | ".join(hints)


# ---------------- Sheet upload ----------------
def upload_month_tab(sheets, sheet_id, rows, year, month):
    tab_name = f"Raw {year}-{month:02d}"
    # Create tab if not exist
    meta = sheets.spreadsheets().get(spreadsheetId=sheet_id).execute()
    existing = {s["properties"]["title"]: s["properties"]["sheetId"] for s in meta["sheets"]}
    if tab_name not in existing:
        sheets.spreadsheets().batchUpdate(spreadsheetId=sheet_id, body={
            "requests": [{"addSheet": {"properties": {"title": tab_name}}}]
        }).execute()
        meta = sheets.spreadsheets().get(spreadsheetId=sheet_id).execute()
        existing = {s["properties"]["title"]: s["properties"]["sheetId"] for s in meta["sheets"]}

    # Build values
    vals = [["Date","Time","Source","Category","Amount VND","Amount Orig","Currency","Merchant","Note","Excluded?","Reason","Mục đích"]]
    for r in rows:
        vals.append([r["date"], r["time"], r["source"], r["category"],
                     r["amount_vnd"], r.get("amount_orig",""), r.get("currency","VND"),
                     r["merchant"], r["note"],
                     "EXCL" if r["exclude_from_spending"] else "",
                     r.get("exclude_reason",""), r.get("purpose","")])

    sheets.spreadsheets().values().clear(spreadsheetId=sheet_id, range=f"{tab_name}!A:Z").execute()
    sheets.spreadsheets().values().update(
        spreadsheetId=sheet_id, range=f"{tab_name}!A1",
        valueInputOption="USER_ENTERED", body={"values": vals}
    ).execute()

    # Format
    gid = existing[tab_name]
    sheets.spreadsheets().batchUpdate(spreadsheetId=sheet_id, body={"requests": [
        {"updateSheetProperties": {"properties":{"sheetId":gid,"gridProperties":{"frozenRowCount":1}},"fields":"gridProperties.frozenRowCount"}},
        {"repeatCell": {"range":{"sheetId":gid,"startRowIndex":0,"endRowIndex":1},
                        "cell":{"userEnteredFormat":{"backgroundColor":{"red":0.85,"green":0.9,"blue":1.0},"textFormat":{"bold":True}}},
                        "fields":"userEnteredFormat(backgroundColor,textFormat)"}},
        {"autoResizeDimensions":{"dimensions":{"sheetId":gid,"dimension":"COLUMNS","startIndex":0,"endIndex":11}}},
        {"repeatCell":{"range":{"sheetId":gid,"startRowIndex":1,"startColumnIndex":4,"endColumnIndex":5},
                       "cell":{"userEnteredFormat":{"numberFormat":{"type":"NUMBER","pattern":"#,##0"}}},
                       "fields":"userEnteredFormat.numberFormat"}},
    ]}).execute()
    print(f"  Uploaded → tab {tab_name}")
    return tab_name


def read_prev_summary_categories(sheets, sheet_id, year, month):
    """Read previous month's Summary tab → dict {category: total_vnd}. Returns {} if not found."""
    prev_y, prev_m = (year, month - 1) if month > 1 else (year - 1, 12)
    tab = f"Summary {prev_y}-{prev_m:02d}"
    try:
        meta = sheets.spreadsheets().get(spreadsheetId=sheet_id).execute()
        if tab not in {s["properties"]["title"] for s in meta["sheets"]}:
            return {}, None
        vals = sheets.spreadsheets().values().get(
            spreadsheetId=sheet_id,
            range=f"{tab}!A1:F300",
            valueRenderOption="UNFORMATTED_VALUE",
        ).execute().get("values", [])
    except Exception:
        return {}, None

    def _to_int(x):
        if isinstance(x, (int, float)):
            return int(x)
        s = str(x).strip()
        # VN locale writes 74.578.066 (dot as thousand-sep), US writes 74,578,066
        s = s.replace(",", "").replace(".", "").replace("\xa0", "").replace(" ", "")
        return int(s)

    result = {}
    prev_total = None
    in_cat = False
    for row in vals:
        if not row:
            if in_cat:
                in_cat = False
            continue
        cell0 = (row[0] or "").strip() if row else ""
        if cell0 == "TỔNG" and len(row) >= 2:
            try:
                prev_total = _to_int(row[1])
            except (ValueError, AttributeError):
                pass
        if cell0.startswith("BY CATEGORY"):
            in_cat = True
            continue
        # Detail rows under each category are indented ("   YYYY-MM-DD") — skip them.
        raw0 = str(row[0]) if row else ""
        if in_cat and (raw0.startswith(" ") or re.match(r"\d{4}-\d{2}-\d{2}$", cell0)):
            continue
        if in_cat and cell0.startswith("📊"):
            in_cat = False
            continue
        if in_cat and len(row) >= 3 and cell0 and cell0 != "Category":
            try:
                result[cell0] = _to_int(row[2])
            except (ValueError, IndexError, AttributeError):
                pass
    return result, prev_total


def _fmt_delta(delta):
    """Return (arrow_str, color_rgb) for a VND delta. Spending up = red, down = green."""
    if delta is None:
        return "", None
    if delta > 0:
        return f"▲ +{delta:,}", (0.85, 0.20, 0.20)  # red
    if delta < 0:
        return f"▼ {delta:,}", (0.15, 0.65, 0.30)  # green
    return "= 0", (0.5, 0.5, 0.5)


def _fmt_pct_delta(curr, prev):
    if not prev:
        return "", None
    pct = (curr - prev) / prev * 100
    if pct > 0:
        return f"+{pct:.1f}%", (0.85, 0.20, 0.20)
    if pct < 0:
        return f"{pct:.1f}%", (0.15, 0.65, 0.30)
    return "0%", (0.5, 0.5, 0.5)


def write_summary_tab(sheets, sheet_id, year, month, rows):
    """Write/replace Summary YYYY-MM tab with formatting + MoM + collapsible groups."""
    tab = f"Summary {year}-{month:02d}"
    spending = [r for r in rows if not r["exclude_from_spending"]]
    excluded = [r for r in rows if r["exclude_from_spending"]]
    total = sum(r["amount_vnd"] for r in spending)
    excl_total = sum(r["amount_vnd"] for r in excluded)
    days_in_month = calendar.monthrange(year, month)[1]

    cat = defaultdict(lambda: {"count": 0, "total": 0, "rows": []})
    for r in spending:
        c = cat[r["category"]]
        c["count"] += 1
        c["total"] += r["amount_vnd"]
        c["rows"].append(r)
    cat_rows = sorted([(k, v["count"], v["total"]) for k, v in cat.items()], key=lambda x: -x[2])

    src = defaultdict(lambda: {"count": 0, "total": 0})
    for r in spending:
        s = src[r["source"]]
        s["count"] += 1
        s["total"] += r["amount_vnd"]

    prev_cats, prev_total = read_prev_summary_categories(sheets, sheet_id, year, month)

    # ---------- Build values matrix ----------
    vals = []
    # Row 0: title
    vals.append([f"💸 CHI TIÊU THÁNG {month:02d}/{year}", "", "", "", "", ""])
    vals.append(["", "", "", "", "", ""])
    # Stats with delta
    total_delta = total - prev_total if prev_total else None
    total_delta_str, _ = _fmt_delta(total_delta)
    total_pct_str, _ = _fmt_pct_delta(total, prev_total) if prev_total else ("", None)
    vals.append(["TỔNG", total, "VND", total_delta_str, total_pct_str, "vs tháng trước" if prev_total else ""])
    vals.append(["Số giao dịch", len(spending), "GD", "", "", ""])
    vals.append(["Trung bình / ngày", total // days_in_month if days_in_month else 0, "VND", "", "", ""])
    vals.append(["", "", "", "", "", ""])
    vals.append(["LOẠI TRỪ", excl_total, "VND", f"{len(excluded)} GD", "(trả nợ CC / nội bộ)", ""])
    vals.append(["", "", "", "", "", ""])
    # BY SOURCE
    by_source_header_row = len(vals)
    vals.append(["BY SOURCE", "Số GD", "Total VND", "%", "", ""])
    src_sorted = sorted(src.items(), key=lambda x: -x[1]["total"])
    for s, v in src_sorted:
        pct = v["total"] / total * 100 if total else 0
        vals.append([s, v["count"], v["total"], pct / 100, "", ""])
    vals.append(["", "", "", "", "", ""])
    # BY CATEGORY (with detail groups)
    by_cat_header_row = len(vals)
    vals.append(["BY CATEGORY (click ▶ bên trái để xem tất cả GD)", "Số GD", "Total VND", "%", "vs T-1", "%Δ"])
    cat_group_ranges = []  # list of (start_row, end_row) 0-indexed for grouping
    for c, n, t in cat_rows:
        prev_t = prev_cats.get(c)
        delta = t - prev_t if prev_t is not None else None
        d_str, _ = _fmt_delta(delta)
        pd_str, _ = _fmt_pct_delta(t, prev_t) if prev_t else ("", None)
        pct = t / total if total else 0
        cat_row_idx = len(vals)
        vals.append([c, n, t, pct, d_str, pd_str])
        # Tất cả GD trong category này, lớn → nhỏ
        detail = sorted(cat[c]["rows"], key=lambda r: -r["amount_vnd"])
        group_start = len(vals)
        for r in detail:
            merchant = (r["merchant"] or "")[:40]
            if r.get("purpose"):
                merchant = f"{merchant} · {r['purpose']}"[:160]
            tm = r["time"]
            if isinstance(tm, (int, float)) or re.fullmatch(r"0?\.\d+", str(tm or "")):
                mins = round(float(tm) * 1440)  # serial time fraction → HH:MM
                tm = f"{mins // 60:02d}:{mins % 60:02d}"
            vals.append(["   " + r["date"], tm, r["amount_vnd"], merchant, r["source"], ""])
        group_end = len(vals)  # exclusive
        if group_end > group_start:
            cat_group_ranges.append((group_start, group_end))
    vals.append(["", "", "", "", "", ""])
    # MoM Comparison (chỉ categories có cả 2 tháng hoặc xuất hiện ở 1 tháng)
    mom_header_row = None
    if prev_cats:
        mom_header_row = len(vals)
        vals.append(["📊 SO SÁNH VỚI THÁNG TRƯỚC", "T này", "T trước", "Δ VND", "%Δ", ""])
        all_cats = set(prev_cats.keys()) | {c for c, _, _ in cat_rows}
        curr_map = {c: t for c, _, t in cat_rows}
        mom_data = []
        for c in all_cats:
            t_now = curr_map.get(c, 0)
            t_prev = prev_cats.get(c, 0)
            delta = t_now - t_prev
            mom_data.append((c, t_now, t_prev, delta))
        mom_data.sort(key=lambda x: -abs(x[3]))
        for c, t_now, t_prev, delta in mom_data:
            pct_str = ""
            if t_prev:
                pct = (t_now - t_prev) / t_prev * 100
                pct_str = f"{'+' if pct > 0 else ''}{pct:.1f}%"
            elif t_now:
                pct_str = "NEW"
            arrow = "▲" if delta > 0 else ("▼" if delta < 0 else "=")
            vals.append([c, t_now, t_prev, f"{arrow} {delta:+,}", pct_str, ""])
        vals.append(["", "", "", "", "", ""])
    # RECOMMENDATION placeholder
    reco_header_row = len(vals)
    vals.append(["💡 RECOMMENDATION TIẾT KIỆM (AI sẽ điền)", "", "", "", "", ""])
    for _ in range(8):  # 8 empty rows for AI to fill
        vals.append(["", "", "", "", "", ""])
    reco_end_row = len(vals)

    # ---------- Create/clear tab ----------
    meta = sheets.spreadsheets().get(spreadsheetId=sheet_id).execute()
    existing = {s["properties"]["title"]: s["properties"]["sheetId"] for s in meta["sheets"]}
    if tab not in existing:
        sheets.spreadsheets().batchUpdate(spreadsheetId=sheet_id, body={
            "requests": [{"addSheet": {"properties": {"title": tab}}}]
        }).execute()
        meta = sheets.spreadsheets().get(spreadsheetId=sheet_id).execute()
        existing = {s["properties"]["title"]: s["properties"]["sheetId"] for s in meta["sheets"]}
    gid = existing[tab]

    # Remove old dimension groups (idempotent re-run)
    try:
        meta_full = sheets.spreadsheets().get(spreadsheetId=sheet_id, includeGridData=False).execute()
        for s in meta_full["sheets"]:
            if s["properties"]["sheetId"] == gid:
                for g in s.get("rowGroups", []):
                    sheets.spreadsheets().batchUpdate(spreadsheetId=sheet_id, body={
                        "requests": [{"deleteDimensionGroup": {"range": g["range"]}}]
                    }).execute()
                break
    except Exception as e:
        print(f"  (group cleanup skipped: {e})")
    # Rows collapsed by the old groups stay hidden after the groups are deleted — unhide all.
    try:
        sheets.spreadsheets().batchUpdate(spreadsheetId=sheet_id, body={"requests": [{
            "updateDimensionProperties": {
                "range": {"sheetId": gid, "dimension": "ROWS"},
                "properties": {"hiddenByUser": False}, "fields": "hiddenByUser"}}]}).execute()
    except Exception as e:
        print(f"  (unhide skipped: {e})")

    sheets.spreadsheets().values().clear(spreadsheetId=sheet_id, range=f"{tab}!A:Z").execute()
    sheets.spreadsheets().values().update(
        spreadsheetId=sheet_id, range=f"{tab}!A1",
        valueInputOption="RAW", body={"values": vals}
    ).execute()

    # ---------- Formatting requests ----------
    requests = []
    # Freeze top row + auto-resize cols
    requests.append({"updateSheetProperties": {
        "properties": {"sheetId": gid, "gridProperties": {"frozenRowCount": 1}},
        "fields": "gridProperties.frozenRowCount"}})
    # Title row: merge A1:F1, big bold white on dark teal bg
    requests.append({"mergeCells": {
        "range": {"sheetId": gid, "startRowIndex": 0, "endRowIndex": 1, "startColumnIndex": 0, "endColumnIndex": 6},
        "mergeType": "MERGE_ALL"}})
    requests.append({"repeatCell": {
        "range": {"sheetId": gid, "startRowIndex": 0, "endRowIndex": 1, "startColumnIndex": 0, "endColumnIndex": 6},
        "cell": {"userEnteredFormat": {
            "backgroundColor": {"red": 0.15, "green": 0.35, "blue": 0.55},
            "horizontalAlignment": "CENTER",
            "textFormat": {"foregroundColor": {"red": 1, "green": 1, "blue": 1}, "bold": True, "fontSize": 14}}},
        "fields": "userEnteredFormat(backgroundColor,horizontalAlignment,textFormat)"}})
    # Stats rows 3-5: bold label, format VND cells
    requests.append({"repeatCell": {
        "range": {"sheetId": gid, "startRowIndex": 2, "endRowIndex": 5, "startColumnIndex": 0, "endColumnIndex": 1},
        "cell": {"userEnteredFormat": {"textFormat": {"bold": True}}},
        "fields": "userEnteredFormat.textFormat"}})
    # Color the total delta cell
    if total_delta is not None:
        _, color = _fmt_delta(total_delta)
        if color:
            requests.append({"repeatCell": {
                "range": {"sheetId": gid, "startRowIndex": 2, "endRowIndex": 3, "startColumnIndex": 3, "endColumnIndex": 5},
                "cell": {"userEnteredFormat": {"textFormat": {"foregroundColor": {"red": color[0], "green": color[1], "blue": color[2]}, "bold": True}}},
                "fields": "userEnteredFormat.textFormat"}})
    # BY SOURCE header
    requests.append({"repeatCell": {
        "range": {"sheetId": gid, "startRowIndex": by_source_header_row, "endRowIndex": by_source_header_row + 1, "startColumnIndex": 0, "endColumnIndex": 6},
        "cell": {"userEnteredFormat": {
            "backgroundColor": {"red": 0.85, "green": 0.92, "blue": 0.98},
            "textFormat": {"bold": True}}},
        "fields": "userEnteredFormat(backgroundColor,textFormat)"}})
    # BY CATEGORY header
    requests.append({"repeatCell": {
        "range": {"sheetId": gid, "startRowIndex": by_cat_header_row, "endRowIndex": by_cat_header_row + 1, "startColumnIndex": 0, "endColumnIndex": 6},
        "cell": {"userEnteredFormat": {
            "backgroundColor": {"red": 0.85, "green": 0.92, "blue": 0.98},
            "textFormat": {"bold": True}}},
        "fields": "userEnteredFormat(backgroundColor,textFormat)"}})
    # MoM header
    if mom_header_row is not None:
        requests.append({"repeatCell": {
            "range": {"sheetId": gid, "startRowIndex": mom_header_row, "endRowIndex": mom_header_row + 1, "startColumnIndex": 0, "endColumnIndex": 6},
            "cell": {"userEnteredFormat": {
                "backgroundColor": {"red": 0.95, "green": 0.95, "blue": 0.80},
                "textFormat": {"bold": True}}},
            "fields": "userEnteredFormat(backgroundColor,textFormat)"}})
    # RECOMMENDATION header
    requests.append({"repeatCell": {
        "range": {"sheetId": gid, "startRowIndex": reco_header_row, "endRowIndex": reco_header_row + 1, "startColumnIndex": 0, "endColumnIndex": 6},
        "cell": {"userEnteredFormat": {
            "backgroundColor": {"red": 1.0, "green": 0.92, "blue": 0.70},
            "textFormat": {"bold": True, "fontSize": 11}}},
        "fields": "userEnteredFormat(backgroundColor,textFormat)"}})
    # Number format for col B (count/amount) + col C (amount) + col D (mom delta)
    # Col B as int with thousand sep
    requests.append({"repeatCell": {
        "range": {"sheetId": gid, "startRowIndex": 2, "endRowIndex": reco_end_row, "startColumnIndex": 1, "endColumnIndex": 2},
        "cell": {"userEnteredFormat": {"numberFormat": {"type": "NUMBER", "pattern": "#,##0"}}},
        "fields": "userEnteredFormat.numberFormat"}})
    # Col C as int VND
    requests.append({"repeatCell": {
        "range": {"sheetId": gid, "startRowIndex": 2, "endRowIndex": reco_end_row, "startColumnIndex": 2, "endColumnIndex": 3},
        "cell": {"userEnteredFormat": {"numberFormat": {"type": "NUMBER", "pattern": "#,##0"}}},
        "fields": "userEnteredFormat.numberFormat"}})
    # Col D as percent for source rows (rows are stored as 0..1) - apply only to source block
    src_start = by_source_header_row + 1
    src_end = src_start + len(src_sorted)
    if src_end > src_start:
        requests.append({"repeatCell": {
            "range": {"sheetId": gid, "startRowIndex": src_start, "endRowIndex": src_end, "startColumnIndex": 3, "endColumnIndex": 4},
            "cell": {"userEnteredFormat": {"numberFormat": {"type": "PERCENT", "pattern": "0.0%"}}},
            "fields": "userEnteredFormat.numberFormat"}})
    # Col D as percent for category rows (only the header + cat rows, NOT detail rows under)
    # We apply per-cat-row individually
    for c_idx, (c, n, t) in enumerate(cat_rows):
        # Find this cat's row in vals (recompute since interleaved)
        pass
    # Simpler: apply percent format to col D for the whole BY CATEGORY block, detail rows have empty col D so no harm
    cat_first = by_cat_header_row + 1
    cat_last = cat_first
    if cat_rows:
        # last cat row + all detail rows
        # Calculate: by_cat_header_row + 1 + sum(cat + detail) for all cats
        n_cats = len(cat_rows)
        n_details = sum(len(cat[c]["rows"]) for c, _, _ in cat_rows)
        cat_last = cat_first + n_cats + n_details
        requests.append({"repeatCell": {
            "range": {"sheetId": gid, "startRowIndex": cat_first, "endRowIndex": cat_last, "startColumnIndex": 3, "endColumnIndex": 4},
            "cell": {"userEnteredFormat": {"numberFormat": {"type": "PERCENT", "pattern": "0.0%"}}},
            "fields": "userEnteredFormat.numberFormat"}})
    # Column widths
    requests.append({"updateDimensionProperties": {
        "range": {"sheetId": gid, "dimension": "COLUMNS", "startIndex": 0, "endIndex": 1},
        "properties": {"pixelSize": 260},
        "fields": "pixelSize"}})
    requests.append({"updateDimensionProperties": {
        "range": {"sheetId": gid, "dimension": "COLUMNS", "startIndex": 1, "endIndex": 6},
        "properties": {"pixelSize": 130},
        "fields": "pixelSize"}})
    # Add dimension groups for each category's detail rows
    for gstart, gend in cat_group_ranges:
        requests.append({"addDimensionGroup": {
            "range": {"sheetId": gid, "dimension": "ROWS", "startIndex": gstart, "endIndex": gend}}})

    if requests:
        sheets.spreadsheets().batchUpdate(spreadsheetId=sheet_id, body={"requests": requests}).execute()

    # Collapse all dimension groups after creation
    if cat_group_ranges:
        collapse_reqs = [{"updateDimensionGroup": {
            "dimensionGroup": {
                "range": {"sheetId": gid, "dimension": "ROWS", "startIndex": gs, "endIndex": ge},
                "depth": 1, "collapsed": True},
            "fields": "collapsed"}} for gs, ge in cat_group_ranges]
        try:
            sheets.spreadsheets().batchUpdate(spreadsheetId=sheet_id, body={"requests": collapse_reqs}).execute()
        except Exception as e:
            print(f"  (collapse skipped: {e})")

    reco_range = f"{tab}!A{reco_header_row + 2}:F{reco_end_row}"
    print(f"  Summary tab updated: {tab}")
    print(f"  RECO_RANGE={reco_range}  (8 empty rows ready for AI recommendation)")
    return tab, total, cat_rows, src


# ---------------- Tab "Chưa rõ YYYY-MM" (Hùng tự điền) ----------------
CATEGORY_CHOICES = [
    RENT_CATEGORY, "Đi chợ / Siêu thị", "Ăn uống ngoài", MOMO_SPEND_CATEGORY, "Mua sắm online",
    "Di chuyển (Grab/Xanh SM)", "Xe ô tô", "Đi chơi / Du lịch", "Sức khoẻ & Thể thao", "Y tế / Viện phí",
    "Sách / Học tập", "Giải trí: Subscription", "Công việc: AI / Tools", "Đất / BĐS", "Gia đình / Người thân",
    "Quà tặng / Hiếu hỉ", "Phí ngân hàng", "Khác",
    "Loại: Cho mượn", "Loại: Trả nợ", "Loại: Chi cho công ty (Encycom)", "Loại: Chi riêng cho em",
    "Loại: Chuyển nội bộ", MOMO_TOPUP_CATEGORY,
]
SOURCE_LABELS = {
    "TPBANK_TKTT": "TPBank – TK thanh toán (chuyển khoản)",
    "TPBANK_VISA": "TPBank – thẻ Visa 7606",
    "TPBANK_JCB": "TPBank – thẻ JCB 8272",
    "VCB_TRANSFER": "Vietcombank – chuyển khoản",
    "VCB_CARD": "Vietcombank – thẻ",
    "BINANCE_CARD": "Binance Card 2484",
    "MOMO": "MoMo",
}
UNKNOWN_HEADER = ["Ngày", "Giờ", "Từ đâu (bank / thẻ)", "Số tiền", "Nội dung CK / tên merchant", "Mã GD",
                  "Gợi ý (tự tìm từ email)", "✍️ Khoản chi gì (mày điền)", "✍️ Phân loại (chọn)", "key"]


def row_key(r):
    tid = (r["raw"] or {}).get("txn_id")
    return tid or f"{r['date']}|{r['amount_vnd']}"


def read_unknown_tab(sheets, sheet_id, year, month):
    """Đọc những gì Hùng đã điền ở tab Chưa rõ → overrides {key: {category, user_note}}."""
    tab = f"Chưa rõ {year}-{month:02d}"
    try:
        vals = sheets.spreadsheets().values().get(
            spreadsheetId=sheet_id, range=f"'{tab}'!A1:J500").execute().get("values", [])
    except HttpError:
        return {}
    out = {}
    for r in vals[1:]:
        r = r + [""] * (10 - len(r))
        note, cat, key = r[7].strip(), r[8].strip(), r[9].strip()
        if key and (note or cat):
            out[key] = {"category": cat or "Khác", **({"user_note": note} if note else {}), "_from_tab": True}
    return out


def write_unknown_tab(sheets, sheet_id, year, month, rows, filled):
    """Liệt kê các khoản còn "Chưa rõ" + các khoản Hùng đã điền (giữ nguyên chỗ đã điền)."""
    tab = f"Chưa rõ {year}-{month:02d}"
    items = [r for r in rows if (r["category"] == UNKNOWN_CATEGORY and not r["exclude_from_spending"]) or row_key(r) in filled]
    items.sort(key=lambda r: (r["date"], r["time"]))
    vals = [UNKNOWN_HEADER]
    for r in items:
        k = row_key(r)
        f = filled.get(k, {})
        hint = r["purpose"] if not f else ""
        vals.append([r["date"], r["time"], SOURCE_LABELS.get(r["source"], r["source"]), r["amount_vnd"],
                     r["merchant"], (r["raw"] or {}).get("txn_id", ""), hint,
                     f.get("user_note", ""), f.get("category", "") if f else "", k])
    meta = sheets.spreadsheets().get(spreadsheetId=sheet_id).execute()
    existing = {x["properties"]["title"]: x["properties"]["sheetId"] for x in meta["sheets"]}
    if tab not in existing:
        res = sheets.spreadsheets().batchUpdate(spreadsheetId=sheet_id, body={
            "requests": [{"addSheet": {"properties": {"title": tab}}}]}).execute()
        gid = res["replies"][0]["addSheet"]["properties"]["sheetId"]
    else:
        gid = existing[tab]
    sheets.spreadsheets().values().clear(spreadsheetId=sheet_id, range=f"'{tab}'!A:Z").execute()
    sheets.spreadsheets().values().update(spreadsheetId=sheet_id, range=f"'{tab}'!A1",
                                          valueInputOption="RAW", body={"values": vals}).execute()
    n = len(vals)
    sheets.spreadsheets().batchUpdate(spreadsheetId=sheet_id, body={"requests": [
        {"updateSheetProperties": {"properties": {"sheetId": gid, "gridProperties": {"frozenRowCount": 1}},
                                   "fields": "gridProperties.frozenRowCount"}},
        {"repeatCell": {"range": {"sheetId": gid, "startRowIndex": 0, "endRowIndex": 1},
                        "cell": {"userEnteredFormat": {"textFormat": {"bold": True},
                                                       "backgroundColor": {"red": 0.85, "green": 0.9, "blue": 1.0}}},
                        "fields": "userEnteredFormat(textFormat,backgroundColor)"}},
        {"repeatCell": {"range": {"sheetId": gid, "startRowIndex": 0, "endRowIndex": max(n, 2),
                                  "startColumnIndex": 7, "endColumnIndex": 9},
                        "cell": {"userEnteredFormat": {"backgroundColor": {"red": 1.0, "green": 0.96, "blue": 0.8}}},
                        "fields": "userEnteredFormat.backgroundColor"}},
        {"repeatCell": {"range": {"sheetId": gid, "startRowIndex": 1, "startColumnIndex": 3, "endColumnIndex": 4},
                        "cell": {"userEnteredFormat": {"numberFormat": {"type": "NUMBER", "pattern": "#,##0"}}},
                        "fields": "userEnteredFormat.numberFormat"}},
        {"setDataValidation": {"range": {"sheetId": gid, "startRowIndex": 1, "endRowIndex": max(n, 2),
                                         "startColumnIndex": 8, "endColumnIndex": 9},
                               "rule": {"condition": {"type": "ONE_OF_LIST",
                                                      "values": [{"userEnteredValue": c} for c in CATEGORY_CHOICES]},
                                        "showCustomUi": True, "strict": False}}},
        {"updateDimensionProperties": {"range": {"sheetId": gid, "dimension": "COLUMNS", "startIndex": 0, "endIndex": 9},
                                       "properties": {"pixelSize": 150}, "fields": "pixelSize"}},
        {"updateDimensionProperties": {"range": {"sheetId": gid, "dimension": "COLUMNS", "startIndex": 4, "endIndex": 5},
                                       "properties": {"pixelSize": 300}, "fields": "pixelSize"}},
        {"updateDimensionProperties": {"range": {"sheetId": gid, "dimension": "COLUMNS", "startIndex": 6, "endIndex": 8},
                                       "properties": {"pixelSize": 320}, "fields": "pixelSize"}},
        {"updateDimensionProperties": {"range": {"sheetId": gid, "dimension": "COLUMNS", "startIndex": 9, "endIndex": 10},
                                       "properties": {"hiddenByUser": True}, "fields": "hiddenByUser"}},
    ]}).execute()
    print(f"  Tab {tab}: {len(items)} khoản ({sum(1 for r in items if row_key(r) in filled)} đã điền)")
    return tab, gid


def write_pending_tab(sheets, sheet_id, year, month, ambiguous_rows, tg_msg_id=None, need_momo=False):
    """Write tab `Pending YYYY-MM` with ambiguous transactions."""
    tab = f"Pending {year}-{month:02d}"
    vals = [["#", "Date", "Source", "Amount VND", "Merchant", "Note", "txn_id", "Current Category", "Status", "Gợi ý"]]
    for i, r in enumerate(ambiguous_rows, 1):
        vals.append([i, r["date"], r["source"], r["amount_vnd"], r["merchant"], r["note"],
                     r["raw"].get("txn_id", ""), r["category"], "PENDING", r.get("purpose", "")])
    if need_momo:
        vals.append([])
        vals.append(["momo_needed", f"{year}-{month:02d}", "Chưa có số chi tiêu MoMo thực tế → hỏi Hùng"])
    if tg_msg_id:
        vals.append([])
        vals.append(["telegram_msg_id", tg_msg_id])
    vals.append([])
    vals.append(["timestamp", datetime.now().strftime("%Y-%m-%d %H:%M:%S")])

    meta = sheets.spreadsheets().get(spreadsheetId=sheet_id).execute()
    existing = {s["properties"]["title"]: s["properties"]["sheetId"] for s in meta["sheets"]}
    if tab not in existing:
        sheets.spreadsheets().batchUpdate(spreadsheetId=sheet_id, body={
            "requests": [{"addSheet": {"properties": {"title": tab}}}]
        }).execute()
    sheets.spreadsheets().values().clear(spreadsheetId=sheet_id, range=f"{tab}!A:Z").execute()
    sheets.spreadsheets().values().update(
        spreadsheetId=sheet_id, range=f"{tab}!A1",
        valueInputOption="USER_ENTERED", body={"values": vals}
    ).execute()
    print(f"  Pending tab updated: {tab} ({len(ambiguous_rows)} ambiguous)")
    return tab


def detect_ambiguous(rows):
    """Return rows "Chưa rõ" AND amount >= AMBIGUOUS_MIN_VND, not excluded."""
    return sorted(
        [r for r in rows
         if r["category"] == AMBIGUOUS_CATEGORY
         and r["amount_vnd"] >= AMBIGUOUS_MIN_VND
         and not r["exclude_from_spending"]],
        key=lambda r: -r["amount_vnd"]
    )


def write_quarter_tab(sheets, sheet_id, year, quarter, all_rows_by_month):
    """all_rows_by_month: {(y,m): [rows]} for 3 months of quarter."""
    tab = f"Quarter Q{quarter}-{year}"
    spending_all = []
    for (y,m), rows in sorted(all_rows_by_month.items()):
        spending_all.extend([r for r in rows if not r["exclude_from_spending"]])
    total = sum(r["amount_vnd"] for r in spending_all)

    cat = defaultdict(lambda: {"count":0,"total":0})
    for r in spending_all:
        c = cat[r["category"]]; c["count"] += 1; c["total"] += r["amount_vnd"]
    cat_rows = sorted([(k,v["count"],v["total"]) for k,v in cat.items()], key=lambda x: -x[2])

    monthly_totals = {}
    for (y,m), rows in sorted(all_rows_by_month.items()):
        sp = [r for r in rows if not r["exclude_from_spending"]]
        monthly_totals[(y,m)] = sum(r["amount_vnd"] for r in sp)

    vals = [
        [f"QUARTER Q{quarter}/{year}", "", "", ""],
        ["", "", "", ""],
        ["TỔNG Q", f"{total:,} VND", "", ""],
        ["Số giao dịch", str(len(spending_all)), "", ""],
        ["Trung bình / tháng", f"{total // 3:,} VND", "", ""],
        ["", "", "", ""],
        ["BY MONTH", "Total VND", "%", ""],
    ]
    for (y,m), t in monthly_totals.items():
        vals.append([f"{y}-{m:02d}", t, f"{t/total*100:.1f}%" if total else "0%", ""])
    vals.append(["", "", "", ""])
    vals.append(["BY CATEGORY (Q tổng)", "Số GD", "Total VND", "%"])
    for c, n, t in cat_rows:
        vals.append([c, n, t, f"{t/total*100:.1f}%" if total else "0%"])

    meta = sheets.spreadsheets().get(spreadsheetId=sheet_id).execute()
    existing = {s["properties"]["title"]: s["properties"]["sheetId"] for s in meta["sheets"]}
    if tab not in existing:
        sheets.spreadsheets().batchUpdate(spreadsheetId=sheet_id, body={
            "requests": [{"addSheet": {"properties": {"title": tab}}}]
        }).execute()
    sheets.spreadsheets().values().clear(spreadsheetId=sheet_id, range=f"{tab}!A:Z").execute()
    sheets.spreadsheets().values().update(
        spreadsheetId=sheet_id, range=f"{tab}!A1",
        valueInputOption="USER_ENTERED", body={"values": vals}
    ).execute()
    print(f"  Quarter tab: {tab}, total={total:,}")
    return tab, total, cat_rows, monthly_totals


# ---------------- Email ----------------
def build_email_html(year, month, total, cat_rows, src, sheet_url, quarter_info=None,
                     ambiguous_rows=None, mode="final"):
    cat_html = "\n".join(
        f"<tr><td>{c}</td><td align=right>{n}</td><td align=right>{t:,}</td><td align=right>{t/total*100:.1f}%</td></tr>"
        for c, n, t in cat_rows[:15]
    )
    src_html = "\n".join(
        f"<tr><td>{s}</td><td align=right>{v['count']}</td><td align=right>{v['total']:,}</td></tr>"
        for s, v in sorted(src.items(), key=lambda x: -x[1]['total'])
    )
    extra = ""
    if quarter_info:
        qtab, qtotal, qcat, monthly = quarter_info
        m_html = "\n".join(f"<tr><td>{y}-{m:02d}</td><td align=right>{t:,}</td></tr>" for (y,m),t in monthly.items())
        qc_html = "\n".join(f"<tr><td>{c}</td><td align=right>{n}</td><td align=right>{t:,}</td></tr>" for c,n,t in qcat[:10])
        extra = f"""
        <h2>📊 QUARTERLY REPORT</h2>
        <p><b>Total quarter: {qtotal:,} VND</b> | Avg/month: {qtotal//3:,} VND</p>
        <h3>By Month</h3>
        <table border=1 cellpadding=5><tr><th>Month</th><th>Total</th></tr>{m_html}</table>
        <h3>Top 10 Category (Quarter)</h3>
        <table border=1 cellpadding=5><tr><th>Category</th><th>#</th><th>Total</th></tr>{qc_html}</table>
        """
    amb_html = ""
    if ambiguous_rows:
        amb_rows_html = "\n".join(
            f"<tr><td>{i}</td><td>{r['date']}</td><td align=right>{r['amount_vnd']:,}</td><td>{r['merchant']}</td></tr>"
            for i, r in enumerate(ambiguous_rows, 1)
        )
        amb_html = f"""
        <div style="background:#fff8e1;padding:15px;border-left:4px solid #ff9800;margin:15px 0">
        <h3>⏳ {len(ambiguous_rows)} giao dịch cần clarify</h3>
        <p>Tao đã gửi Telegram hỏi chi tiết. Mày reply Telegram → tao sẽ update sheet + gửi mail FINAL với category đúng.</p>
        <table border=1 cellpadding=5><tr><th>#</th><th>Date</th><th>Amount VND</th><th>Merchant</th></tr>{amb_rows_html}</table>
        </div>
        """
    title = "💸 Báo cáo chi tiêu (PRELIMINARY)" if mode == "preliminary" else "💸 Báo cáo chi tiêu (FINAL)"
    return f"""<html><body style="font-family:Arial,sans-serif">
    <h1>{title} — {month:02d}/{year}</h1>
    <p><b>Tổng chi tiêu: {total:,} VND</b></p>
    <p>📊 <a href="{sheet_url}">Mở Google Sheet đầy đủ</a></p>
    {amb_html}

    <h2>Phân bổ theo nguồn</h2>
    <table border=1 cellpadding=5><tr><th>Nguồn</th><th>Số GD</th><th>Total VND</th></tr>{src_html}</table>

    <h2>Top 15 danh mục</h2>
    <table border=1 cellpadding=5><tr><th>Category</th><th>#</th><th>Total VND</th><th>%</th></tr>{cat_html}</table>

    {extra}

    <hr>
    <p><small>Auto-generated by spending_pipeline.py • {datetime.now().strftime('%Y-%m-%d %H:%M')}</small></p>
    </body></html>"""


# ---------------- Main ----------------
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--month", help="YYYY-MM (default: previous month)")
    ap.add_argument("--mode", choices=["preliminary", "final"], default="preliminary",
                    help="preliminary = first run, detect ambiguous + Telegram ask + PRELIM email; final = after user reply, send FINAL email")
    ap.add_argument("--include-quarter", action="store_true", help="Force quarterly report")
    ap.add_argument("--auto-quarter", action="store_true", help="Auto-detect end-of-quarter")
    ap.add_argument("--no-email", action="store_true", help="Skip sending email")
    ap.add_argument("--no-telegram", action="store_true", help="Skip Telegram")
    ap.add_argument("--overrides", help="Path to overrides JSON file")
    ap.add_argument("--momo", type=int, help="Chi tiêu MoMo thực tế của tháng (VND, theo app MoMo)")
    args = ap.parse_args()

    # Determine month
    if args.month:
        y, m = map(int, args.month.split("-"))
    else:
        y, m = previous_month()
    print(f"Target month: {y}-{m:02d}")

    creds = get_creds()
    gmail = svc("gmail", "v1", creds)
    sheets = svc("sheets", "v4", creds)

    sheet_id = os.environ.get("SHEET_ID", "1tnwApdgGLF1qG_b_lIclO78hJHGo6ZUtXmpnKYrKb8A")
    notify_emails_str = os.environ.get("NOTIFY_EMAILS", "hung216mc@gmail.com,duongngoccongkhanh@gmail.com")
    notify_emails = [e.strip() for e in notify_emails_str.split(",") if e.strip()]
    overrides = {}
    # Layer 1: default file in repo
    if (HERE / "overrides.json").exists():
        overrides.update(json.loads((HERE / "overrides.json").read_text(encoding="utf-8")))
    # Layer 2: file local (gitignored) — kết quả tra cứu + reply của Hùng, giữ giữa các lần chạy
    if (HERE / "overrides.local.json").exists():
        overrides.update(json.loads((HERE / "overrides.local.json").read_text(encoding="utf-8")))
    # Layer 3: runtime additions (CLI > env)
    if args.overrides:
        overrides.update(json.loads(Path(args.overrides).read_text(encoding="utf-8")))
    elif os.environ.get("OVERRIDES_JSON"):
        overrides.update(json.loads(os.environ["OVERRIDES_JSON"]))

    # Fetch + upload current month
    momo_spend = load_momo_spend(y, m, args.momo)
    # Những gì Hùng đã điền ở tab "Chưa rõ YYYY-MM" thắng mọi override khác
    filled = read_unknown_tab(sheets, sheet_id, y, m)
    overrides.update(filled)
    rows = fetch_month(gmail, y, m, overrides, momo_spend)
    upload_month_tab(sheets, sheet_id, rows, y, m)
    unknown_tab, unknown_gid = write_unknown_tab(sheets, sheet_id, y, m, rows, filled)
    _, total, cat_rows, src = write_summary_tab(sheets, sheet_id, y, m, rows)

    # Quarterly logic
    quarter_info = None
    is_quarter_start = (m in [12, 3, 6, 9])  # if reporting Mar/Jun/Sep/Dec = end of quarter
    if args.include_quarter or (args.auto_quarter and is_quarter_start):
        # Find quarter of target month
        q = (m - 1) // 3 + 1
        q_first_m = (q - 1) * 3 + 1
        all_q = {}
        for qm in range(q_first_m, q_first_m + 3):
            print(f"== Fetching quarter month {y}-{qm:02d} ==")
            if (y, qm) == (y, m):
                all_q[(y, qm)] = rows  # reuse
            else:
                all_q[(y, qm)] = fetch_month(gmail, y, qm, overrides, load_momo_spend(y, qm))
                upload_month_tab(sheets, sheet_id, all_q[(y, qm)], y, qm)
                write_summary_tab(sheets, sheet_id, y, qm, all_q[(y, qm)])
        quarter_info = write_quarter_tab(sheets, sheet_id, y, q, all_q)

    # Detect ambiguous (only spending rows where category is "Khác" and amount large)
    ambiguous = detect_ambiguous(rows)
    if ambiguous:
        print(f"\nAmbiguous ({len(ambiguous)}):")
        for r in ambiguous:
            print(f"  {r['date']} | {r['amount_vnd']:>12,} | {r['merchant'][:60]} | src={r['source']}")
    sheet_url = f"https://docs.google.com/spreadsheets/d/{sheet_id}/edit"

    # Preliminary: ghi Pending tab (cho bước tra cứu + finalize đọc), hỏi Hùng qua Telegram
    tg_msg_id = None
    need_momo = momo_spend is None
    if args.mode == "preliminary" and (ambiguous or need_momo):
        if not args.no_telegram:
            lines = [f"💸 <b>Chi tiêu {m:02d}/{y}: {total:,} VND</b>",
                     f"📊 <a href='{sheet_url}'>Sheet</a>", ""]
            if ambiguous:
                lines += [f"⏳ <b>{len(ambiguous)} khoản chưa rõ</b> (≥{AMBIGUOUS_MIN_VND:,}) — điền ở tab "
                          f"<a href='{sheet_url}#gid={unknown_gid}'>{unknown_tab}</a> hoặc reply tin này:", ""]
                for i, r in enumerate(ambiguous, 1):
                    lines.append(f"<b>{i}.</b> {r['date']} — <b>{r['amount_vnd']:,}</b> VND")
                    lines.append(f"   <code>{(r['merchant'] or '')[:50]}</code>")
                    if r.get("purpose"):
                        lines.append(f"   💡 {html_lib.escape(r['purpose'][:120])}")
                lines.append("")
            if need_momo:
                lines.append(f"📱 <b>Gửi số chi tiêu MoMo tháng {m:02d}</b> (app MoMo → Quản lý chi tiêu), vd: <code>momo 3.923.300</code>")
                lines.append("")
            lines.append("👉 <i>Reply tin này, tao tự hiểu (vd: '1 tiền nhà, 2 cho mẹ đi SG, momo 4tr2'). Sau khi rep, mai/2 hôm sau tao auto update email FINAL.</i>")
            tg_msg_id = telegram_send("\n".join(lines))
            print(f"Telegram sent (msg_id={tg_msg_id})")
        write_pending_tab(sheets, sheet_id, y, m, ambiguous, tg_msg_id, need_momo=need_momo)
    elif args.mode == "final":
        # Clear pending tab status
        try:
            tab = f"Pending {y}-{m:02d}"
            sheets.spreadsheets().values().clear(spreadsheetId=sheet_id, range=f"{tab}!A:Z").execute()
            sheets.spreadsheets().values().update(
                spreadsheetId=sheet_id, range=f"{tab}!A1", valueInputOption="USER_ENTERED",
                body={"values": [["RESOLVED", datetime.now().strftime("%Y-%m-%d %H:%M:%S")]]}
            ).execute()
            print(f"Cleared pending tab")
        except Exception as e:
            print(f"  (no pending tab to clear: {e})")

    # Email
    if not args.no_email:
        mode_tag = "PRELIM" if args.mode == "preliminary" and (ambiguous or need_momo) else "FINAL"
        subject = f"💸 [{mode_tag}] Chi tiêu {m:02d}/{y}: {total:,} VND"
        if quarter_info:
            subject += f" + Q{(m-1)//3+1}"
        html = build_email_html(y, m, total, cat_rows, src, sheet_url, quarter_info,
                                ambiguous_rows=ambiguous if mode_tag == "PRELIM" else None,
                                mode="preliminary" if mode_tag == "PRELIM" else "final")
        text = f"[{mode_tag}] Chi tiêu {m:02d}/{y}: {total:,} VND\nSheet: {sheet_url}"
        if mode_tag == "PRELIM":
            text += f"\n\nCòn {len(ambiguous)} GD chờ clarify. Check Telegram."
        gmail_send(gmail, notify_emails, subject, html, text)
        print(f"Email sent → {notify_emails}")

    print(f"\n✅ DONE [{args.mode}] — Total: {total:,} VND, Ambiguous: {len(ambiguous)}\n   Sheet: {sheet_url}")


if __name__ == "__main__":
    main()
