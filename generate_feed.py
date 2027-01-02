import csv
import io
import logging
import math
import os
import re
import time
import requests

# Celá URL exportu (vč. hashe) je v GitHub Secret MAMTEX_MERCHANT_FEED_URL – nikdy ji
# necommitovat ani nevypisovat do logu, repo i jeho logy jsou veřejné.
FEED_URL = os.environ.get("MAMTEX_MERCHANT_FEED_URL", "").strip()
OUTPUT_PATH = os.path.join(os.path.dirname(__file__), "docs", "feed.tsv")
REQUIRED_COLUMNS = ("code", "price", "purchasePrice", "supplier", "actionPrice")
MAX_RETRIES = 3
RETRY_DELAY = 5

logging.basicConfig(level=logging.INFO, format="%(message)s")
log = logging.getLogger(__name__)


def decode_csv(data: bytes) -> str:
    """Kódování se volí v šabloně exportu: UTF-8, jinak Windows-1250."""
    try:
        return data.decode("utf-8-sig")
    except UnicodeDecodeError:
        return data.decode("windows-1250")


def fetch_csv(url: str) -> str:
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = requests.get(url, timeout=(15, 180))
            resp.raise_for_status()
            return decode_csv(resp.content)
        except requests.RequestException as exc:
            # text výjimky obsahuje celou URL včetně hashe, proto jen typ a stavový kód
            status = exc.response.status_code if exc.response is not None else "-"
            log.warning("Attempt %d/%d failed: %s (HTTP %s)", attempt, MAX_RETRIES, type(exc).__name__, status)
            if attempt < MAX_RETRIES:
                time.sleep(RETRY_DELAY)
    raise RuntimeError(f"Failed to fetch feed after {MAX_RETRIES} attempts")


def parse_price(value: str) -> float:
    return float(value.replace(",", ".").strip())


def round_margin(margin_pct: float, step: float = 5) -> float:
    """Round half up (5;7.5;10...), unlike Python's round() which rounds half to even."""
    return math.floor(margin_pct / step + 0.5) * step


def format_margin(rounded: float) -> str:
    return str(int(rounded)) if rounded == int(rounded) else str(rounded)


def describe(raw: str) -> str:
    """Popis souboru pro chybovou hlášku. Bez obsahu, logy jsou veřejné."""
    start = raw.lstrip()[:200].lower()
    if "<html" in start or "<!doctype" in start:
        return "webová stránka (HTML), ne export"
    if start.startswith("<"):
        return "XML, potřebujeme CSV"
    if start.startswith("pk"):
        return "XLSX, potřebujeme CSV"
    header = raw.split("\n", 1)[0]
    counts = ", ".join(f"{name} {header.count(ch)}x" for name, ch in (("středník", ";"), ("čárka", ","), ("tabulátor", "\t")))
    return f"text, {raw.count(chr(10))} řádků, v hlavičce {counts}"


def process(raw_csv: str) -> tuple[list[dict], list[str]]:
    reader = csv.DictReader(io.StringIO(raw_csv), delimiter=";")
    missing = [c for c in REQUIRED_COLUMNS if c not in (reader.fieldnames or [])]
    if missing:
        raise SystemExit(
            f"V exportu chybí sloupce: {', '.join(missing)}. Zkontroluj šablonu v Shoptetu. "
            f"Stažený soubor: {describe(raw_csv)}"
        )
    rows = []
    skipped = []

    for record in reader:
        product_id = record.get("code", "").strip()
        price_raw = record.get("price", "").strip()
        purchase_raw = record.get("purchasePrice", "").strip()
        supplier = record.get("supplier", "").strip()

        if not purchase_raw:
            log.info("SKIP id=%s: missing purchasePrice", product_id)
            skipped.append(product_id)
            continue

        try:
            price = parse_price(price_raw)
            purchase = parse_price(purchase_raw)
        except ValueError:
            log.info("SKIP id=%s: non-numeric price/purchasePrice", product_id)
            skipped.append(product_id)
            continue

        if price == 0:
            log.info("SKIP id=%s: price is zero", product_id)
            skipped.append(product_id)
            continue

        margin_pct = (price - purchase) / price * 100
        rounded = round_margin(margin_pct)
        label = format_margin(rounded)

        action_label = ""
        action_raw = record.get("actionPrice", "").strip()
        if action_raw:
            try:
                action_price = parse_price(action_raw)
                if action_price > 0:
                    action_margin = (action_price - purchase) / action_price * 100
                    action_label = format_margin(round_margin(action_margin))
            except ValueError:
                pass

        rows.append({
            "id": product_id,
            "custom_label_2": label,
            "custom_label_3": supplier,
            "custom_label_4": action_label,
        })

    return rows, skipped


def write_tsv(rows: list[dict], path: str) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=["id", "custom_label_2", "custom_label_3", "custom_label_4"],
            delimiter="\t",
        )
        writer.writeheader()
        writer.writerows(rows)


def main() -> None:
    if not FEED_URL:
        raise SystemExit("Chybí proměnná prostředí MAMTEX_MERCHANT_FEED_URL")
    template = re.search(r"[?&]patternId=(-?\d+)", FEED_URL)
    log.info("Fetching feed, šablona exportu %s", template.group(1) if template else "?")
    raw = fetch_csv(FEED_URL)

    rows, skipped = process(raw)

    log.info("Writing %d rows to %s", len(rows), OUTPUT_PATH)
    write_tsv(rows, OUTPUT_PATH)
    log.info("Done. Skipped %d products.", len(skipped))


if __name__ == "__main__":
    main()
