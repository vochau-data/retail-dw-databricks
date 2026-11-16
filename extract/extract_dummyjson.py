"""
Lay du lieu tu API mien phi DummyJSON va luu thanh file JSON Lines.
Chay tu thu muc retail_dw_databricks:
    python extract/extract_dummyjson.py                      # lay du lieu binh thuong
    python extract/extract_dummyjson.py --simulate-changes   # gia lap du lieu thay doi (hoc SCD2 + incremental)
"""
import argparse
import copy
import json
import logging
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

BASE_URL = "https://dummyjson.com"
PAGE_SIZE = 50                      # moi lan goi API lay 50 ban ghi (phan trang)
OUT_DIR = Path("landing/dummyjson") # noi luu file

# endpoint : ten danh sach trong ket qua tra ve
ENTITIES = {"products": "products", "users": "users", "carts": "carts"}

# Khong luu thong tin nhay cam (du la du lieu gia)
SENSITIVE_USER_FIELDS = ["password", "ssn", "ein", "bank", "crypto", "ip", "macAddress", "userAgent"]

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger("extract")


def get_json(url, params, retries=3):
    """Goi API; neu loi thi thu lai toi da 3 lan (cho 2s, 4s, 8s)."""
    for attempt in range(1, retries + 1):
        try:
            resp = requests.get(url, params=params, timeout=20)
            resp.raise_for_status()
            return resp.json()
        except requests.RequestException as err:
            if attempt == retries:
                raise
            log.warning("Loi %s, thu lai lan %s...", err, attempt + 1)
            time.sleep(2 ** attempt)


def fetch_all(entity):
    """Lay het du lieu bang phan trang: limit=50, skip=0, 50, 100, ..."""
    records, skip = [], 0
    while True:
        data = get_json(f"{BASE_URL}/{entity}", {"limit": PAGE_SIZE, "skip": skip})
        page = data[ENTITIES[entity]]
        records.extend(page)
        log.info("%s: fetched %s/%s", entity, len(records), data["total"])
        skip += PAGE_SIZE
        if not page or skip >= data["total"]:
            return records


def simulate_changes(entity, records):
    """
    DummyJSON la du lieu tinh -> tu tao thay doi de co cai ma hoc:
      products: tang gia 10% cho san pham 1, 2, 3       -> dim_product co phien ban moi (SCD2)
      users:    doi thanh pho cua khach 1 va 2          -> dim_customer co phien ban moi (SCD2)
      carts:    them 5 don moi (id 1001-1005) cua khach 1 va 2 -> fact_sales them dong moi (incremental)
    """
    if entity == "products":
        for p in records[:3]:
            p["price"] = round(p["price"] * 1.10, 2)
    elif entity == "users":
        for u, city in zip(records[:2], ["Ho Chi Minh City", "Ha Noi"]):
            u["address"]["city"] = city
    elif entity == "carts":
        for i in range(5):
            new_cart = copy.deepcopy(records[i])
            new_cart["id"] = 1001 + i
            new_cart["userId"] = 1 if i % 2 == 0 else 2
            records.append(new_cart)
    log.info("SIMULATED changes for %s", entity)
    return records


def save_jsonl(entity, records, run_id, extracted_at):
    """Moi dong trong file = 1 ban ghi JSON (dinh dang JSON Lines)."""
    out_file = OUT_DIR / entity / f"{entity}_{run_id}.json"
    out_file.parent.mkdir(parents=True, exist_ok=True)
    with out_file.open("w", encoding="utf-8") as f:
        for rec in records:
            rec["_extracted_at"] = extracted_at   # thoi diem lay du lieu
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    log.info("Saved %s rows -> %s", len(records), out_file)


def main():
    parser = argparse.ArgumentParser(description="Tai du lieu DummyJSON thanh JSON Lines")
    parser.add_argument("--simulate-changes", action="store_true",
                        help="gia lap du lieu thay doi de hoc SCD2 + incremental")
    args = parser.parse_args()

    now = datetime.now(timezone.utc)
    run_id = now.strftime("%Y%m%d_%H%M%S")      # moi lan chay -> 1 file moi, khong ghi de
    for entity in ENTITIES:
        records = fetch_all(entity)
        if entity == "users":
            for u in records:
                for field in SENSITIVE_USER_FIELDS:
                    u.pop(field, None)
        if args.simulate_changes:
            records = simulate_changes(entity, records)
        save_jsonl(entity, records, run_id, now.isoformat())
    log.info("DONE")


if __name__ == "__main__":
    main()