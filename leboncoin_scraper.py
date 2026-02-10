#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Leboncoin Scraper — Full Coverage via Sliding Price Ranges

Strategy:
  cursor starts at 0, step = 200€
  1. Check [cursor, cursor+step] → count ads
  2. If count < 1000 → scrape all pages → move cursor forward
  3. If count >= 1000 → halve the step → retry same cursor
  4. After scraping, reset step to 200 and continue
  5. Stop when cursor >= MAX_PRICE (10000€ for rentals)

Install:
    pip install lbc pymongo python-dotenv
"""

import os
import time
import random
from datetime import datetime, timezone
from typing import Dict, List, Optional

from pymongo import MongoClient, ASCENDING
from pymongo.errors import DuplicateKeyError
from dotenv import load_dotenv

import lbc

load_dotenv()

# ============================================================
# CONFIGURATION
# ============================================================

MONGODB_URI = os.getenv("MONGODB_URI", "mongodb://72.60.215.111:27018")
MONGODB_DATABASE = os.getenv("MONGODB_DATABASE", "leboncoin")
COLLECTION_NAME = "locationsPlus"

# API limits
ADS_PER_PAGE = 35
API_RESULT_LIMIT = 1000
MAX_PAGES_PER_RANGE = 30

# Price range for rentals
MAX_PRICE = 10000       # Max monthly rent
DEFAULT_STEP = 200      # Starting step size in €
MIN_STEP = 10           # Minimum step before we force-scrape

# Delays
PAGE_DELAY_MIN = int(os.getenv("PAGE_DELAY_MIN", "10"))
PAGE_DELAY_MAX = int(os.getenv("PAGE_DELAY_MAX", "20"))
LONG_PAUSE_EVERY = random.randint(5, 8)
LONG_PAUSE_MIN = 30
LONG_PAUSE_MAX = 60

# Burst control — scrape X requests then cooldown
BURST_SIZE = 150                # requests before mandatory cooldown
COOLDOWN_DURATION = 45 * 60    # 45 minutes cooldown (in seconds)

# On block — wait and retry
BLOCK_WAIT = 60 * 60           # 1 hour wait if blocked (in seconds)
MAX_BLOCKS_BEFORE_LONG_WAIT = 3
LONG_BLOCK_WAIT = 2 * 60 * 60  # 2 hours if blocked multiple times


# ============================================================
# MONGODB
# ============================================================

class LeboncoinDB:
    def __init__(self):
        self.client = MongoClient(MONGODB_URI)
        self.db = self.client[MONGODB_DATABASE]
        self.collection = self.db[COLLECTION_NAME]
        self.stats = {
            "total_scraped": 0,
            "inserted": 0,
            "skipped": 0,
            "errors": 0,
        }
        self._seen_ids: set = set()
        self._setup_indexes()
        self._load_existing_ids()

    def _setup_indexes(self):
        print("📊 Configuration des index MongoDB...")
        self.collection.create_index(
            [("list_id", ASCENDING)], unique=True, name="list_id_unique"
        )
        self.collection.create_index([("location.city", ASCENDING)])
        self.collection.create_index([("location.zipcode", ASCENDING)])
        self.collection.create_index([("location.department_id", ASCENDING)])
        self.collection.create_index([("price", ASCENDING)])
        self.collection.create_index([("first_publication_date", ASCENDING)])
        print("  ✅ Index prêts")

    def _load_existing_ids(self):
        print("  📦 Chargement des IDs existants...", end=" ", flush=True)
        for doc in self.collection.find({}, {"list_id": 1, "_id": 0}):
            lid = doc.get("list_id")
            if lid:
                self._seen_ids.add(lid)
        print(f"{len(self._seen_ids)} annonces déjà en DB\n")

    def save_ads(self, ads: List[Dict]) -> dict:
        now = datetime.now(timezone.utc)
        inserted = 0
        skipped = 0

        for ad_data in ads:
            list_id = ad_data.get("list_id")
            if not list_id:
                continue

            self.stats["total_scraped"] += 1

            if list_id in self._seen_ids:
                self.stats["skipped"] += 1
                skipped += 1
                continue

            self._seen_ids.add(list_id)

            try:
                ad_data["scraped_at"] = now
                ad_data["created_at"] = now
                self.collection.insert_one(ad_data)
                self.stats["inserted"] += 1
                inserted += 1
            except DuplicateKeyError:
                self.stats["skipped"] += 1
                skipped += 1
            except Exception as e:
                print(f"    ⚠️  Erreur DB: {str(e)[:80]}")
                self.stats["errors"] += 1

        return {"inserted": inserted, "skipped": skipped}

    @property
    def total_in_db(self) -> int:
        return self.collection.count_documents({})

    def print_stats(self):
        print(f"\n{'='*60}")
        print(f"📊 STATISTIQUES FINALES")
        print(f"{'='*60}")
        print(f"  Total scrapé:      {self.stats['total_scraped']}")
        print(f"  🆕 Nouvelles:       {self.stats['inserted']}")
        print(f"  ⏭️  Déjà en DB:      {self.stats['skipped']}")
        print(f"  ❌ Erreurs:          {self.stats['errors']}")
        print(f"  📦 Total en DB:      {self.total_in_db}")
        print(f"{'='*60}\n")

    def close(self):
        self.client.close()


# ============================================================
# AD CONVERSION
# ============================================================

def ad_to_dict(ad) -> Dict:
    data = {}

    ad_id = getattr(ad, "id", None)
    if ad_id is not None:
        data["list_id"] = ad_id
        data["id"] = ad_id

    for field in [
        "ad_type", "body", "brand", "category_id", "category_name",
        "first_publication_date", "expiration_date", "index_date",
        "status", "subject", "title", "url", "has_phone",
    ]:
        val = getattr(ad, field, None)
        if val is not None:
            data[field] = val

    price = getattr(ad, "price", None)
    if price is not None:
        data["price"] = price

    images = getattr(ad, "images", None)
    if images is not None:
        data["images"] = images if isinstance(images, list) else str(images)

    loc = getattr(ad, "location", None)
    if loc is not None:
        loc_dict = {}
        for k in ["country_id", "region_id", "region_name",
                   "department_id", "department_name", "city_label",
                   "city", "zipcode", "lat", "lng",
                   "source", "provider", "is_shape"]:
            v = getattr(loc, k, None)
            if v is not None:
                loc_dict[k] = v
        if loc_dict:
            data["location"] = loc_dict

    attributes = getattr(ad, "attributes", None)
    if attributes is not None and isinstance(attributes, list):
        data["attributes"] = []
        for attr in attributes:
            attr_dict = {}
            for k in ["key", "key_label", "value", "value_label",
                       "values", "values_label", "generic"]:
                v = getattr(attr, k, None)
                if v is not None:
                    attr_dict[k] = v
            if attr_dict:
                data["attributes"].append(attr_dict)

        for attr in data["attributes"]:
            key = attr.get("key", "")
            value = attr.get("value")
            if key and value:
                data[f"attr_{key}"] = value

    return data


# ============================================================
# SCRAPER
# ============================================================

class LeboncoinScraper:
    def __init__(self, db: LeboncoinDB):
        self.db = db
        self.client = lbc.Client()
        self.blocked_count = 0
        self.request_count = 0  # Track requests for burst control

    # ----------------------------------------------------------
    # Single API call
    # ----------------------------------------------------------

    def _api_search(self, category, real_estate_type: str, page: int,
                    price_min: int, price_max: int):
        """
        Single search call with burst control.
        Returns (ads_list, total_count) or (None, 0) on error.
        """
        # Burst control: every BURST_SIZE requests → mandatory cooldown
        self.request_count += 1
        if self.request_count % BURST_SIZE == 0:
            mins = COOLDOWN_DURATION // 60
            print(f"\n    ⏸️  Burst limit ({BURST_SIZE} requêtes) → cooldown {mins} min...")
            print(f"       Reprise à {datetime.now(timezone.utc).strftime('%H:%M')} + {mins}min")
            time.sleep(COOLDOWN_DURATION)
            print(f"    ▶️  Reprise!")

        try:
            result = self.client.search(
                category=category,
                sort=lbc.Sort.NEWEST,
                ad_type=lbc.AdType.OFFER,
                owner_type=lbc.OwnerType.ALL,
                real_estate_type=[real_estate_type],
                price=[price_min, price_max],
                page=page,
                limit=ADS_PER_PAGE,
            )

            ads = getattr(result, "ads", [])
            total = getattr(result, "total", 0)
            if not total:
                total = getattr(result, "total_all", None) or getattr(result, "total_count", 0)

            return ads, total

        except Exception as e:
            err = str(e)
            if "403" in err or "Forbidden" in err:
                self.blocked_count += 1

                if self.blocked_count >= MAX_BLOCKS_BEFORE_LONG_WAIT:
                    wait = LONG_BLOCK_WAIT
                    hrs = wait / 3600
                    print(f"\n    🚨 {self.blocked_count} blocages! Longue pause de {hrs:.1f}h...")
                    print(f"       Reprise vers {datetime.now(timezone.utc).strftime('%H:%M')} + {hrs:.1f}h")
                    time.sleep(wait)
                    self.blocked_count = 0
                else:
                    wait = BLOCK_WAIT
                    mins = wait // 60
                    print(f"\n    🛡️  Bloqué! (#{self.blocked_count}) Pause {mins} min...")
                    time.sleep(wait)
            else:
                print(f"\n    ❌ Erreur API: {err[:100]}")
                time.sleep(random.uniform(10, 20))
            return None, 0

    # ----------------------------------------------------------
    # Count ads in a range (just page 1)
    # ----------------------------------------------------------

    def _count_range(self, category, real_estate_type: str,
                     price_min: int, price_max: int) -> int:
        ads, total = self._api_search(category, real_estate_type, 1, price_min, price_max)
        if ads is None:
            # Retry once
            time.sleep(random.uniform(15, 30))
            ads, total = self._api_search(category, real_estate_type, 1, price_min, price_max)
        return total or 0

    # ----------------------------------------------------------
    # Scrape all pages of a valid range (< 1000 ads)
    # ----------------------------------------------------------

    def _scrape_range(self, category, real_estate_type: str,
                      price_min: int, price_max: int, total_expected: int) -> int:
        found = 0
        consecutive_empty = 0

        for page_num in range(1, MAX_PAGES_PER_RANGE + 1):
            # Delays
            if page_num > 1:
                if (page_num - 1) % LONG_PAUSE_EVERY == 0:
                    pause = random.uniform(LONG_PAUSE_MIN, LONG_PAUSE_MAX)
                    print(f"      ☕ Pause ({pause:.0f}s)...")
                    time.sleep(pause)
                else:
                    time.sleep(random.uniform(PAGE_DELAY_MIN, PAGE_DELAY_MAX))

            ads, _ = self._api_search(category, real_estate_type, page_num, price_min, price_max)

            if ads is None:
                consecutive_empty += 1
                if consecutive_empty >= 3:
                    break
                continue

            if not ads:
                break

            consecutive_empty = 0

            # Convert & save
            ads_dicts = []
            for ad in ads:
                try:
                    d = ad_to_dict(ad)
                    if d.get("list_id"):
                        ads_dicts.append(d)
                except Exception:
                    pass

            result = self.db.save_ads(ads_dicts)
            found += len(ads_dicts)

            print(f"      p{page_num:>2}: {len(ads_dicts):>2} ads "
                  f"(🆕 {result['inserted']}, ⏭️ {result['skipped']}) "
                  f"[{price_min}€—{price_max}€]", flush=True)

            # Last page?
            if len(ads) < ADS_PER_PAGE:
                break

        return found

    # ----------------------------------------------------------
    # CORE: Sliding price window with adaptive step
    # ----------------------------------------------------------

    def scrape_sliding(self, category, real_estate_type: str, type_label: str):
        """
        Slide from 0 to MAX_PRICE:
          - Try [cursor, cursor + step]
          - If ads < 1000 → scrape → advance cursor
          - If ads >= 1000 → halve the step → retry
          - After scraping, reset step to DEFAULT_STEP
        """
        cursor = 0
        total_found = 0

        print(f"\n{'='*60}")
        print(f"🏠 {type_label}")
        print(f"   Stratégie: sliding window [0€ → {MAX_PRICE}€]")
        print(f"   Step initial: {DEFAULT_STEP}€")
        print(f"   DB actuelle: {self.db.total_in_db} annonces")
        print(f"{'='*60}\n")

        while cursor < MAX_PRICE:
            step = DEFAULT_STEP

            while True:
                range_min = cursor
                range_max = min(cursor + step, MAX_PRICE)

                # Avoid empty range
                if range_min >= range_max:
                    cursor = range_max
                    break

                # Count ads in this range
                time.sleep(random.uniform(2, 5))
                count = self._count_range(category, real_estate_type, range_min, range_max)

                print(f"  📊 [{range_min}€ — {range_max}€] → {count} annonces", end="")

                if count == 0:
                    # Empty range, skip forward
                    print(" → vide, skip")
                    cursor = range_max
                    break

                elif count < API_RESULT_LIMIT:
                    # Good! Scrape this range
                    print(f" → ✅ OK, scraping...")
                    found = self._scrape_range(category, real_estate_type, range_min, range_max, count)
                    total_found += found
                    print(f"  ✅ [{range_min}€—{range_max}€] terminé: {found} annonces "
                          f"| Total: {total_found} | DB: {self.db.total_in_db}")

                    # Move cursor forward
                    cursor = range_max

                    # Pause between ranges
                    time.sleep(random.uniform(5, 12))
                    break

                else:
                    # Too many ads → halve the step
                    step = step // 2
                    print(f" → ❌ trop ({count} >= {API_RESULT_LIMIT}), réduction step → {step}€")

                    if step < MIN_STEP:
                        # Can't split further, scrape what we can
                        print(f"  ⚠️  Step minimum atteint ({MIN_STEP}€), scraping partiel...")
                        found = self._scrape_range(category, real_estate_type, range_min, range_max, count)
                        total_found += found
                        cursor = range_max
                        time.sleep(random.uniform(5, 12))
                        break

        print(f"\n  🎯 {type_label}: {total_found} annonces au total")
        return total_found

    # ----------------------------------------------------------
    # Entry point
    # ----------------------------------------------------------

    def scrape_all(self):
        searches = [
            ("1", "Appartements en location", lbc.Category.IMMOBILIER_LOCATIONS),
            ("2", "Maisons en location", lbc.Category.IMMOBILIER_LOCATIONS),
        ]

        start_time = time.time()
        grand_total = 0

        for real_estate_type, type_label, category in searches:
            found = self.scrape_sliding(category, real_estate_type, type_label)
            grand_total += found

            # Pause between property types
            pause = random.uniform(30, 60)
            print(f"  ☕ Pause entre types ({pause:.0f}s)...")
            time.sleep(pause)

        duration = time.time() - start_time
        print(f"\n⏱️  Durée totale: {duration/3600:.1f}h")
        print(f"🎯 Grand total: {grand_total}")


# ============================================================
# MAIN
# ============================================================

def main():
    print("\n" + "=" * 60)
    print("🏠 LEBONCOIN SCRAPER — SLIDING PRICE RANGE")
    print(f"   DB: {MONGODB_DATABASE} / {COLLECTION_NAME}")
    print(f"   Range: [0€ → {MAX_PRICE}€] | Step: {DEFAULT_STEP}€")
    print(f"   Limite API: {API_RESULT_LIMIT} résultats/recherche")
    print(f"   Délai: {PAGE_DELAY_MIN}-{PAGE_DELAY_MAX}s entre pages")
    print("=" * 60)

    db = LeboncoinDB()

    try:
        scraper = LeboncoinScraper(db)
        scraper.scrape_all()
    except KeyboardInterrupt:
        print("\n\n⚠️  Interrompu par l'utilisateur")
    except Exception as e:
        print(f"\n❌ Erreur fatale: {e}")
        import traceback
        traceback.print_exc()
    finally:
        db.print_stats()
        db.close()

    print("✅ Terminé!\n")


if __name__ == "__main__":
    main()