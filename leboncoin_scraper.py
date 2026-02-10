#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Leboncoin Scraper — Locations (Rentals)
Uses 'lbc' library (Leboncoin API client) — NO browser needed.
Works on servers, headless, lightweight.

Install:
    pip install lbc pymongo python-dotenv

Usage:
    python leboncoin_scraper.py
"""

import os
import time
import random
from datetime import datetime, timezone
from typing import Dict, List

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

MAX_PAGES = int(os.getenv("LBC_MAX_PAGES", 50))
ADS_PER_PAGE = 35  # Max par requête Leboncoin

# Délais discrets
PAGE_DELAY_MIN = 8
PAGE_DELAY_MAX = 18
LONG_PAUSE_EVERY = random.randint(5, 8)
LONG_PAUSE_MIN = 30
LONG_PAUSE_MAX = 90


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

    def _setup_indexes(self):
        print("📊 Configuration des index MongoDB...")
        self.collection.create_index(
            [("list_id", ASCENDING)], unique=True, name="list_id_unique"
        )
        self.collection.create_index([("location.city", ASCENDING)])
        self.collection.create_index([("location.zipcode", ASCENDING)])
        self.collection.create_index([("location.department_id", ASCENDING)])
        self.collection.create_index([("category_id", ASCENDING)])
        self.collection.create_index([("first_publication_date", ASCENDING)])
        print("  ✅ Index prêts\n")

    def save_ads(self, ads: List[Dict]):
        """Sauvegarder les annonces, ignorer les doublons."""
        now = datetime.now(timezone.utc)

        for ad_data in ads:
            list_id = ad_data.get("list_id")
            if not list_id:
                continue

            self.stats["total_scraped"] += 1

            # Déjà vu cette session?
            if list_id in self._seen_ids:
                self.stats["skipped"] += 1
                continue
            self._seen_ids.add(list_id)

            try:
                ad_data["scraped_at"] = now
                ad_data["created_at"] = now
                self.collection.insert_one(ad_data)
                self.stats["inserted"] += 1
            except DuplicateKeyError:
                self.stats["skipped"] += 1
            except Exception as e:
                print(f"  ⚠️  Erreur DB: {str(e)[:80]}")
                self.stats["errors"] += 1

    def print_stats(self):
        total_db = self.collection.count_documents({})
        print(f"\n{'='*60}")
        print(f"📊 STATISTIQUES FINALES")
        print(f"{'='*60}")
        print(f"  Total scrapé:      {self.stats['total_scraped']}")
        print(f"  🆕 Nouvelles:       {self.stats['inserted']}")
        print(f"  ⏭️  Déjà en DB:      {self.stats['skipped']}")
        print(f"  ❌ Erreurs:          {self.stats['errors']}")
        print(f"  📦 Total en DB:      {total_db}")
        print(f"{'='*60}\n")

    def close(self):
        self.client.close()


# ============================================================
# CONVERSION AD → DICT
# ============================================================

def ad_to_dict(ad) -> Dict:
    """Convertir un objet Ad de la lib lbc en dict pour MongoDB."""
    data = {}

    # ID — la lib utilise 'id', on le stocke aussi comme 'list_id' pour compatibilité
    ad_id = getattr(ad, "id", None)
    if ad_id is not None:
        data["list_id"] = ad_id
        data["id"] = ad_id

    # Champs simples
    simple_fields = [
        "ad_type", "body", "brand", "category_id", "category_name",
        "first_publication_date", "expiration_date", "index_date",
        "status", "subject", "title", "url", "has_phone",
    ]
    for field in simple_fields:
        val = getattr(ad, field, None)
        if val is not None:
            data[field] = val

    # Prix
    price = getattr(ad, "price", None)
    if price is not None:
        data["price"] = price

    # Images — c'est une liste de strings (URLs)
    images = getattr(ad, "images", None)
    if images is not None:
        if isinstance(images, list):
            data["images"] = images
        else:
            data["images"] = str(images)

    # Location — objet Location avec city, zipcode, lat, lng, etc.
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

    # Attributes — liste d'objets Attribute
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

        # Extraire les attributs clés en champs plats pour faciliter les queries
        for attr in data["attributes"]:
            key = attr.get("key", "")
            value = attr.get("value")
            if key and value:
                data[f"attr_{key}"] = value

    # Favorites
    favorites = getattr(ad, "favorites", None)
    if favorites is not None:
        data["favorites"] = favorites

    return data


# ============================================================
# SCRAPING
# ============================================================

def scrape_locations(db: LeboncoinDB):
    """Scraper les locations via l'API Leboncoin."""

    client = lbc.Client()

    # Configurations de recherche
    searches = [
        {
            "name": "Appartements en location",
            "category": lbc.Category.IMMOBILIER_LOCATIONS,
            "real_estate_type": ["1"],  # 1 = appartement
        },
        {
            "name": "Maisons en location",
            "category": lbc.Category.IMMOBILIER_LOCATIONS,
            "real_estate_type": ["2"],  # 2 = maison
        },
    ]

    total_found = 0

    for search_config in searches:
        name = search_config["name"]
        print(f"\n{'='*60}")
        print(f"🔍 {name}")
        print(f"   Max pages: {MAX_PAGES}")
        print(f"   📦 En DB: {db.collection.count_documents({})}")
        print(f"{'='*60}")

        consecutive_empty = 0

        for page_num in range(1, MAX_PAGES + 1):

            # Pause longue périodique
            if page_num > 1 and (page_num - 1) % LONG_PAUSE_EVERY == 0:
                pause = random.uniform(LONG_PAUSE_MIN, LONG_PAUSE_MAX)
                print(f"\n  ☕ Pause longue ({pause:.0f}s)...")
                time.sleep(pause)

            print(f"\n  📄 Page {page_num}/{MAX_PAGES}...", end=" ", flush=True)

            try:
                result = client.search(
                    category=search_config["category"],
                    sort=lbc.Sort.NEWEST,
                    ad_type=lbc.AdType.OFFER,
                    owner_type=lbc.OwnerType.ALL,
                    real_estate_type=search_config["real_estate_type"],
                    page=page_num,
                    limit=ADS_PER_PAGE,
                )
            except Exception as e:
                err_str = str(e)
                print(f"❌ Erreur API: {err_str[:80]}")

                if "403" in err_str or "Forbidden" in err_str:
                    print(f"  🛡️  Bloqué par DataDome!")
                    print(f"  ⏳ Pause longue de 120s...")
                    time.sleep(120)
                    consecutive_empty += 1
                    if consecutive_empty >= 3:
                        print(f"  🛑 3 blocages — arrêt de cette recherche")
                        break
                    continue
                else:
                    consecutive_empty += 1
                    if consecutive_empty >= 5:
                        print(f"  🛑 5 erreurs — arrêt")
                        break
                    time.sleep(random.uniform(10, 20))
                    continue

            # Récupérer les annonces
            ads = getattr(result, "ads", [])
            if not ads:
                print("aucune annonce")
                consecutive_empty += 1
                if consecutive_empty >= 3:
                    print(f"  🏁 3 pages vides — fin")
                    break
                time.sleep(random.uniform(PAGE_DELAY_MIN, PAGE_DELAY_MAX))
                continue

            consecutive_empty = 0

            # Convertir et sauvegarder
            ads_dicts = []
            for ad in ads:
                try:
                    ad_dict = ad_to_dict(ad)
                    if ad_dict.get("list_id"):
                        ads_dicts.append(ad_dict)
                except Exception as e:
                    print(f"\n  ⚠️  Erreur conversion: {str(e)[:60]}")

            before_insert = db.stats["inserted"]
            before_skip = db.stats["skipped"]

            db.save_ads(ads_dicts)
            total_found += len(ads_dicts)

            new_count = db.stats["inserted"] - before_insert
            skip_count = db.stats["skipped"] - before_skip

            print(f"✅ {len(ads_dicts)} annonces "
                  f"(🆕 {new_count}, ⏭️ {skip_count}) "
                  f"— total: {total_found}")

            # Délai entre pages
            delay = random.uniform(PAGE_DELAY_MIN, PAGE_DELAY_MAX)
            print(f"  ⏳ {delay:.0f}s...", end="", flush=True)
            time.sleep(delay)
            print(" OK")

        # Pause entre les types de recherche
        pause = random.uniform(20, 45)
        print(f"\n  ☕ Pause entre recherches ({pause:.0f}s)...")
        time.sleep(pause)

    return total_found


# ============================================================
# MAIN
# ============================================================

def main():
    print("\n" + "=" * 60)
    print("🏠 LEBONCOIN SCRAPER — MODE API (sans navigateur)")
    print("   Lib: lbc (API Leboncoin directe)")
    print(f"   DB: {MONGODB_DATABASE} / {COLLECTION_NAME}")
    print(f"   Délai: {PAGE_DELAY_MIN}-{PAGE_DELAY_MAX}s entre pages")
    print(f"   Pause longue toutes les ~{LONG_PAUSE_EVERY} pages")
    print("=" * 60)

    db = LeboncoinDB()

    try:
        total = scrape_locations(db)
        print(f"\n🎯 Total trouvé: {total}")
    except KeyboardInterrupt:
        print("\n\n⚠️  Interrompu")
    except Exception as e:
        print(f"\n❌ Erreur: {e}")
        import traceback
        traceback.print_exc()
    finally:
        db.print_stats()
        db.close()

    print("✅ Terminé!\n")


if __name__ == "__main__":
    main()