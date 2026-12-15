"""Generate and index a synthetic 20-product demo catalog into Meilisearch.

Allows running the FastAPI storefront endpoints and ranking UI immediately after
`docker compose up -d` without needing private production CSV/JSON exports.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Optional

import meilisearch
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from pipeline.cleaner.cleaner import PipelineCleaner
from pipeline.feature_engine.engine import SCORE_STRATEGIES, FeatureEngine
from pipeline.meilisearch_strategy_indexes import get_index_base, resolve_index_uid
from pipeline.search_indexer.indexer import SearchIndexer


_DEMO_CATALOG_ITEMS = [
    ("Winter Down Parka", "NorthPeak", "Куртки", "male", 24900, 29900, 14, True, 8),
    ("Technical Shell Jacket", "TrailLab", "Куртки", "unisex", 18500, None, 9, True, 18),
    ("Cropped Puffer Coat", "NordicLine", "Пуховики", "female", 21900, 25900, 6, False, 25),
    ("Quilted Field Vest", "UrbanGrid", "Жилеты", "male", 11200, None, 12, False, 40),
    ("Heavyweight Fleece Hoodie", "CoreWear", "Толстовки", "unisex", 8900, 10500, 22, True, 12),
    ("Oversized Crewneck", "CoreWear", "Толстовки", "female", 7400, None, 15, False, 55),
    ("Selvedge Straight Jeans", "DenimWorks", "Джинсы", "male", 13500, None, 11, False, 70),
    ("Relaxed Cargo Trousers", "TrailLab", "Брюки", "unisex", 10900, 12900, 8, True, 15),
    ("Merino Knit Sweater", "NordicLine", "Свитеры", "female", 12400, None, 7, False, 35),
    ("Graphic Heavy Tee", "UrbanGrid", "Футболки", "unisex", 3900, 4900, 30, False, 90),
    ("Striped Longsleeve", "CoreWear", "Лонгсливы", "male", 5200, None, 18, False, 65),
    ("Corduroy Overshirt", "DenimWorks", "Рубашки", "male", 9800, 11800, 5, False, 48),
    ("Waterproof Trail Sneakers", "TrailLab", "Обувь", "unisex", 16900, None, 10, True, 10),
    ("Leather Chelsea Boots", "NorthPeak", "Обувь", "female", 22500, 26000, 4, False, 80),
    ("Ribbed Merino Beanie", "NordicLine", "Аксессуары", "unisex", 2900, None, 40, False, 20),
    ("Ripstop Crossbody Bag", "UrbanGrid", "Аксессуары", "unisex", 6400, 7500, 16, True, 14),
    ("Insulated Nylon Anorak", "NorthPeak", "Куртки", "male", 19800, None, 3, False, 120),
    ("Canvas Chore Jacket", "DenimWorks", "Куртки", "unisex", 14200, 16800, 7, False, 42),
    ("Thermal Base Leggings", "TrailLab", "Брюки", "female", 5900, None, 19, True, 22),
    ("Archive Wool Coat", "NordicLine", "Пальто", "female", 28900, 34000, 2, False, 180),
]


def build_demo_frames(as_of: date | None = None) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Build synthetic cleaned catalog and daily event DataFrames (20 products)."""
    ref_date = as_of or date.today()
    catalog_rows = []
    event_rows = []

    for idx, (title, vendor, cat, gender, price, old_price, stock, featured, age_days) in enumerate(
        _DEMO_CATALOG_ITEMS, start=1
    ):
        pid = 1000 + idx
        created = ref_date - timedelta(days=age_days)
        catalog_rows.append(
            {
                "product_id": pid,
                "title": title,
                "vendor": vendor,
                "article": f"DEMO-{pid}",
                "barcode": f"4600000{pid}",
                "product_url": f"https://example.local/products/{pid}",
                "category_name": cat,
                "product_types": cat,
                "gender": gender,
                "price": float(price),
                "compare_at_price": float(old_price) if old_price is not None else None,
                "stock_total": stock,
                "current_on_site": stock > 0,
                "is_featured": featured,
                "created_at": created.isoformat(),
            }
        )

        # Deterministic synthetic funnel metrics per product
        views = max(25, 420 - idx * 14 + (90 if featured else 0))
        cart_adds = max(2, views // 8)
        cart_removes = max(0, cart_adds // 5)
        purchases = max(1, cart_adds // 3) if stock > 0 else 1
        units = purchases + (1 if idx % 3 == 0 else 0)
        event_rows.append(
            {
                "product_id": pid,
                "event_date": (ref_date - timedelta(days=1)).isoformat(),
                "views": views,
                "cart_adds": cart_adds,
                "cart_removes": cart_removes,
                "purchases": purchases,
                "units_purchased": units,
                "revenue": float(units * price),
                "unique_customers": max(1, int(views * 0.72)),
                "unique_viewers": max(1, int(views * 0.70)),
                "unique_cart_customers": max(1, int(cart_adds * 0.85)),
                "unique_buyers": purchases,
            }
        )

    cleaned_catalog = PipelineCleaner(pd.DataFrame(catalog_rows)).clean()
    return cleaned_catalog, pd.DataFrame(event_rows)


def seed_demo(
    *,
    artifacts_dir: Path | None = None,
    dry_run: bool = False,
    client: Optional[meilisearch.Client] = None,
    as_of: date | None = None,
) -> dict[str, int]:
    """Score all 4 strategies on demo data, save CSV artifacts, and optionally index into Meilisearch."""
    ref_date = as_of or date.today()
    out_dir = artifacts_dir or (PROJECT_ROOT / "artifacts")
    out_dir.mkdir(parents=True, exist_ok=True)

    catalog_df, events_df = build_demo_frames(as_of=ref_date)

    if not dry_run and client is None:
        url = os.environ.get("MEILISEARCH_URL", "http://localhost:7700")
        api_key = os.environ.get("MEILISEARCH_MASTER_KEY", "dev-master-key-change-me")
        client = meilisearch.Client(url, api_key)

    indexed_counts: dict[str, int] = {}
    for code in SCORE_STRATEGIES:
        engine = FeatureEngine(
            catalog_df,
            events_df=events_df,
            as_of_date=ref_date,
            strategy=code,
        )
        scored = engine.compute_scores()
        csv_path = out_dir / f"scored_catalog_{code}.csv"
        scored.to_csv(csv_path, index=False, encoding="utf-8-sig")

        if not dry_run and client is not None:
            uid = resolve_index_uid(code)
            indexer = SearchIndexer(client=client, index_name=uid)
            docs = indexer.prepare_documents(scored)
            indexer.create_or_update_index()
            indexer.import_documents(docs)
            indexed_counts[uid] = len(docs)
        else:
            indexed_counts[f"{get_index_base()}_{code}"] = len(scored)

    meta = {
        "as_of_date": ref_date.isoformat(),
        "demo_seed": True,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "score_window": {"mode": "demo", "days": 30, "end": ref_date.isoformat()},
    }
    (out_dir / "pipeline_run_metadata.json").write_text(
        json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    return indexed_counts


def main() -> int:
    parser = argparse.ArgumentParser(description="Seed synthetic 20-product catalog into Meilisearch.")
    parser.add_argument("--dry-run", action="store_true", help="Generate scored CSV artifacts without indexing.")
    args = parser.parse_args()
    counts = seed_demo(dry_run=args.dry_run)
    print(f"[seed-demo] Done: {counts}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
