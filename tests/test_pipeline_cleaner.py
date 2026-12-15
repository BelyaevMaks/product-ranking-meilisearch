from __future__ import annotations

import pandas as pd
import pytest

from pipeline.cleaner.cleaner import PipelineCleaner
from pipeline.meilisearch_strategy_indexes import (
    get_default_strategy,
    normalize_strategy,
    resolve_index_uid,
)


def test_cleaner_normalizes_gender_category_sale_and_stock():
    df = pd.DataFrame(
        [
            {
                "product_id": 101,
                "title": "Куртка мужская Classic",
                "vendor": "Alpha",
                "category_name": "Куртки / Зима",
                "price": 8000,
                "compare_at_price": 10000,
                "stock_total": 4,
                "current_on_site": True,
                "created_at": "2026-04-01",
            },
            {
                "product_id": 102,
                "title": "Худи женское Basic",
                "vendor": "Beta",
                "category_name": "",
                "price": 5000,
                "compare_at_price": 5000,
                "stock_total": 0,
                "current_on_site": False,
                "created_at": "2026-03-15",
            },
            {
                "product_id": 103,
                "title": "Кепка unisex",
                "vendor": "Gamma",
                "category_name": "Аксессуары",
                "price": 2500,
                "compare_at_price": None,
                "stock_total": 2,
                "current_on_site": False,
                "created_at": "invalid-date",
            },
        ]
    )

    cleaned = PipelineCleaner(df).clean()

    assert list(cleaned["gender"]) == ["male", "female", "unisex"]
    assert list(cleaned["category_name"]) == ["Куртки / Зима", "Uncategorized", "Аксессуары"]
    assert cleaned.loc[0, "is_sale"] == True  # noqa: E712
    assert cleaned.loc[0, "discount"] == pytest.approx(0.2, rel=1e-4)
    assert cleaned.loc[1, "is_sale"] == False  # noqa: E712
    assert cleaned.loc[1, "in_stock"] == False  # noqa: E712
    assert cleaned.loc[2, "in_stock"] == True  # noqa: E712
    assert cleaned.loc[0, "created_at"] == "2026-04-01"
    assert cleaned.loc[2, "created_at"] == ""


def test_strategy_index_resolution_and_override(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("MEILISEARCH_INDEX_BASE", "shop_products")
    monkeypatch.delenv("MEILISEARCH_INDEX_OVERRIDE", raising=False)
    monkeypatch.setenv("MEILISEARCH_DEFAULT_STRATEGY", "robust")

    assert get_default_strategy() == "robust"
    assert normalize_strategy(None) == "robust"
    assert resolve_index_uid("funnel") == "shop_products_funnel"
    assert resolve_index_uid(None) == "shop_products_robust"

    monkeypatch.setenv("MEILISEARCH_INDEX_OVERRIDE", "legacy_single_index")
    assert resolve_index_uid("commercial") == "legacy_single_index"

    with pytest.raises(ValueError, match="Unknown strategy"):
        normalize_strategy("nonexistent")
