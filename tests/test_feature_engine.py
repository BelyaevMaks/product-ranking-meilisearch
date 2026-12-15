from __future__ import annotations

from datetime import date

import numpy as np
import pandas as pd
import pytest

from pipeline.feature_engine.engine import SCORE_STRATEGIES, FeatureEngine


def _sample_catalog() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "product_id": 1,
                "title": "Пуховик A",
                "category_name": "Куртки",
                "in_stock": True,
                "is_featured": True,
                "is_sale": True,
                "price": 12000.0,
                "compare_at_price": 15000.0,
                "created_at": "2026-04-01",
            },
            {
                "product_id": 2,
                "title": "Футболка B",
                "category_name": "Футболки",
                "in_stock": True,
                "is_featured": False,
                "is_sale": False,
                "price": 3000.0,
                "compare_at_price": None,
                "created_at": "2026-01-10",
            },
            {
                "product_id": 3,
                "title": "Шапка C (нет в наличии)",
                "category_name": "Аксессуары",
                "in_stock": False,
                "is_featured": False,
                "is_sale": False,
                "price": 1500.0,
                "compare_at_price": None,
                "created_at": "2026-04-05",
            },
        ]
    )


def _sample_events() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "product_id": 1,
                "event_date": "2026-04-08",
                "views": 500,
                "cart_adds": 25,
                "cart_removes": 2,
                "purchases": 3,
                "units_purchased": 5,
                "revenue": 60000.0,
                "unique_customers": 210,
                "unique_viewers": 200,
                "unique_cart_customers": 20,
                "unique_buyers": 3,
            },
            {
                "product_id": 2,
                "event_date": "2026-04-08",
                "views": 40,
                "cart_adds": 2,
                "cart_removes": 0,
                "purchases": 3,
                "units_purchased": 3,
                "revenue": 9000.0,
                "unique_customers": 30,
                "unique_viewers": 28,
                "unique_cart_customers": 2,
                "unique_buyers": 3,
            },
            # Future event after as_of_date=2026-04-10 -> must be excluded (zero leakage)
            {
                "product_id": 2,
                "event_date": "2026-04-20",
                "views": 9999,
                "cart_adds": 500,
                "cart_removes": 0,
                "purchases": 200,
                "units_purchased": 200,
                "revenue": 600000.0,
                "unique_customers": 500,
                "unique_viewers": 500,
                "unique_cart_customers": 200,
                "unique_buyers": 200,
            },
            {
                "product_id": 3,
                "event_date": "2026-04-08",
                "views": 40,
                "cart_adds": 2,
                "cart_removes": 0,
                "purchases": 1,
                "units_purchased": 1,
                "revenue": 1500.0,
                "unique_customers": 30,
                "unique_viewers": 28,
                "unique_cart_customers": 2,
                "unique_buyers": 1,
            },
        ]
    )


def test_exponential_half_life_decay():
    engine = FeatureEngine(_sample_catalog(), as_of_date=date(2026, 4, 10))
    pop_day0 = engine.calculate_popularity(views=100, purchases=10, age_days=0.0)
    pop_half = engine.calculate_popularity(
        views=100,
        purchases=10,
        age_days=engine.popularity_half_life_days,
    )
    assert pop_half == pytest.approx(pop_day0 * 0.5, rel=1e-6)


def test_novelty_rewards_cold_start_products():
    engine = FeatureEngine(_sample_catalog(), as_of_date=date(2026, 4, 10))
    assert engine.calculate_novelty(purchases=0, total_purchases=100) > engine.calculate_novelty(
        purchases=50, total_purchases=100
    )
    assert engine.calculate_novelty(purchases=0, total_purchases=0) == 1.0


def test_boost_applies_stock_featured_and_sale_multipliers():
    engine = FeatureEngine(_sample_catalog(), as_of_date=date(2026, 4, 10))
    in_stock_boost = engine.calculate_boost(
        pd.Series({"in_stock": True, "is_featured": True, "is_sale": True}),
        age_days=5.0,
    )
    out_of_stock_boost = engine.calculate_boost(
        pd.Series({"in_stock": False, "is_featured": False, "is_sale": False}),
        age_days=5.0,
    )
    assert in_stock_boost == pytest.approx(1.5 * 1.3 * 1.2, rel=1e-5)
    assert out_of_stock_boost == pytest.approx(0.05, rel=1e-5)


@pytest.mark.parametrize("strategy", list(SCORE_STRATEGIES.keys()))
def test_compute_scores_all_strategies_and_zero_future_leakage(strategy: str):
    engine = FeatureEngine(
        _sample_catalog(),
        events_df=_sample_events(),
        as_of_date=date(2026, 4, 10),
        strategy=strategy,
    )
    scored = engine.compute_scores()

    # Future event on 2026-04-20 for product_id=2 must not leak into aggregated counts
    row_2 = scored.loc[scored["product_id"] == 2].iloc[0]
    assert int(row_2["views"]) == 40
    assert int(row_2["purchases"]) == 3

    # Product 1 (active, recent, high conversion, boosted) should outrank out-of-stock product 3
    row_1 = scored.loc[scored["product_id"] == 1].iloc[0]
    row_3 = scored.loc[scored["product_id"] == 3].iloc[0]
    assert row_1["final_score"] > row_2["final_score"] > row_3["final_score"]
    assert np.isfinite(row_1["final_score"])


def test_unknown_strategy_raises():
    with pytest.raises(ValueError, match="Unknown score strategy"):
        FeatureEngine(_sample_catalog(), strategy="invalid")
