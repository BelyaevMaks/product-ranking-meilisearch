from __future__ import annotations

from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from src import api_service


class _FakeIndex:
    def __init__(self, uid: str, calls: list):
        self.uid = uid
        self.calls = calls

    def search(self, query: str, opt_params: dict | None = None) -> dict:
        self.calls.append((self.uid, query, opt_params or {}))
        return {
            "hits": [
                {
                    "id": 101,
                    "product_id": 101,
                    "title": "Куртка Winter",
                    "brand": "Alpha",
                    "category_name": "Куртки",
                    "gender": "male",
                    "price": 12900.0,
                    "discount": 0.15,
                    "in_stock": True,
                    "is_new": True,
                    "is_sale": True,
                    "views": 120,
                    "purchases": 8,
                    "popularity": 14.5,
                    "novelty": 4.2,
                    "boost": 1.8,
                    "final_score": 5.4,
                    "created_at": "2026-04-01",
                }
            ],
            "totalHits": 1,
        }


class _FakeClient:
    def __init__(self):
        self.calls: list = []

    def index(self, uid: str) -> _FakeIndex:
        return _FakeIndex(uid, self.calls)


@pytest.fixture
def client_and_calls(monkeypatch: pytest.MonkeyPatch):
    fake_client = _FakeClient()
    monkeypatch.setattr(api_service.engine, "client", fake_client)
    monkeypatch.setenv("MEILISEARCH_INDEX_BASE", "shop_products")
    monkeypatch.delenv("MEILISEARCH_INDEX_OVERRIDE", raising=False)
    return TestClient(api_service.app), fake_client.calls


def test_escape_filter_value():
    assert api_service._escape_filter_value("O'Reilly\\Gear") == "O\\'Reilly\\\\Gear"


def test_health_endpoint_ok_and_503(client_and_calls, monkeypatch: pytest.MonkeyPatch):
    client, _ = client_and_calls
    monkeypatch.setattr(
        api_service.http_requests,
        "get",
        lambda url, timeout=5: SimpleNamespace(status_code=200),
    )
    resp = client.get("/health")
    assert resp.status_code == 200
    assert resp.json()["status"] == "healthy"

    monkeypatch.setattr(
        api_service.http_requests,
        "get",
        lambda url, timeout=5: SimpleNamespace(status_code=503),
    )
    resp_err = client.get("/health")
    assert resp_err.status_code == 503


def test_trending_routes_strategy_index_and_rejects_invalid(client_and_calls):
    client, calls = client_and_calls

    resp = client.get("/products/trending?limit=5&strategy=funnel")
    assert resp.status_code == 200
    body = resp.json()
    assert body["success"] is True
    assert body["strategy"] == "funnel"
    assert body["index_uid"] == "shop_products_funnel"
    assert body["count"] == 1
    assert calls[-1][0] == "shop_products_funnel"

    bad = client.get("/products/trending?strategy=unknown_strat")
    assert bad.status_code == 400


def test_search_builds_escaped_filters_and_sort(client_and_calls):
    client, calls = client_and_calls

    resp = client.post(
        "/products/search",
        json={
            "q": "куртка",
            "brand": "C.P. Company's",
            "category": "Куртки",
            "gender": "male",
            "is_sale": True,
            "min_price": 5000,
            "max_price": 30000,
            "sort_by": "price_asc",
            "limit": 10,
            "strategy": "commercial",
        },
    )
    assert resp.status_code == 200
    uid, query, opt = calls[-1]
    assert uid == "shop_products_commercial"
    assert query == "куртка"
    assert opt["sort"] == ["price:asc"]
    assert opt["limit"] == 10
    assert "brand = 'C.P. Company\\'s'" in opt["filter"]
    assert "category_name = 'Куртки'" in opt["filter"]
    assert "is_sale = true" in opt["filter"]
    assert "price >= 5000.0" in opt["filter"]
    assert "price <= 30000.0" in opt["filter"]
