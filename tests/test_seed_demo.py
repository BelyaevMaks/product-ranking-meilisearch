from __future__ import annotations

from datetime import date
from pathlib import Path
from types import SimpleNamespace

from pipeline.feature_engine.engine import SCORE_STRATEGIES
from src.seed_demo import build_demo_frames, seed_demo


class _FakeIndex:
    def __init__(self, uid: str, store: dict):
        self.uid = uid
        self.store = store

    def delete(self):
        return SimpleNamespace(task_uid=1)

    def update_settings(self, settings: dict):
        self.store[self.uid]["settings"] = settings
        return SimpleNamespace(task_uid=2)

    def add_documents(self, docs: list):
        self.store[self.uid]["docs"] = docs
        return SimpleNamespace(task_uid=3)

    def get_stats(self):
        return {"numberOfDocuments": len(self.store[self.uid]["docs"]), "isIndexing": False}


class _FakeMeiliClient:
    def __init__(self):
        self.indexes: dict[str, dict] = {}

    def get_indexes(self):
        return {"results": [{"uid": uid} for uid in self.indexes]}

    def create_index(self, uid: str, options: dict | None = None):
        self.indexes[uid] = {"options": options or {}, "docs": [], "settings": {}}
        return SimpleNamespace(task_uid=10)

    def index(self, uid: str) -> _FakeIndex:
        if uid not in self.indexes:
            self.indexes[uid] = {"docs": [], "settings": {}}
        return _FakeIndex(uid, self.indexes)

    def wait_for_task(self, task_uid: int):
        return SimpleNamespace(uid=task_uid, status="succeeded")


def test_build_demo_frames_returns_20_products():
    catalog_df, events_df = build_demo_frames(as_of=date(2026, 4, 15))
    assert len(catalog_df) == 20
    assert len(events_df) == 20
    assert {"male", "female", "unisex"} <= set(catalog_df["gender"])
    assert int(catalog_df["is_sale"].sum()) > 0


def test_seed_demo_writes_artifacts_and_indexes_all_strategies(tmp_path: Path):
    fake_client = _FakeMeiliClient()
    counts = seed_demo(
        artifacts_dir=tmp_path,
        dry_run=False,
        client=fake_client,
        as_of=date(2026, 4, 15),
    )

    assert len(counts) == len(SCORE_STRATEGIES)
    for code in SCORE_STRATEGIES:
        assert (tmp_path / f"scored_catalog_{code}.csv").is_file()
        assert len(fake_client.indexes[f"shop_products_{code}"]["docs"]) == 20
    assert (tmp_path / "pipeline_run_metadata.json").is_file()
