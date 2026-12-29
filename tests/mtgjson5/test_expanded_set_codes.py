"""Tests for set code expansion and PipelineContext.sets_to_build.

Regression coverage for #1800 / #1802: matching set codes case-insensitively
must not let _fetch_scryfall_sets()'s type filter drop requested codes, and a
full (--all-sets) build must keep building every set.
"""

from __future__ import annotations

from argparse import Namespace
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from mtgjson5.data.context import PipelineContext
from mtgjson5.pipeline import core
from mtgjson5.utils import _fetch_scryfall_sets, get_expanded_set_codes

# Shaped like https://api.scryfall.com/sets: lowercase codes.
SCRYFALL_SETS: list[dict[str, Any]] = [
    {
        "code": "abc",
        "name": "Alpha Beta",
        "set_type": "expansion",
        "released_at": "2024-01-01",
        "parent_set_code": None,
    },
    {
        "code": "tabc",
        "name": "Alpha Beta Tokens",
        "set_type": "token",
        "released_at": "2024-01-01",
        "parent_set_code": "abc",
    },
    {
        "code": "cabc",
        "name": "Alpha Beta Commander",
        "set_type": "commander",
        "released_at": "2024-01-01",
        "parent_set_code": "abc",
    },
    {
        "code": "pabc",
        "name": "Alpha Beta Promos",
        "set_type": "promo",
        "released_at": "2024-01-01",
        "parent_set_code": "abc",
    },
    {
        "code": "mabc",
        "name": "Alpha Beta Front Cards",
        "set_type": "memorabilia",
        "released_at": "2024-01-01",
        "parent_set_code": "abc",
    },
    {
        "code": "yabc",
        "name": "Alchemy: Alpha Beta",
        "set_type": "alchemy",
        "released_at": "2024-01-01",
        "parent_set_code": "abc",
    },
    {
        "code": "aabc",
        "name": "Alpha Beta Art Series",
        "set_type": "memorabilia",
        "released_at": "2024-01-01",
        "parent_set_code": "abc",
    },
    {
        "code": "xabc",
        "name": "Alpha Beta Later Box",
        "set_type": "box",
        "released_at": "2024-06-01",
        "parent_set_code": "abc",
    },
    {
        "code": "xyz",
        "name": "Unrelated Same Day",
        "set_type": "expansion",
        "released_at": "2024-01-01",
        "parent_set_code": None,
    },
    # Token set released on a different day than its parent (like TMH1, TC19, TONE).
    {"code": "def", "name": "Delta", "set_type": "expansion", "released_at": "2019-06-14", "parent_set_code": None},
    {
        "code": "tdef",
        "name": "Delta Tokens",
        "set_type": "token",
        "released_at": "2019-05-30",
        "parent_set_code": "def",
    },
]

FILTERED_OUT = ["PABC", "MABC", "YABC", "AABC"]  # promo, memorabilia, alchemy, Art Series
LOCAL_ONLY = "XLOC"  # in additional_sets.json, unknown to Scryfall


class _FakeResponse:
    def raise_for_status(self) -> None:
        return None

    def json(self) -> dict[str, Any]:
        return {"object": "list", "has_more": False, "data": SCRYFALL_SETS}


@pytest.fixture(autouse=True)
def fake_scryfall_sets(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Serve SCRYFALL_SETS through the real _fetch_scryfall_sets() type filter."""
    monkeypatch.setattr("mtgjson5.utils.requests.get", lambda *_args, **_kwargs: _FakeResponse())
    _fetch_scryfall_sets.cache_clear()
    yield
    _fetch_scryfall_sets.cache_clear()


class TestGetExpandedSetCodes:
    @pytest.mark.parametrize("requested", ["ABC", "abc", ["ABC"], ["abc"]])
    def test_case_insensitive_and_expansion_skips_filtered_types(self, requested: str | list[str]) -> None:
        # Expansion adds the same-day token and commander children, but not the
        # promo, memorabilia, alchemy or Art Series children, the later box set
        # or the unrelated set released the same day.
        assert set(get_expanded_set_codes(requested)) == {"ABC", "TABC", "CABC"}

    @pytest.mark.parametrize("code", FILTERED_OUT + [c.lower() for c in FILTERED_OUT])
    def test_requested_filtered_type_code_is_kept(self, code: str) -> None:
        assert code.upper() in get_expanded_set_codes([code])

    def test_local_only_code_is_kept(self) -> None:
        assert get_expanded_set_codes([LOCAL_ONLY.lower()]) == [LOCAL_ONLY]

    def test_mixed_request(self) -> None:
        result = get_expanded_set_codes(["abc", "PABC", LOCAL_ONLY])
        assert set(result) == {"ABC", "TABC", "CABC", "PABC", LOCAL_ONLY}
        assert len(result) == len(set(result))

    def test_token_set_released_on_another_day_is_kept(self) -> None:
        assert set(get_expanded_set_codes(["DEF"])) == {"DEF", "TDEF"}

    def test_every_code_requested_loses_nothing(self) -> None:
        every_code = [s["code"].upper() for s in SCRYFALL_SETS] + [LOCAL_ONLY]
        assert set(get_expanded_set_codes(every_code)) == set(every_code)

    def test_empty_request_stays_empty(self) -> None:
        assert get_expanded_set_codes([]) == []


def _all_sets_args() -> Namespace:
    """args as __main__.dispatcher leaves them for --all-sets: every code, uppercase, local sets included."""
    codes = {s["code"].upper() for s in SCRYFALL_SETS}
    codes = {c for c in codes if not (c.startswith("T") and c[1:] in codes)}
    return Namespace(all_sets=True, sets=sorted(codes | {LOCAL_ONLY}))


class TestSetsToBuild:
    def test_all_sets_skips_expansion(self) -> None:
        ctx = PipelineContext.for_testing(args=_all_sets_args())
        assert ctx.sets_to_build is None

    @pytest.mark.parametrize("code", ["ABC", "abc"])
    def test_single_set(self, code: str) -> None:
        ctx = PipelineContext.for_testing(args=Namespace(all_sets=False, sets=[code]))
        assert ctx.sets_to_build == {"ABC", "TABC", "CABC"}

    def test_requested_promo_code(self) -> None:
        ctx = PipelineContext.for_testing(args=Namespace(all_sets=False, sets=["PABC"]))
        assert ctx.sets_to_build == {"PABC"}


def _built_set_codes(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, args: Namespace) -> list[str]:
    """Run core.build_cards() with the heavy stages stubbed and return every set code it batched."""
    cards_lf = pl.LazyFrame({"set": [s["code"] for s in SCRYFALL_SETS] + [LOCAL_ONLY.lower()], "id": ["x"] * 12})
    ctx = PipelineContext.for_testing(cards_lf=cards_lf, sets_lf=pl.LazyFrame({"code": ["ABC"]}), args=args)

    built: list[str] = []

    def record_batch(_ctx: Any, batch_codes: list[str], *_args: Any) -> pl.LazyFrame:
        built.extend(batch_codes)
        return pl.LazyFrame()

    monkeypatch.setattr(core, "MtgjsonConfig", lambda: Namespace(output_path=tmp_path))
    monkeypatch.setattr(core, "_build_set_select_exprs", lambda _schema: [])
    monkeypatch.setattr(core, "_build_card_identity_df", lambda _ctx: pl.DataFrame())
    monkeypatch.setattr(core, "_build_global_scryfall_uuid_map", lambda *_a: pl.LazyFrame())
    monkeypatch.setattr(core, "build_token_pins", lambda *_a: None)
    monkeypatch.setattr(core, "_prepare_batch_lf", record_batch)
    monkeypatch.setattr(core, "_run_pipeline_stages", lambda _ctx, lf, **_kw: lf)
    monkeypatch.setattr(core, "sink_cards", lambda *_a, **_kw: None)

    core.build_cards(ctx)
    return built


class TestBuildCardsSetSelection:
    def test_full_build_includes_promo_and_local_sets(self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
        built = _built_set_codes(monkeypatch, tmp_path, _all_sets_args())
        expected = {s["code"].upper() for s in SCRYFALL_SETS} | {LOCAL_ONLY}
        assert set(built) == expected
        assert {"PABC", "MABC", "YABC", "AABC", "TDEF", LOCAL_ONLY} <= set(built)

    def test_single_set_build(self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
        built = _built_set_codes(monkeypatch, tmp_path, Namespace(all_sets=False, sets=["ABC"]))
        assert sorted(built) == ["ABC", "CABC", "TABC"]
