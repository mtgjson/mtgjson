"""Tests for gameChangerCategory, read from Scryfall's game_changer_category."""

from __future__ import annotations

import pathlib
from types import SimpleNamespace

import meteorjson as orjson

from mtgjson5.build.assemble import EnumValuesAssembler
from mtgjson5.build.context import AssemblyContext
from mtgjson5.data.cache import GlobalCache, _normalize_columns
from mtgjson5.models.cards import CardAtomic, CardSet, CardToken
from mtgjson5.models.schemas import ATOMIC_EXCLUDE
from mtgjson5.polars_utils.preprocess import SCRYFALL_TO_PIPELINE


def _load_bulk_cards(tmp_path: pathlib.Path, cards: list[dict]) -> SimpleNamespace:
    """Run GlobalCache._load_bulk_data over a small all_cards dump."""
    (tmp_path / "all_cards.ndjson").write_bytes(b"\n".join(orjson.dumps(card) for card in cards))
    (tmp_path / "rulings.ndjson").write_bytes(orjson.dumps({"oracle_id": "o1", "comment": "A ruling."}))
    cache = SimpleNamespace(cache_path=tmp_path, _load_languages=lambda: None)
    GlobalCache._load_bulk_data(cache)  # pylint: disable=protected-access
    return cache


class TestBulkDataLoading:
    def test_category_is_read_from_the_bulk_file(self, tmp_path: pathlib.Path) -> None:
        cache = _load_bulk_cards(
            tmp_path,
            [
                {"name": "Lightning Bolt", "game_changer": False},
                {"name": "Mana Vault", "game_changer": True, "game_changer_category": "fastmana"},
            ],
        )
        cards = _normalize_columns(cache.cards_lf).collect()
        assert dict(zip(cards["name"], cards["gameChangerCategory"], strict=True)) == {
            "Lightning Bolt": None,
            "Mana Vault": "fastmana",
        }

    def test_column_exists_when_the_bulk_file_has_no_category(self, tmp_path: pathlib.Path) -> None:
        cache = _load_bulk_cards(tmp_path, [{"name": "Lightning Bolt", "game_changer": False}])
        cards = _normalize_columns(cache.cards_lf).collect()
        assert cards["gameChangerCategory"].to_list() == [None]

    def test_preprocess_renames_the_scryfall_column(self) -> None:
        assert SCRYFALL_TO_PIPELINE["game_changer_category"] == "gameChangerCategory"


class TestModels:
    def test_field_alias(self) -> None:
        assert CardSet.model_fields["game_changer_category"].alias == "gameChangerCategory"
        assert CardAtomic.model_fields["game_changer_category"].alias == "gameChangerCategory"

    def test_kept_on_atomic_cards(self) -> None:
        assert "gameChangerCategory" not in ATOMIC_EXCLUDE

    def test_not_on_tokens(self) -> None:
        assert "game_changer_category" not in CardToken.model_fields  # pylint: disable=unsupported-membership-test


class TestAssembly:
    def test_set_card_has_category(self, assembly_ctx: AssemblyContext) -> None:
        result = assembly_ctx.sets.build("TS2", include_decks=False, include_sealed=False)
        sorcerer = next(c for c in result["cards"] if c["name"] == "Prodigal Sorcerer")
        bolt = next(c for c in result["cards"] if c["name"] == "Lightning Bolt")
        assert sorcerer["isGameChanger"] is True
        assert sorcerer["gameChangerCategory"] == "advantage"
        assert "gameChangerCategory" not in bolt

    def test_atomic_card_has_category(self, assembly_ctx: AssemblyContext) -> None:
        result = assembly_ctx.atomic_cards.build()
        assert result["Prodigal Sorcerer"][0]["gameChangerCategory"] == "advantage"
        assert "gameChangerCategory" not in result["Lightning Bolt"][0]

    def test_enum_values_list_the_categories(self) -> None:
        assert "gameChangerCategory" in EnumValuesAssembler.CARD_FIELDS
