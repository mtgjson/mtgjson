"""Data assembly utilities for output generation."""

from __future__ import annotations

from collections.abc import Iterator
from typing import TYPE_CHECKING, Any

import polars as pl

from mtgjson5.consts.fields import (
    ALLOW_IF_FALSEY,
    ATOMIC_FOREIGN_STRIP,
    ATOMIC_IDENTIFIERS,
    OMIT_EMPTY_LIST_FIELDS,
    ORACLE_IDENTITY_COLS,
    SORTED_LIST_FIELDS,
)
from mtgjson5.consts.layouts import WUBRG_COLOR_LAYOUTS, WUBRG_ORDER
from mtgjson5.models.cards import CardAtomic, CardDeck, CardSet, CardToken
from mtgjson5.models.schemas import (
    CARDS_TABLE_EXCLUDE,
    SETS_TABLE_EXCLUDE,
    TOKENS_TABLE_EXCLUDE,
)
from mtgjson5.models.sets import SealedProduct

from .languages import merge_set_languages

if TYPE_CHECKING:
    from .context import AssemblyContext

EXTRA_SORT_COLS = ["isOversized", "isPromo", "isOnlineOnly"]
# Unique per printing; breaks ties between equally preferred printings so the
# representative printing (and anything derived from it) is the same on every build.
TIEBREAK_SORT_COLS = ["setCode", "number", "uuid"]
# Printing-level columns needed to derive firstPrinting
FIRST_PRINTING_COLS = ["isReprint"]


def compute_format_legal_sets(
    ctx: AssemblyContext,
    format_name: str,
) -> set[str]:
    """
    Compute which sets are legal for a format.

    A set is format-legal if:
    1. Its type is in SUPPORTED_SET_TYPES (expansion, core, etc.)
    2. ALL non-Alchemy cards have the format key in their legalities struct

    Note: This checks for key PRESENCE (is_not_null), not for "Legal"/"Restricted" values.
    MTGJSON omits "not_legal" entries, so key presence indicates the card is part
    of the format (Legal, Restricted, or Banned).
    """
    from mtgjson5.consts import SUPPORTED_SET_TYPES

    # Filter by set type using metadata
    valid_type_sets = {code for code, meta in ctx.set_meta.items() if meta.get("type", "") in SUPPORTED_SET_TYPES}

    lf = pl.scan_parquet(ctx.parquet_dir / "**/*.parquet")

    set_legality = (
        lf.filter(~pl.col("name").str.starts_with("A-"))
        .with_columns(pl.col("legalities").struct.field(format_name).is_not_null().alias("_has_format_key"))
        .group_by("setCode")
        .agg(pl.col("_has_format_key").all().alias("_all_have_key"))
        .filter(pl.col("_all_have_key"))
        .select("setCode")
        .collect()
    )

    format_legal = set(set_legality["setCode"].to_list())
    return format_legal & valid_type_sets


class Assembler:
    """Load data from parquet cache."""

    def __init__(self, ctx: AssemblyContext):
        self.ctx = ctx

    def load_set_cards(self, code: str) -> pl.DataFrame:
        """Load cards for a specific set."""
        from mtgjson5.polars_utils import get_windows_safe_set_code

        safe_code = get_windows_safe_set_code(code)
        path = self.ctx.parquet_dir / f"setCode={safe_code}"
        if not path.exists():
            return pl.DataFrame()
        df = pl.read_parquet(path / "*.parquet")
        return df.unique(subset=["uuid"]) if "uuid" in df.columns else df

    def load_set_tokens(self, code: str) -> pl.DataFrame:
        """Load tokens for a specific set.

        Checks multiple possible token directories in order:
        1. tokenSetCode from set metadata (if specified)
        2. T{code} (standard token set prefix)
        3. {code} itself (for sets like WC00 where tokens share the set code)

        Remaps the token setCode to the parent set code so tokens
        reference an actual MTGJSON set (e.g. TZNR -> ZNR).
        """
        from mtgjson5.polars_utils import get_windows_safe_set_code

        meta = self.ctx.set_meta.get(code, {})

        # Build list of candidate token codes to check
        candidates = []
        if meta.get("tokenSetCode"):
            candidates.append(meta["tokenSetCode"])
        candidates.append(f"T{code}")
        candidates.append(code)

        # Try each candidate in order
        for token_code in candidates:
            safe_code = get_windows_safe_set_code(token_code)
            path = self.ctx.tokens_dir / f"setCode={safe_code}"
            if path.exists():
                df = pl.read_parquet(path / "*.parquet")
                # Remap token setCode to the parent set code
                if "setCode" in df.columns and token_code != code:
                    df = df.with_columns(pl.lit(code).alias("setCode"))
                return df

        return pl.DataFrame()

    def load_all_cards(self) -> pl.LazyFrame:
        """Load all cards as LazyFrame."""
        lf = pl.scan_parquet(
            self.ctx.parquet_dir / "**/*.parquet",
            cast_options=pl.ScanCastOptions(missing_struct_fields="insert"),
        )
        # keep="first" over the file scan order, so a uuid present in several
        # files resolves to the same row on every build.
        return lf.unique(subset=["uuid"], keep="first")

    def load_all_tokens(self) -> pl.LazyFrame:
        """Load all tokens as LazyFrame."""
        return pl.scan_parquet(self.ctx.tokens_dir / "**/*.parquet")

    def get_set_metadata(self, code: str) -> dict[str, Any]:
        """Get metadata for a specific set."""
        return self.ctx.set_meta.get(code, {})

    def build_languages(self, cards: list[dict[str, Any]], set_code: str | None = None) -> list[str]:
        """Build sorted language list from card foreignData and documented printings."""
        languages = {fd["language"] for card in cards for fd in card.get("foreignData", []) if fd.get("language")}
        return merge_set_languages(set_code, languages)

    def build_minimal_decks(self, set_code: str) -> list[dict[str, Any]] | None:
        """Build minimal deck references for a set, or None if no decks."""
        if self.ctx.decks_df is None:
            return None
        set_decks = self.ctx.decks_df.filter(pl.col("setCode") == set_code)
        if len(set_decks) == 0:
            return None
        minimal_decks = []
        for deck in set_decks.to_dicts():
            minimal_deck: dict[str, Any] = {
                "code": deck.get("code", set_code),
                "name": deck.get("name", ""),
                "type": deck.get("type", ""),
            }
            if deck.get("releaseDate"):
                minimal_deck["releaseDate"] = deck["releaseDate"]
            if deck.get("source"):
                minimal_deck["source"] = deck["source"]
            sealed_uuids = deck.get("sealedProductUuids")
            minimal_deck["sealedProductUuids"] = sealed_uuids if sealed_uuids else None
            if deck.get("sourceSetCodes"):
                minimal_deck["sourceSetCodes"] = deck["sourceSetCodes"]
            for board in ["mainBoard", "sideBoard"]:
                cards_list = deck.get(board)
                if cards_list:
                    minimal_deck[board] = [
                        {
                            k: v
                            for k, v in c.items()
                            if k in ("count", "uuid", "isFoil", "isEtched") and v not in (None, False)
                        }
                        for c in cards_list
                        if isinstance(c, dict)
                    ]
                else:
                    minimal_deck[board] = []
            # Commander cards: include isEtched if present
            for board in ["commander", "displayCommander"]:
                cards_list = deck.get(board)
                if cards_list:
                    minimal_deck[board] = [
                        {
                            k: v
                            for k, v in c.items()
                            if k in ("count", "uuid", "isFoil", "isEtched") and v not in (None, False)
                        }
                        for c in cards_list
                        if isinstance(c, dict)
                    ]
                else:
                    minimal_deck[board] = []
            # Other optional lists (tokens, planes, schemes) - no isEtched
            for board in ["tokens", "planes", "schemes"]:
                cards_list = deck.get(board)
                if cards_list:
                    minimal_deck[board] = [
                        {k: v for k, v in c.items() if k in ("count", "uuid", "isFoil") and v not in (None, False)}
                        for c in cards_list
                        if isinstance(c, dict)
                    ]
                else:
                    minimal_deck[board] = []
            minimal_decks.append(minimal_deck)
        return minimal_decks

    def build_sealed_products(self, set_code: str) -> list[dict[str, Any]] | None:
        """Build sealed product list for a set, or None if no products."""
        if self.ctx.sealed_df is None or len(self.ctx.sealed_df.columns) == 0:
            return None
        set_sealed = self.ctx.sealed_df.filter(pl.col("setCode") == set_code)
        if len(set_sealed) == 0:
            return None
        models = SealedProduct.from_dataframe(set_sealed)
        return [m.to_polars_dict(exclude_none=True) for m in models]

    def iter_set_codes(self) -> list[str]:
        """Get list of all set codes to include in output.

        Includes:
        - Sets with card parquet data
        - Sets with token parquet data (e.g., MSTX, L14, PR2, F18)
        - Sets with only metadata (e.g., Q01, DD3, FWB, MB1 from additional_sets.json)

        Excludes traditional token sets (type='token' AND code starts with 'T')
        like TONE, TC15, T10E. These are product token inserts.

        Keeps special token sets like L14 (League Tokens), SBRO (Substitute Cards),
        WMOM (Japanese Promo Tokens), etc. that don't start with 'T'.
        """
        from mtgjson5.constants import BAD_FILE_NAMES

        def _normalize_set_code(dir_code: str) -> str:
            """Convert Windows-safe directory code back to original set code."""
            if dir_code.endswith("_") and dir_code[:-1] in BAD_FILE_NAMES:
                return dir_code[:-1]
            return dir_code

        # Sets with card parquet data
        card_sets = {
            _normalize_set_code(p.name.replace("setCode=", ""))
            for p in self.ctx.parquet_dir.iterdir()
            if p.is_dir() and p.name.startswith("setCode=")
        }

        # Sets with token parquet data
        token_sets: set[str] = set()
        if self.ctx.tokens_dir.exists():
            token_sets = {
                _normalize_set_code(p.name.replace("setCode=", ""))
                for p in self.ctx.tokens_dir.iterdir()
                if p.is_dir() and p.name.startswith("setCode=")
            }

        # Sets with only metadata (from additional_sets.json or sealed products)
        metadata_only_sets = set(self.ctx.set_meta.keys())

        # Combine all sources
        all_sets = card_sets | token_sets | metadata_only_sets

        # Filter out traditional token sets (type='token' AND code starts with 'T')
        # Keep special token sets like L14, SBRO, WMOM that don't start with 'T'
        return sorted(
            code
            for code in all_sets
            if not (self.ctx.set_meta.get(code, {}).get("type") == "token" and code.startswith("T"))
        )


def _oracle_key(row: dict[str, Any], cols: tuple[str, ...] = ORACLE_IDENTITY_COLS) -> tuple[Any, ...]:
    """Build a hashable tuple key from a row dict for oracle identity matching.

    Converts list values (like colorIdentity) to tuples for hashability.
    """
    parts: list[Any] = []
    for c in cols:
        v = row.get(c)
        if isinstance(v, list):
            v = tuple(v)
        parts.append(v)
    return tuple(parts)


def _first_printing_key(row: dict[str, Any]) -> Any:
    """Key first printings by oracle id so renamed faces share the lookup."""
    identifiers = row.get("identifiers")
    if isinstance(identifiers, dict) and identifiers.get("scryfallOracleId"):
        return identifiers["scryfallOracleId"]
    return _oracle_key(row)


class AtomicCardsAssembler(Assembler):
    """Assembles AtomicCards grouped by name."""

    @staticmethod
    def _strip_none_recursive(obj: Any) -> Any:
        """Recursively strip None values from dicts and lists.

        Polars struct columns contain None for missing values, but Pydantic
        TypedDicts don't accept None where a string is expected.
        """
        if isinstance(obj, dict):
            return {k: AtomicCardsAssembler._strip_none_recursive(v) for k, v in obj.items() if v is not None}
        if isinstance(obj, list):
            return [AtomicCardsAssembler._strip_none_recursive(v) for v in obj if v is not None]
        return obj

    @staticmethod
    def _build_oracle_lookups(
        rows: list[dict[str, Any]],
    ) -> tuple[dict[tuple[Any, ...], list[dict[str, Any]]], dict[tuple[Any, ...], dict[str, str]]]:
        """Build consolidated foreignData and legalities lookups across all printings.

        Iterates all rows (pre-dedup) and builds:

        foreign_lookup: best foreignData entry per oracle identity + language,
            scored by completeness (non-null faceName, text, type count).
        legalities_lookup: merged legalities keeping first non-null value per format
            (rows are pre-sorted so preferred printings come first).

        Returns:
            (foreign_lookup, legalities_lookup)
        """
        # {oracle_key: {language: (score, entry)}}
        foreign_by_lang: dict[tuple[Any, ...], dict[str, tuple[int, dict[str, Any]]]] = {}
        legalities_lookup: dict[tuple[Any, ...], dict[str, str]] = {}

        for row in rows:
            key = _oracle_key(row)

            # --- foreignData ---
            fd_list = row.get("foreignData")
            if fd_list and isinstance(fd_list, list):
                lang_map = foreign_by_lang.setdefault(key, {})
                for entry in fd_list:
                    if not isinstance(entry, dict):
                        continue
                    lang = entry.get("language")
                    if not lang:
                        continue
                    score = sum(1 for f in ("faceName", "text", "type") if entry.get(f))
                    existing = lang_map.get(lang)
                    if existing is None or score > existing[0]:
                        lang_map[lang] = (score, entry)

            # --- legalities ---
            leg = row.get("legalities")
            if leg and isinstance(leg, dict):
                merged = legalities_lookup.setdefault(key, {})
                for fmt, val in leg.items():
                    if fmt not in merged and val is not None:
                        merged[fmt] = val

        # Flatten foreign_by_lang to {key: [entries]}
        foreign_lookup: dict[tuple[Any, ...], list[dict[str, Any]]] = {}
        for key, lang_map in foreign_by_lang.items():
            foreign_lookup[key] = sorted(
                (entry for _, entry in lang_map.values()),
                key=lambda e: e.get("language", ""),
            )

        return foreign_lookup, legalities_lookup

    def _build_first_printing_lookup(self, rows: list[dict[str, Any]]) -> dict[tuple[Any, ...], str]:
        """Map each oracle identity to the set code of its original (non-reprint) printing.

        If several printings are flagged as non-reprints, the one from the earliest
        released set wins, with set code breaking ties.
        """
        best: dict[tuple[Any, ...], tuple[str, str]] = {}
        for row in rows:
            set_code = row.get("setCode")
            if not set_code or row.get("isReprint"):
                continue
            # str() so a date-typed releaseDate compares cleanly against the sentinel
            release_date = str(self.get_set_metadata(set_code).get("releaseDate") or "9999-99-99")
            candidate = (release_date, set_code)
            key = _first_printing_key(row)
            if key not in best or candidate < best[key]:
                best[key] = candidate
        return {key: set_code for key, (_, set_code) in best.items()}

    def iter_atomic(self) -> Iterator[tuple[str, list[dict[str, Any]]]]:
        """Iterate over atomic cards grouped by name."""

        atomic_schema = CardAtomic.polars_schema()
        atomic_fields = set(atomic_schema.keys())

        lf = self.load_all_cards()
        available = set(lf.collect_schema().names())
        select_cols = list(atomic_fields & available)

        if "name" not in select_cols:
            select_cols.append("name")

        # Temporarily include printing-level columns for sort preference
        extra_cols = [
            c
            for c in [*EXTRA_SORT_COLS, *TIEBREAK_SORT_COLS, *FIRST_PRINTING_COLS]
            if c in available and c not in select_cols
        ]
        select_with_extras = select_cols + extra_cols

        # Build sort expressions: prefer non-oversized, non-funny, non-promo, side="a",
        # and prefer printings that have actual legalities over those with all-null
        sort_exprs = []
        if "isFunny" in available:
            sort_exprs.append(pl.col("isFunny").fill_null(False))
        for col_name in EXTRA_SORT_COLS:
            if col_name in available:
                sort_exprs.append(pl.col(col_name).fill_null(False))
        if "legalities" in available:
            sort_exprs.append(pl.col("legalities").struct.field("vintage").is_null())
        if "foreignData" in available:
            sort_exprs.append(pl.col("foreignData").list.len().fill_null(0).cast(pl.Int32).neg())
        if "side" in available:
            sort_exprs.append(pl.col("side").fill_null(""))
        # Total order: printings that tie on every preference above would otherwise
        # come out in scan order, which is not stable between builds.
        for col_name in TIEBREAK_SORT_COLS:
            if col_name in available:
                sort_exprs.append(pl.col(col_name))

        df = lf.select(select_with_extras)
        if sort_exprs:
            df = df.sort(sort_exprs, maintain_order=True)

        # Collect ALL printings before dedup so we can consolidate foreignData/legalities
        all_rows_df = df.collect()

        # Narrow: only oracle identity + the columns needed for the per-oracle lookups
        lookup_cols = [
            c
            for c in [
                *ORACLE_IDENTITY_COLS,
                "foreignData",
                "legalities",
                "identifiers",
                "setCode",
                *FIRST_PRINTING_COLS,
            ]
            if c in all_rows_df.columns
        ]
        lookup_rows = all_rows_df.select(lookup_cols).to_dicts()

        # Build consolidated lookups from all printings
        foreign_lookup, legalities_lookup = self._build_oracle_lookups(lookup_rows)
        first_printing_lookup = self._build_first_printing_lookup(lookup_rows)
        del lookup_rows

        # Now dedup on the collected DataFrame
        deduped = all_rows_df.unique(
            subset=list(ORACLE_IDENTITY_COLS),
            keep="first",
            maintain_order=True,
        ).sort(["name", "side"], maintain_order=True)
        if extra_cols:
            deduped = deduped.drop(extra_cols)

        current_name: str | None = None
        current_cards: list[dict[str, Any]] = []

        for row in deduped.to_dicts():
            name = row.get("name", "")

            if name != current_name:
                if current_name is not None and current_cards:
                    yield current_name, current_cards
                current_name = name
                current_cards = []

            key = _oracle_key(row)

            consolidated_fd = foreign_lookup.get(key)
            if consolidated_fd:
                row["foreignData"] = [
                    {k: v for k, v in entry.items() if k not in ATOMIC_FOREIGN_STRIP}
                    for entry in consolidated_fd
                    if isinstance(entry, dict)
                ]

            merged_leg = legalities_lookup.get(key)
            if merged_leg:
                row["legalities"] = merged_leg

            first_printing = first_printing_lookup.get(_first_printing_key(row))
            if first_printing:
                row["firstPrinting"] = first_printing

            # Strip printing-specific identifiers
            identifiers = row.get("identifiers")
            if isinstance(identifiers, dict):
                row["identifiers"] = {k: v for k, v in identifiers.items() if k in ATOMIC_IDENTIFIERS}

            # Strip None values from nested structs before validation
            cleaned = self._strip_none_recursive(row)
            try:
                model = CardAtomic.from_polars_row(cleaned)
                current_cards.append(model.to_polars_dict(exclude_none=True))
            except Exception:
                pass

        if current_name is not None and current_cards:
            yield current_name, current_cards

    def build(self) -> dict[str, list[dict[str, Any]]]:
        """Build complete AtomicCards data dict."""
        return dict(self.iter_atomic())


class DeckAssembler(Assembler):
    """Assembles Deck objects with expanded card data."""

    def __init__(self, ctx: AssemblyContext):
        super().__init__(ctx)
        self._uuid_index: dict[str, dict[str, Any]] | None = None
        self._token_uuids: set[str] | None = None

    def _collect_deck_uuids(self) -> set[str]:
        """Scan all deck boards to collect the set of referenced UUIDs."""
        if self.ctx.decks_df is None or self.ctx.decks_df.is_empty():
            return set()

        board_cols = ["mainBoard", "sideBoard", "commander", "displayCommander", "tokens", "planes", "schemes"]
        available = [c for c in board_cols if c in self.ctx.decks_df.columns]
        if not available:
            return set()

        uuids: set[str] = set()
        for col in available:
            try:
                col_uuids = (
                    self.ctx.decks_df.select(col)
                    .filter(pl.col(col).list.len() > 0)
                    .explode(col, empty_as_null=True)
                    .select(pl.col(col).struct.field("uuid"))
                    .filter(pl.col("uuid").is_not_null())
                    .to_series()
                    .to_list()
                )
                uuids.update(col_uuids)
            except Exception:
                pass
        return uuids

    @property
    def uuid_index(self) -> dict[str, dict[str, Any]]:
        """Lazy-build UUID -> card/token dict index.

        Uses CardSet for cards and CardToken for tokens.
        Deck-specific fields (count, isFoil, isEtched) are added in expand_card_list().

        Only loads cards/tokens that are actually referenced by decks to avoid
        converting all ~100k+ cards through Pydantic.

        Note: After building the index, source DataFrames are deleted to free memory.
        """
        if self._uuid_index is None:
            self._token_uuids = set()
            needed_uuids = self._collect_deck_uuids()
            self._uuid_index = {}

            chunk_size = 1000

            cards_lf = self.load_all_cards()
            if needed_uuids:
                cards_lf = cards_lf.filter(pl.col("uuid").is_in(needed_uuids))
            cards_df = cards_lf.collect()
            for start in range(0, len(cards_df), chunk_size):
                chunk = cards_df.slice(start, chunk_size)
                card_models = CardSet.from_dataframe(chunk)
                for card in card_models:
                    self._uuid_index[card.uuid] = card.to_output_dict()
                del card_models, chunk
            del cards_df

            tokens_lf = self.load_all_tokens()
            if needed_uuids:
                tokens_lf = tokens_lf.filter(pl.col("uuid").is_in(needed_uuids))
            tokens_df = tokens_lf.collect()
            if not tokens_df.is_empty():
                for start in range(0, len(tokens_df), chunk_size):
                    chunk = tokens_df.slice(start, chunk_size)
                    token_models = CardToken.from_dataframe(chunk)
                    for token in token_models:
                        self._uuid_index[token.uuid] = token.to_output_dict()
                        self._token_uuids.add(token.uuid)
                    del token_models, chunk
            del tokens_df

        return self._uuid_index

    def is_token(self, uuid: str) -> bool:
        """Check if a UUID belongs to a token."""
        # Ensure index is built first
        _ = self.uuid_index
        return uuid in self._token_uuids  # type: ignore[operator]

    def expand_card_list(self, refs: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """
        Expand card references to full card/token objects.

        Cards are validated through CardDeck model.
        Tokens use their existing data with deck fields (count, isFoil) added.
        """
        result = []
        for ref in refs:
            uuid = ref.get("uuid")
            if not uuid:
                continue

            card = self.uuid_index.get(uuid)
            if card is None:
                continue

            expanded = dict(card)
            expanded["count"] = ref.get("count", 1)
            expanded["isFoil"] = ref.get("isFoil", False)
            expanded["isEtched"] = ref.get("isEtched", False)

            if self.is_token(uuid):
                # Tokens validated through CardToken model
                # CardToken doesn't have deck fields, so add them after validation
                deck_token = CardToken.from_polars_row(expanded)
                token_dict = deck_token.to_polars_dict(exclude_none=True, keep_empty_lists=True)
                token_dict["count"] = ref.get("count", 1)
                if ref.get("isFoil"):
                    token_dict["isFoil"] = True
                result.append(token_dict)
            else:
                # Cards validated through CardDeck model (includes count/isFoil/isEtched)
                deck_card = CardDeck.from_polars_row(expanded)
                result.append(deck_card.to_polars_dict(exclude_none=True, keep_empty_lists=True))

        return result

    def build(self, deck_data: dict[str, Any]) -> dict[str, Any]:
        """Build a complete Deck with expanded cards."""
        result = {
            "code": deck_data.get("code", deck_data.get("setCode", "")),
            "name": deck_data.get("name", ""),
            "type": deck_data.get("type", ""),
            "releaseDate": deck_data.get("releaseDate"),
            "source": deck_data.get("source"),
        }

        sealed_uuids = deck_data.get("sealedProductUuids")
        result["sealedProductUuids"] = sealed_uuids if sealed_uuids else None

        for board in ["mainBoard", "sideBoard"]:
            refs = deck_data.get(board, [])
            result[board] = self.expand_card_list(refs) if refs else []

        for board in ["commander", "displayCommander", "planes", "schemes", "tokens"]:
            refs = deck_data.get(board)
            result[board] = self.expand_card_list(refs) if refs else []

        result["sourceSetCodes"] = deck_data.get("sourceSetCodes") or []

        return result

    def to_dataframe(self, deck_data: dict[str, Any]) -> pl.DataFrame:
        """Build a deck and return as a flattened DataFrame for parquet/csv export.

        Returns a DataFrame with one row per card in the deck, with columns:
        - deck_code, deck_name, deck_type, release_date
        - board (mainBoard, sideBoard, commander, tokens)
        - count, uuid, and all card fields
        """
        deck = self.build(deck_data)
        rows = []

        base = {
            "deck_code": deck.get("code", ""),
            "deck_name": deck.get("name", ""),
            "deck_type": deck.get("type", ""),
            "release_date": deck.get("releaseDate"),
            "source": deck.get("source"),
        }

        for board in ["mainBoard", "sideBoard", "commander", "tokens"]:
            cards = deck.get(board, [])
            for card in cards:
                row = {**base, "board": board, **card}
                rows.append(row)

        return pl.DataFrame(rows) if rows else pl.DataFrame()

    def build_all_dataframe(self, decks_df: pl.DataFrame) -> pl.DataFrame:
        """Build all decks as a single DataFrame."""
        dfs = []
        for deck_raw in decks_df.to_dicts():
            df = self.to_dataframe(deck_raw)
            if not df.is_empty():
                dfs.append(df)
        return pl.concat(dfs) if dfs else pl.DataFrame()


class DeckListAssembler(Assembler):
    """Assembles DeckList.json (deck summaries without cards)."""

    def build(self) -> list[dict[str, Any]]:
        """Build DeckList entries."""
        if self.ctx.decks_df is None:
            return []

        deck_list = []
        for deck in self.ctx.decks_df.to_dicts():
            set_code = deck.get("setCode", "")
            name = deck.get("name", "")
            safe_name = "".join(c for c in name.title() if c.isalnum())

            entry = {
                "code": set_code,
                "fileName": f"{safe_name}_{set_code}",
                "name": name,
                "type": deck.get("type", ""),
            }
            if deck.get("releaseDate"):
                entry["releaseDate"] = deck["releaseDate"]
            if deck.get("source"):
                entry["source"] = deck["source"]

            deck_list.append(entry)

        return sorted(deck_list, key=lambda d: (d["code"], d["name"]))


class SetAssembler(Assembler):
    """Assembles complete Set objects from parquet data."""

    def get_cards(self, set_code: str) -> list[dict[str, Any]]:
        """Load and serialize cards for a set, sorted by collector number."""
        df = self.load_set_cards(set_code)
        if df.is_empty():
            return []
        models = CardSet.from_dataframe(df)
        models.sort()
        return [m.to_polars_dict(exclude_none=True) for m in models]

    def get_tokens(self, set_code: str) -> list[dict[str, Any]]:
        """Load and serialize tokens for a set, sorted by collector number."""
        df = self.load_set_tokens(set_code)
        if df.is_empty():
            return []
        models = CardToken.from_dataframe(df)
        models.sort()
        result = [m.to_polars_dict(exclude_none=True) for m in models]

        # Merge token products from assembly context lookup
        if self.ctx.token_products:
            for token_dict in result:
                uuid = token_dict.get("uuid")
                if uuid and uuid in self.ctx.token_products:
                    token_dict["tokenProducts"] = self.ctx.token_products[uuid]

        return result

    def build(
        self,
        set_code: str,
        include_decks: bool = True,
        include_sealed: bool = True,
        include_booster: bool = True,
    ) -> dict[str, Any]:
        """Build a complete Set dict."""
        meta = self.get_set_metadata(set_code)
        cards = self.get_cards(set_code)
        tokens = self.get_tokens(set_code)
        translations = meta.get("translations", {})

        # Base set structure
        # Use None checks instead of truthy checks since 0 is a valid value for size fields
        base_size = meta.get("baseSetSize")
        total_size = meta.get("totalSetSize")
        set_data: dict[str, Any] = {
            "baseSetSize": (
                base_size if base_size is not None else len([c for c in cards if not c.get("isReprint")]) or len(cards)
            ),
            "cards": cards,
            "code": set_code,
            "isFoilOnly": meta.get("isFoilOnly", False),
            "isOnlineOnly": meta.get("isOnlineOnly", False),
            "keyruneCode": meta.get("keyruneCode", set_code),
            "name": meta.get("name", set_code),
            "releaseDate": meta.get("releaseDate", ""),
            "tokens": tokens,
            "totalSetSize": total_size if total_size is not None else len(cards),
            "translations": translations,
            "type": meta.get("type", ""),
        }

        # Optional fields - only include if present and truthy (booleans only when True)
        for fld in [
            "block",
            "parentCode",
            "mtgoCode",
            "tokenSetCode",
            "tcgplayerGroupId",
            "cardsphereSetId",
            "mcmId",
            "mcmIdExtras",
            "mcmName",
            "isPaperOnly",
            "isForeignOnly",
            "isNonFoilOnly",
            "isPartialPreview",
            "isUniversesBeyond",
        ]:
            val = meta.get(fld)
            # Exclude None and False (MTGJSON convention: only include True booleans)
            if val is not None and val is not False:
                set_data[fld] = val

        # Languages from foreign data
        set_data["languages"] = self.build_languages(cards, set_code)

        # Booster config
        if include_booster and set_code in self.ctx.booster_configs:
            set_data["booster"] = self.ctx.booster_configs[set_code]

        # Decks (minimal format)
        if include_decks:
            decks = self.build_minimal_decks(set_code)
            if decks is not None:
                set_data["decks"] = decks

        # Sealed products
        if include_sealed:
            sealed = self.build_sealed_products(set_code)
            if sealed is not None:
                set_data["sealedProduct"] = sealed

        return set_data

    def iter_sets(
        self,
        set_codes: list[str] | None = None,
        **kwargs: Any,
    ) -> Iterator[tuple[str, dict[str, Any]]]:
        """Iterate over built sets."""
        available = set(self.iter_set_codes())
        codes = set_codes or sorted(available)
        for code in codes:
            if code in available:
                yield code, self.build(code, **kwargs)


class SetListAssembler(Assembler):
    """Assembles SetList (set summaries without cards)."""

    def build_one(self, set_code: str) -> dict[str, Any]:
        """Build a single SetList entry."""
        meta = self.get_set_metadata(set_code)
        df = self.load_set_cards(set_code)
        card_count = len(df) if not df.is_empty() else 0
        translations = meta.get("translations", {})
        base_size = meta.get("baseSetSize")
        total_size = meta.get("totalSetSize")

        entry: dict[str, Any] = {
            "baseSetSize": base_size if base_size is not None else card_count,
            "code": set_code,
            "isFoilOnly": meta.get("isFoilOnly", False),
            "isOnlineOnly": meta.get("isOnlineOnly", False),
            "keyruneCode": meta.get("keyruneCode", set_code),
            "name": meta.get("name", set_code),
            "releaseDate": meta.get("releaseDate", ""),
            "totalSetSize": total_size if total_size is not None else card_count,
            "translations": translations,
            "type": meta.get("type", ""),
            **{
                k: v
                for k in [
                    "block",
                    "parentCode",
                    "mtgoCode",
                    "tokenSetCode",
                    "tcgplayerGroupId",
                    "cardsphereSetId",
                    "mcmId",
                    "mcmIdExtras",
                    "mcmName",
                    "isPaperOnly",
                    "isForeignOnly",
                    "isNonFoilOnly",
                    "isPartialPreview",
                    "isUniversesBeyond",
                ]
                # Exclude None and False (MTGJSON convention: only include True booleans)
                if (v := meta.get(k)) is not None and v is not False
            },
        }

        # Languages from foreign data
        fd_langs: list[str] = []
        if not df.is_empty() and "foreignData" in df.columns:
            fd_langs = (
                df.select("foreignData")
                .filter(pl.col("foreignData").list.len() > 0)
                .explode("foreignData", empty_as_null=True)
                .select(pl.col("foreignData").struct.field("language"))
                .filter(pl.col("language").is_not_null() & (pl.col("language") != ""))
                .unique()
                .to_series()
                .to_list()
            )
        entry["languages"] = merge_set_languages(set_code, fd_langs)

        # Decks (minimal format)
        decks = self.build_minimal_decks(set_code)
        if decks is not None:
            entry["decks"] = decks

        # Sealed products
        sealed = self.build_sealed_products(set_code)
        if sealed is not None:
            entry["sealedProduct"] = sealed

        return entry

    def build(self) -> list[dict[str, Any]]:
        """Build all SetList entries."""
        return [self.build_one(code) for code in self.iter_set_codes()]


class TcgplayerSkusAssembler(Assembler):
    """Assembles TcgplayerSkus.json - maps UUIDs to TCGPlayer SKU information."""

    def __init__(self, ctx: AssemblyContext):
        super().__init__(ctx)
        self._tcg_skus_lf: pl.LazyFrame | None = None
        self._tcg_to_uuid_lf: pl.LazyFrame | None = None
        self._tcg_etched_to_uuid_lf: pl.LazyFrame | None = None
        self._tcg_alt_foil_to_uuid_lf: pl.LazyFrame | None = None

    def _load_tcg_data(self) -> None:
        """Load TCGPlayer SKU data from GLOBAL_CACHE, awaiting background fetch if needed.

        Falls back to loading directly from parquet files on disk when
        GLOBAL_CACHE is empty (i.e. in a subprocess).
        """
        from mtgjson5 import constants
        from mtgjson5.data import GLOBAL_CACHE
        from mtgjson5.utils import LOGGER

        GLOBAL_CACHE._await_tcg_skus()

        self._tcg_skus_lf = GLOBAL_CACHE.tcg_skus_lf
        self._tcg_to_uuid_lf = GLOBAL_CACHE.tcg_to_uuid_lf
        self._tcg_etched_to_uuid_lf = GLOBAL_CACHE.tcg_etched_to_uuid_lf
        self._tcg_alt_foil_to_uuid_lf = GLOBAL_CACHE.tcg_alt_foil_to_uuid_lf

        # Fallback: load from disk if GLOBAL_CACHE is empty (subprocess)
        cache_dir = constants.CACHE_PATH
        fallback_map = {
            "_tcg_skus_lf": "tcg_skus.parquet",
            "_tcg_to_uuid_lf": "tcg_to_uuid.parquet",
            "_tcg_etched_to_uuid_lf": "tcg_etched_to_uuid.parquet",
            "_tcg_alt_foil_to_uuid_lf": "tcg_alt_foil_to_uuid.parquet",
        }
        for attr, filename in fallback_map.items():
            if getattr(self, attr) is None:
                path = cache_dir / filename
                if path.exists():
                    setattr(self, attr, pl.scan_parquet(path))
                    LOGGER.info(f"Loaded {filename} from disk (subprocess fallback)")

        if self._tcg_skus_lf is None:
            # A build whose fetch failed recovers a catalog from S3 or from the
            # last published build instead of writing tcg_skus.parquet, so look
            # for those too rather than writing out an empty TcgplayerSkus.json.
            from mtgjson5.providers.tcgplayer.provider import (
                archived_catalog_path,
                published_catalog_path,
            )

            for recovered in (archived_catalog_path(), published_catalog_path()):
                if recovered.exists():
                    self._tcg_skus_lf = pl.scan_parquet(recovered)
                    LOGGER.warning(f"Loaded the recovered TCGPlayer catalog {recovered.name} from disk")
                    break

    def _flatten_skus_lazy(self) -> pl.LazyFrame | None:
        """Build lazy flattened SKU pipeline (no materialization).

        Returns:
            LazyFrame with columns: productId, productName, skuId, condition,
            language, printing. None if data is unavailable.
        """
        from mtgjson5.providers.tcgplayer.models import (
            CONDITION_MAP,
            LANGUAGE_MAP,
            PRINTING_MAP,
        )

        if self._tcg_skus_lf is None:
            return None

        schema = self._tcg_skus_lf.collect_schema()
        if "skus" not in schema:
            return None

        return (
            self._tcg_skus_lf.explode("skus", empty_as_null=True)
            .unnest("skus")
            .with_columns(
                [
                    pl.col("languageId").replace_strict(LANGUAGE_MAP, default="UNKNOWN").alias("language"),
                    pl.col("printingId")
                    .replace_strict(PRINTING_MAP, default="UNKNOWN")
                    .str.replace("_", " ")
                    .alias("printing"),
                    pl.col("conditionId").replace_strict(CONDITION_MAP, default="UNKNOWN").alias("condition"),
                    pl.col("name").fill_null("").alias("productName"),
                ]
            )
            .with_columns(
                [
                    pl.col("skuId").cast(pl.Int64),
                    pl.col("productId").cast(pl.Int64),
                ]
            )
        )

    def _join_all_lazy(self, flattened_lf: pl.LazyFrame) -> list[pl.LazyFrame]:
        """Build lazy join results against all UUID mappings.

        Returns:
            List of LazyFrames, each with columns: uuid, condition, language,
            printing, productId, productName, skuId, finish.
        """
        sku_fields = ["condition", "language", "printing", "productId", "productName", "skuId"]
        parts: list[pl.LazyFrame] = []

        def _lazy_join(
            uuid_lf: pl.LazyFrame,
            id_col: str,
            is_etched: bool = False,
        ) -> None:
            uuid_lf = uuid_lf.with_columns(pl.col(id_col).cast(pl.Int64).alias("_pid")).select(["_pid", "uuid"])
            joined = flattened_lf.join(uuid_lf, left_on="productId", right_on="_pid", how="inner")
            finish_col = pl.lit("ETCHED") if is_etched else pl.lit(None, dtype=pl.String)
            parts.append(joined.select(["uuid", *sku_fields]).with_columns(finish_col.alias("finish")))

        # Normal products
        if self._tcg_to_uuid_lf is not None:
            schema = self._tcg_to_uuid_lf.collect_schema()
            if "tcgplayerProductId" in schema and "uuid" in schema:
                _lazy_join(self._tcg_to_uuid_lf, "tcgplayerProductId")

        # Etched products
        if self._tcg_etched_to_uuid_lf is not None:
            schema = self._tcg_etched_to_uuid_lf.collect_schema()
            if "tcgplayerEtchedProductId" in schema and "uuid" in schema:
                _lazy_join(self._tcg_etched_to_uuid_lf, "tcgplayerEtchedProductId", is_etched=True)

        # Alt foil products
        if self._tcg_alt_foil_to_uuid_lf is not None:
            schema = self._tcg_alt_foil_to_uuid_lf.collect_schema()
            if "tcgplayerAlternativeFoilProductId" in schema and "uuid" in schema:
                _lazy_join(self._tcg_alt_foil_to_uuid_lf, "tcgplayerAlternativeFoilProductId")

        # Sealed products (convert materialized DF → LazyFrame)
        if self.ctx.sealed_df is not None and not self.ctx.sealed_df.is_empty():
            sealed_df = self.ctx.sealed_df
            if "identifiers" in sealed_df.columns:
                sealed_lf = (
                    sealed_df.select(
                        pl.col("uuid"),
                        pl.col("identifiers").struct.field("tcgplayerProductId").cast(pl.Int64).alias("_pid"),
                    )
                    .filter(pl.col("_pid").is_not_null())
                    .lazy()
                )
                joined = flattened_lf.join(sealed_lf, left_on="productId", right_on="_pid", how="inner")
                parts.append(
                    joined.select(["uuid", *sku_fields]).with_columns(pl.lit(None, dtype=pl.String).alias("finish"))
                )

        # Token products (build small DF from Python dict → LazyFrame)
        if self.ctx.token_products:
            token_rows = []
            for token_uuid, products in self.ctx.token_products.items():
                for product in products:
                    pid = product.get("identifiers", {}).get("tcgplayerProductId")
                    if pid:
                        token_rows.append({"uuid": token_uuid, "_pid": int(pid)})
            if token_rows:
                token_lf = pl.DataFrame(token_rows).lazy()
                joined = flattened_lf.join(token_lf, left_on="productId", right_on="_pid", how="inner")
                parts.append(
                    joined.select(["uuid", *sku_fields]).with_columns(pl.lit(None, dtype=pl.String).alias("finish"))
                )

        return parts

    def iter_skus(self) -> Iterator[tuple[str, list[dict[str, Any]]]]:
        """Yield (uuid, sku_entries) pairs using a partitioned pipeline.

        Collects the flat joined result first, then
        processes in 16 UUID-prefix partitions so that the sort+group
        intermediates stay small.
        """
        import gc

        from mtgjson5.utils import LOGGER

        self._load_tcg_data()

        if self._tcg_skus_lf is None:
            LOGGER.warning("TCG SKUs data not found (tcg_skus.parquet missing). TcgplayerSkus.json will be empty.")
            return

        if (
            self._tcg_to_uuid_lf is None
            and self._tcg_etched_to_uuid_lf is None
            and self._tcg_alt_foil_to_uuid_lf is None
        ):
            LOGGER.warning("TCG to UUID mappings not found, TcgplayerSkus.json will be empty")
            return

        flattened_lf = self._flatten_skus_lazy()
        if flattened_lf is None:
            LOGGER.warning("No 'skus' column in TCG data, TcgplayerSkus.json will be empty")
            return

        parts = self._join_all_lazy(flattened_lf)
        if not parts:
            return

        flat_df = pl.concat(parts).collect()
        n_rows = len(flat_df)
        del parts, flattened_lf
        gc.collect()
        LOGGER.info(f"TcgplayerSkus: collected {n_rows:,} flat rows, grouping by partition...")

        # Cache flat result so subprocess parquet export can skip recomputation
        from mtgjson5 import constants

        cache_path = constants.CACHE_PATH / "_tcgplayer_skus_flat.parquet"
        flat_df.write_parquet(cache_path, compression="zstd", compression_level=3)
        LOGGER.info(f"TcgplayerSkus: cached flat result to {cache_path.name}")

        sku_fields = ["condition", "language", "printing", "productId", "productName", "skuId", "finish"]
        count = 0
        for prefix in "0123456789abcdef":
            chunk = flat_df.filter(pl.col("uuid").str.starts_with(prefix))
            if chunk.is_empty():
                continue
            grouped = (
                chunk.sort("skuId")
                .group_by("uuid", maintain_order=True)
                .agg(pl.struct(sku_fields).alias("skus"))
                .sort("uuid")
            )
            del chunk
            for row in grouped.iter_rows(named=True):
                uuid = row["uuid"]
                skus = row["skus"]
                # Strip null finish from non-etched entries
                for sku in skus:
                    if sku.get("finish") is None:
                        sku.pop("finish", None)
                yield uuid, skus
                count += 1
            del grouped

        del flat_df
        gc.collect()
        LOGGER.info(f"Built TcgplayerSkus with {count} UUIDs")

    def build(self) -> dict[str, list[dict[str, Any]]]:
        """Build TcgplayerSkus data dict.

        Returns:
            Dict mapping UUID to list of SKU entries.
        """
        return dict(self.iter_skus())


class CardmarketIdentifiersAssembler(Assembler):
    """Assembles CardmarketIdentifiers.json - decodes Cardmarket expansion/product IDs.

    Cardmarket's public download files only reference an opaque ``idExpansion``
    and ``idProduct`` per product. This output maps those IDs to expansion
    names, MTGJSON set codes, collector numbers, and MTGJSON UUIDs.
    """

    def _load_catalog(self) -> pl.DataFrame | None:
        """Load the raw Cardmarket product catalog from the pipeline cache."""
        from mtgjson5 import constants
        from mtgjson5.utils import LOGGER

        catalog_path = constants.CACHE_PATH / "mkm_cards.parquet"
        if not catalog_path.exists():
            LOGGER.warning(
                "Cardmarket catalog not found (mkm_cards.parquet missing). CardmarketIdentifiers.json will be empty."
            )
            return None
        try:
            return pl.read_parquet(catalog_path)
        except Exception as e:
            LOGGER.warning(f"Failed to read Cardmarket catalog: {e}")
            return None

    def _load_expansion_list(self) -> pl.DataFrame | None:
        """Load the full Cardmarket expansion list from the pipeline cache.

        The card catalog only names the expansions whose cards have been
        crawled; the expansion list names all of them, so the output can
        decode an ``idExpansion`` even before its products are linked.
        """
        from mtgjson5 import constants
        from mtgjson5.utils import LOGGER

        path = constants.CACHE_PATH / "mkm_expansions.parquet"
        if not path.exists():
            return None
        try:
            return pl.read_parquet(path)
        except Exception as e:
            LOGGER.warning(f"Failed to read Cardmarket expansion list: {e}")
            return None

    def _load_uuid_map(self) -> dict[str, list[str]]:
        """Build mcmId -> sorted UUID list from GLOBAL_CACHE or disk fallback."""
        from mtgjson5 import constants
        from mtgjson5.data import GLOBAL_CACHE

        uuid_lf = GLOBAL_CACHE.cardmarket_to_uuid_lf
        if uuid_lf is None:
            path = constants.CACHE_PATH / "cardmarket_to_uuid.parquet"
            if path.exists():
                uuid_lf = pl.scan_parquet(path)
        if uuid_lf is None:
            return {}

        df = uuid_lf.select(["mcmId", "uuid"]).collect()
        uuid_map: dict[str, list[str]] = {}
        for mcm_id, uuid in df.iter_rows():
            if mcm_id is None or uuid is None:
                continue
            uuid_map.setdefault(str(mcm_id), []).append(uuid)
        for uuids in uuid_map.values():
            uuids.sort()
        return uuid_map

    def _build_expansion_set_codes(self) -> dict[int, list[str]]:
        """Map Cardmarket expansion ID -> MTGJSON set codes via set metadata."""
        set_codes_by_expansion: dict[int, list[str]] = {}
        for code, meta in self.ctx.set_meta.items():
            for key in ("mcmId", "mcmIdExtras"):
                exp_id = meta.get(key)
                if exp_id is not None:
                    set_codes_by_expansion.setdefault(int(exp_id), []).append(code)
        for codes in set_codes_by_expansion.values():
            codes.sort()
        return set_codes_by_expansion

    def build(self) -> dict[str, dict[str, Any]]:
        """Build CardmarketIdentifiers data with expansion and product maps."""
        from mtgjson5.utils import LOGGER

        catalog = self._load_catalog()
        if catalog is None or catalog.is_empty():
            return {"expansions": {}, "products": {}}

        uuid_map = self._load_uuid_map()
        set_codes_by_expansion = self._build_expansion_set_codes()

        expansions: dict[str, dict[str, Any]] = {}
        expansion_rows = (
            catalog.select(["expansionId", "expansionName"])
            .unique()
            .filter(pl.col("expansionId").is_not_null())
            .sort("expansionId")
        )
        expansion_list = self._load_expansion_list()
        if expansion_list is not None and not expansion_list.is_empty():
            expansion_rows = (
                pl.concat([expansion_list, expansion_rows])
                .unique(subset=["expansionId"], keep="first")
                .sort("expansionId")
            )
        for row in expansion_rows.iter_rows(named=True):
            exp_id = int(row["expansionId"])
            exp_entry: dict[str, Any] = {"name": row["expansionName"]}
            set_codes = set_codes_by_expansion.get(exp_id)
            if set_codes:
                exp_entry["setCodes"] = set_codes
            expansions[str(exp_id)] = exp_entry

        products: dict[str, dict[str, Any]] = {}
        product_rows = (
            catalog.select(["mcmId", "name", "number", "expansionId"])
            .unique(subset=["mcmId"], keep="first")
            .filter(pl.col("mcmId").is_not_null())
            .sort("mcmId")
        )
        for row in product_rows.iter_rows(named=True):
            product_id = str(int(row["mcmId"]))
            entry: dict[str, Any] = {"name": row["name"]}
            if row["number"]:
                entry["number"] = row["number"]
            if row["expansionId"] is not None:
                entry["expansionId"] = int(row["expansionId"])
            uuids = uuid_map.get(product_id)
            if uuids:
                entry["uuids"] = uuids
            products[product_id] = entry

        LOGGER.info(f"Built CardmarketIdentifiers with {len(expansions)} expansions and {len(products)} products")
        return {"expansions": expansions, "products": products}


def _sort_rows(df: pl.DataFrame, keys: list[str]) -> pl.DataFrame:
    """Sort by whichever of ``keys`` exist, so table row order is reproducible."""
    present = [k for k in keys if k in df.columns]
    if not present:
        return df
    return df.sort(present, nulls_last=True, maintain_order=True)


class TableAssembler:
    """Build normalized relational tables from card data."""

    @staticmethod
    def build_all(
        cards_df: pl.DataFrame,
        tokens_df: pl.DataFrame | None = None,
        sets_df: pl.DataFrame | None = None,
        token_products: dict[str, list[dict[str, Any]]] | None = None,
    ) -> dict[str, pl.DataFrame]:
        """
        Build all normalized tables for SQL/CSV export.

        Returns:
            Dict mapping table name to DataFrame
        """
        from .serializers import normalize_optional_fields, serialize_complex_types
        from .token_products import build_token_product_tables

        tables: dict[str, pl.DataFrame] = {}

        # Deduplicate by UUID upfront so all normalized tables are consistent,
        # then fix the row order so SQL/CSV/Parquet output is reproducible.
        # Tables derived from cards_df below inherit this order.
        cards_df = _sort_rows(cards_df.unique(subset=["uuid"], keep="first", maintain_order=True), ["setCode", "uuid"])
        schema = cards_df.schema

        # Select card columns, excluding normalized and non-CDN fields
        cards_cols = [c for c in cards_df.columns if c not in CARDS_TABLE_EXCLUDE and not c.startswith("_")]

        cards_for_export = cards_df.select(cards_cols)
        cards_for_export = normalize_optional_fields(cards_for_export)
        tables["cards"] = serialize_complex_types(cards_for_export)

        # cardIdentifiers - unnest struct
        if "identifiers" in schema and isinstance(schema["identifiers"], pl.Struct):
            tables["cardIdentifiers"] = (
                cards_df.select("uuid", "identifiers").filter(pl.col("identifiers").is_not_null()).unnest("identifiers")
            )

        # cardLegalities - unnest struct
        if "legalities" in schema and isinstance(schema["legalities"], pl.Struct):
            tables["cardLegalities"] = (
                cards_df.select("uuid", "legalities").filter(pl.col("legalities").is_not_null()).unnest("legalities")
            )

        # cardForeignData - explode list of structs
        # Note: foreignData struct may contain its own uuid field, so we alias
        # the card uuid first, then drop any struct uuid after unnest
        if "foreignData" in schema and isinstance(schema["foreignData"], pl.List):
            foreign_df = (
                cards_df.select(pl.col("uuid").alias("_card_uuid"), "foreignData")
                .filter(pl.col("foreignData").list.len() > 0)
                .explode("foreignData", empty_as_null=True)
                .unnest("foreignData")
            )
            foreign_df = _sort_rows(foreign_df, ["_card_uuid", "language", "uuid"])
            # Drop struct's uuid if present, keep card's uuid
            if "uuid" in foreign_df.columns:
                foreign_df = foreign_df.drop("uuid")
            tables["cardForeignData"] = foreign_df.rename({"_card_uuid": "uuid"})

        # cardRulings - explode list of structs
        if "rulings" in schema and isinstance(schema["rulings"], pl.List):
            tables["cardRulings"] = (
                cards_df.select("uuid", "rulings")
                .filter(pl.col("rulings").list.len() > 0)
                .explode("rulings", empty_as_null=True)
                .unnest("rulings")
                .drop("source")
                .rename({"publishedAt": "date", "comment": "text"})
                .with_columns(pl.col("date").str.to_date("%Y-%m-%d"))
                .sort("uuid", "date", "text", maintain_order=True)
            )

        # cardPurchaseUrls - unnest struct
        if "purchaseUrls" in schema and isinstance(schema["purchaseUrls"], pl.Struct):
            tables["cardPurchaseUrls"] = (
                cards_df.select("uuid", "purchaseUrls")
                .filter(pl.col("purchaseUrls").is_not_null())
                .unnest("purchaseUrls")
            )

        # tokens - serialize list columns as JSON strings (like cards)
        if tokens_df is not None and len(tokens_df) > 0:
            tokens_df = _sort_rows(tokens_df, ["setCode", "uuid"])
            token_schema = tokens_df.schema
            token_cols = [c for c in tokens_df.columns if c not in TOKENS_TABLE_EXCLUDE and not c.startswith("_")]
            tokens_for_export = tokens_df.select(token_cols)
            tokens_for_export = normalize_optional_fields(tokens_for_export)
            tables["tokens"] = serialize_complex_types(tokens_for_export)

            if "identifiers" in token_schema and isinstance(token_schema["identifiers"], pl.Struct):
                tables["tokenIdentifiers"] = (
                    tokens_df.select("uuid", "identifiers")
                    .filter(pl.col("identifiers").is_not_null())
                    .unnest("identifiers")
                )

        # tokenProducts, tokenProductParts, tokenProductIdentifiers
        for name, df in build_token_product_tables(token_products).items():
            tables[name] = serialize_complex_types(df)

        # sets - serialize list columns as JSON strings, exclude translations (normalized)
        if sets_df is not None and len(sets_df) > 0:
            sets_df = _sort_rows(sets_df, ["code"])
            sets_schema = sets_df.schema
            sets_cols = [c for c in sets_df.columns if c not in SETS_TABLE_EXCLUDE and not c.startswith("_")]
            sets_for_export = sets_df.select(sets_cols)
            tables["sets"] = serialize_complex_types(sets_for_export)

            # setTranslations
            if "translations" in sets_schema and isinstance(sets_schema["translations"], pl.Struct):
                trans_wide = (
                    sets_df.select("code", "translations")
                    .filter(pl.col("translations").is_not_null())
                    .unnest("translations")
                )
                lang_cols = [c for c in trans_wide.columns if c != "code"]
                if lang_cols:
                    trans_df = (
                        trans_wide.unpivot(
                            index="code",
                            on=lang_cols,
                            variable_name="language",
                            value_name="translation",
                        )
                        .filter(pl.col("translation").is_not_null())
                        .sort("code", "language")
                    )
                    if len(trans_df) > 0:
                        tables["setTranslations"] = trans_df

            # sealedProducts - explode list of structs
            if "sealedProduct" in sets_schema and isinstance(sets_schema["sealedProduct"], pl.List):
                sealed_filtered = sets_df.select(pl.col("code").alias("_set_code"), "sealedProduct").filter(
                    pl.col("sealedProduct").list.len() > 0
                )
                if len(sealed_filtered) > 0:
                    sealed_exploded = sealed_filtered.explode("sealedProduct", empty_as_null=True).unnest(
                        "sealedProduct"
                    )
                    # Drop setCode from struct if present (redundant with parent code)
                    if "setCode" in sealed_exploded.columns:
                        sealed_exploded = sealed_exploded.drop("setCode")
                    sealed_exploded = _sort_rows(sealed_exploded, ["_set_code", "uuid"])
                    tables["sealedProducts"] = serialize_complex_types(sealed_exploded.rename({"_set_code": "setCode"}))

            # setDecks - explode list of structs
            if "decks" in sets_schema and isinstance(sets_schema["decks"], pl.List):
                decks_filtered = sets_df.select(pl.col("code").alias("_set_code"), "decks").filter(
                    pl.col("decks").list.len() > 0
                )
                if len(decks_filtered) > 0:
                    decks_exploded = decks_filtered.explode("decks", empty_as_null=True).unnest("decks")
                    tables["setDecks"] = serialize_complex_types(decks_exploded.rename({"_set_code": "setCode"}))

        return tables

    @staticmethod
    def build_boosters(
        booster_configs: dict[str, dict[str, Any]],
    ) -> dict[str, pl.DataFrame]:
        """
        Build booster configuration tables.

        Returns:
            Dict with tables: setBoosterSheets, setBoosterSheetCards,
            setBoosterContents, setBoosterContentWeights
        """
        sheets_records: list[dict[str, str | int | bool]] = []
        sheet_cards_records: list[dict[str, str | int]] = []
        contents_records: list[dict[str, str | int]] = []
        weights_records: list[dict[str, str | int]] = []

        for set_code, config in booster_configs.items():
            if not isinstance(config, dict):
                continue

            for booster_name, booster_data in config.items():
                if not isinstance(booster_data, dict):
                    continue

                # Parse sheets
                sheets = booster_data.get("sheets", {})
                for sheet_name, sheet_data in sheets.items():
                    if not isinstance(sheet_data, dict):
                        continue

                    sheets_records.append(
                        {
                            "setCode": set_code,
                            "boosterName": booster_name,
                            "sheetName": sheet_name,
                            "sheetIsFoil": sheet_data.get("foil", False),
                            "sheetHasBalanceColors": sheet_data.get("balanceColors", False),
                            "sheetTotalWeight": sheet_data.get("totalWeight", 0),
                        }
                    )

                    # Parse cards in sheet
                    cards = sheet_data.get("cards", {})
                    for card_uuid, weight in cards.items():
                        sheet_cards_records.append(
                            {
                                "setCode": set_code,
                                "boosterName": booster_name,
                                "sheetName": sheet_name,
                                "cardUuid": card_uuid,
                                "cardWeight": weight,
                            }
                        )

                # Parse boosters (contents and weights)
                boosters = booster_data.get("boosters", [])
                for idx, booster_variant in enumerate(boosters):
                    if not isinstance(booster_variant, dict):
                        continue

                    booster_weight = booster_variant.get("weight", 1)
                    weights_records.append(
                        {
                            "setCode": set_code,
                            "boosterName": booster_name,
                            "boosterIndex": idx,
                            "boosterWeight": booster_weight,
                        }
                    )

                    contents = booster_variant.get("contents", {})
                    for sheet_name, picks in contents.items():
                        contents_records.append(
                            {
                                "setCode": set_code,
                                "boosterName": booster_name,
                                "boosterIndex": idx,
                                "sheetName": sheet_name,
                                "sheetPicks": picks,
                            }
                        )

        return {
            "setBoosterSheets": (pl.DataFrame(sheets_records) if sheets_records else pl.DataFrame()),
            "setBoosterSheetCards": (pl.DataFrame(sheet_cards_records) if sheet_cards_records else pl.DataFrame()),
            "setBoosterContents": (pl.DataFrame(contents_records) if contents_records else pl.DataFrame()),
            "setBoosterContentWeights": (pl.DataFrame(weights_records) if weights_records else pl.DataFrame()),
        }


class KeywordsAssembler(Assembler):
    """Assembles Keywords.json from cached Scryfall catalogs.

    Uses keyword data loaded by GlobalCache during initialization,
    avoiding API calls during assembly.
    """

    def build(self) -> dict[str, list[str]]:
        """Build Keywords data dict.

        Returns:
            Dict with abilityWords, keywordAbilities, and keywordActions lists.
        """
        return self.ctx.keyword_data


class CardTypesAssembler(Assembler):
    """Assembles CardTypes.json from cached Scryfall catalogs and Magic rules.

    Uses card type data loaded by GlobalCache during initialization,
    avoiding API calls during assembly.
    """

    def build(self) -> dict[str, dict[str, list[str]]]:
        """Build CardTypes data dict.

        Returns:
            Dict mapping card types to their subTypes and superTypes.
        """
        cached = self.ctx.card_type_data
        super_types = self.ctx.super_types
        planar_types = self.ctx.planar_types

        subtypes = {
            "artifact": cached.get("artifact", []),
            "battle": cached.get("battle", []),
            "conspiracy": [],
            "creature": cached.get("creature", []),
            "enchantment": cached.get("enchantment", []),
            "instant": cached.get("spell", []),
            "land": cached.get("land", []),
            "phenomenon": [],
            "plane": planar_types,
            "planeswalker": cached.get("planeswalker", []),
            "scheme": [],
            "sorcery": cached.get("spell", []),
            "tribal": [],
            "vanguard": [],
        }

        return {
            card_type: {
                "subTypes": sorted(sub_list),
                "superTypes": sorted(super_types),
            }
            for card_type, sub_list in subtypes.items()
        }


class AllIdentifiersAssembler(Assembler):
    """Assembles AllIdentifiers.json - UUID to card/token mapping."""

    def iter_entries(self) -> Iterator[tuple[str, dict[str, Any]]]:
        """Yield (uuid, data) pairs for all cards and tokens.

        Reads all parquet partitions in one shot, deduplicates by uuid, then iterates rows through
        the lightweight ``_clean_row()`` cleanup.
        """
        import gc

        from mtgjson5.utils import LOGGER

        count = 0

        frames = []
        for label, pq_dir in (
            ("cards", self.ctx.parquet_dir),
            ("tokens", self.ctx.tokens_dir),
        ):
            if not pq_dir.exists():
                continue
            LOGGER.info(f"Loading {label} for AllIdentifiers...")
            try:
                df = pl.read_parquet(pq_dir / "**/*.parquet")
            except Exception:
                continue
            if "uuid" in df.columns:
                df = df.unique(subset=["uuid"], keep="first")
            LOGGER.info(f"  {label}: {len(df)} rows loaded")
            frames.append(df)

        if frames:
            combined = pl.concat(frames, how="diagonal").sort("uuid")
            del frames
            gc.collect()
            LOGGER.info(f"AllIdentifiers: {len(combined)} total rows, iterating sorted...")
            for row in combined.iter_rows(named=True):
                uuid = row.get("uuid")
                if not uuid:
                    continue
                yield uuid, _clean_row(row)
                count += 1
                if count % 20000 == 0:
                    LOGGER.info(f"AllIdentifiers: streamed {count} entries")
            del combined
            gc.collect()

        LOGGER.info(f"Built AllIdentifiers with {count} entries")


def _clean_row(row: dict[str, Any]) -> dict[str, Any]:
    """Clean a parquet row dict for JSON output.

    Parquet columns are already camelCase-aliased so no field renaming
    is needed.  This applies the same rules as PolarsMixin.to_output_dict()
    but without the Pydantic round-trip:
    - Drop None values
    - Ensure legalities/purchaseUrls are at least ``{}``
    - Omit empty lists in OMIT_EMPTY_LIST_FIELDS
    - Sort lists in SORTED_LIST_FIELDS
    - Remap rulings: publishedAt→date, comment→text, drop source
    - Sort rulings by (date, text); foreignData by language
    - Drop falsey scalars outside ALLOW_IF_FALSEY
    - Convert struct dicts: recursively drop None from nested dicts/lists
    """
    result: dict[str, Any] = {}

    for key, value in row.items():
        if value is None:
            # legalities/purchaseUrls must exist as empty dicts
            if key in ("legalities", "purchaseUrls"):
                result[key] = {}
            continue

        if isinstance(value, dict):
            cleaned = _clean_struct(value)
            if key in ("legalities", "purchaseUrls"):
                result[key] = cleaned if cleaned else {}
            elif cleaned or key in ALLOW_IF_FALSEY:
                result[key] = cleaned
            continue

        if isinstance(value, list):
            if not value:
                if key not in OMIT_EMPTY_LIST_FIELDS:
                    result[key] = value
                continue
            # Clean nested structs in lists
            if isinstance(value[0], dict):
                if key == "rulings":
                    # Remap Scryfall field names → MTGJSON aliases
                    cleaned_list = _remap_rulings(value)
                    result[key] = sorted(
                        cleaned_list,
                        key=lambda r: (r.get("date", ""), r.get("text", "")),
                    )
                elif key == "foreignData":
                    cleaned_list = [_clean_struct(v) for v in value]
                    result[key] = sorted(cleaned_list, key=lambda r: r.get("language", ""))
                else:
                    result[key] = [_clean_struct(v) for v in value]
            elif key in SORTED_LIST_FIELDS:
                try:
                    result[key] = sorted(value)
                except TypeError:
                    result[key] = value
            else:
                result[key] = value
            continue

        # Scalars: drop falsey values outside allow-list
        if key not in ALLOW_IF_FALSEY and (value is False or value == ""):
            continue
        result[key] = value

    # Preserve WUBRG color order for split/adventure layouts
    layout = result.get("layout")
    if layout in WUBRG_COLOR_LAYOUTS and "colors" in result and result["colors"]:
        result["colors"] = sorted(result["colors"], key=lambda c: WUBRG_ORDER.get(c, 99))

    return result


def _remap_rulings(rulings: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Remap Scryfall ruling fields to MTGJSON output names.

    Scryfall stores: source, publishedAt, comment
    MTGJSON outputs: date, text
    """
    result = []
    for r in rulings:
        out: dict[str, Any] = {}
        for k, v in r.items():
            if v is None:
                continue
            if k == "publishedAt":
                out["date"] = v
            elif k == "comment":
                out["text"] = v
            elif k == "source":
                # Dropped from output
                continue
            else:
                out[k] = v
        if out:
            result.append(out)
    return result


def _clean_struct(d: dict[str, Any]) -> dict[str, Any]:
    """Recursively drop None values from a nested struct dict."""
    result: dict[str, Any] = {}
    for k, v in d.items():
        if v is None:
            continue
        if isinstance(v, dict):
            cleaned = _clean_struct(v)
            if cleaned:
                result[k] = cleaned
        elif isinstance(v, list):
            if v and isinstance(v[0], dict):
                result[k] = [_clean_struct(item) for item in v]
            elif v:
                result[k] = v
        else:
            result[k] = v
    return result


class EnumValuesAssembler(Assembler):
    """Assembles EnumValues.json by collecting unique values from card/set data.

    Mirrors the v1 MtgjsonEnumValuesObject logic using Polars DataFrames
    instead of iterating over AllPrintings JSON.
    """

    CARD_FIELDS = [
        "availability",
        "boosterTypes",
        "borderColor",
        "colorIdentity",
        "colorIndicator",
        "colors",
        "duelDeck",
        "finishes",
        "frameEffects",
        "frameVersion",
        "gameChangerCategory",
        "language",
        "layout",
        "promoTypes",
        "rarity",
        "securityStamp",
        "side",
        "subtypes",
        "supertypes",
        "types",
        "watermark",
    ]

    SET_FIELDS = ["type"]

    FOREIGN_DATA_FIELDS = ["language"]

    def _collect_unique(self, series: pl.Series) -> list[str]:
        """Collect unique non-null string values from a Series, handling lists."""
        if series.dtype == pl.List(pl.String) or isinstance(series.dtype, pl.List):
            exploded = series.explode().drop_nulls().cast(pl.String)
            return sorted(set(exploded.to_list()))
        return sorted(set(series.drop_nulls().cast(pl.String).to_list()))

    def build(self) -> dict[str, dict[str, list[str]]]:
        """Build EnumValues data dict.

        Returns:
            Dict with card, set, foreignData, sealedProduct, deck,
            keywords, and tcgplayerSkus enum value lists.
        """
        from mtgjson5.utils import LOGGER

        result: dict[str, dict[str, list[str]]] = {}

        # --- Card enums ---
        LOGGER.info("EnumValues: collecting card enums...")
        cards_lf = self.load_all_cards()
        tokens_lf = self.load_all_tokens()

        # Combine cards and tokens
        card_cols = [c for c in self.CARD_FIELDS if c in cards_lf.collect_schema().names()]
        token_cols = [c for c in self.CARD_FIELDS if c in tokens_lf.collect_schema().names()]
        all_cols = sorted(set(card_cols) | set(token_cols))

        cards_df = cards_lf.select([c for c in all_cols if c in cards_lf.collect_schema().names()]).collect()
        tokens_df = tokens_lf.select([c for c in all_cols if c in tokens_lf.collect_schema().names()]).collect()

        card_enums: dict[str, list[str]] = {}
        for col in all_cols:
            values: set[str] = set()
            if col in cards_df.columns:
                values.update(self._collect_unique(cards_df[col]))
            if col in tokens_df.columns:
                values.update(self._collect_unique(tokens_df[col]))
            card_enums[col] = sorted(values)

        result["card"] = card_enums

        # --- Set enums ---
        set_enums: dict[str, list[str]] = {}
        for field in self.SET_FIELDS:
            values_set: set[str] = set()
            for meta in self.ctx.set_meta.values():
                val = meta.get(field)
                if val is not None:
                    values_set.add(str(val))
            set_enums[field] = sorted(values_set)

        # Collect set languages from foreignData
        languages: set[str] = {"English"}
        fd_col = "foreignData"
        if fd_col in cards_lf.collect_schema().names():
            fd_series = cards_lf.select(fd_col).collect()[fd_col]
            if isinstance(fd_series.dtype, pl.List):
                exploded = fd_series.explode().drop_nulls()
                if isinstance(exploded.dtype, pl.Struct) and "language" in [f.name for f in exploded.dtype.fields]:
                    lang_series = exploded.struct.field("language").drop_nulls()
                    languages.update(lang_series.to_list())
        set_enums["languages"] = sorted(languages)
        result["set"] = set_enums

        # --- ForeignData enums ---
        foreign_enums: dict[str, list[str]] = {}
        foreign_languages = languages - {"English"}
        foreign_enums["language"] = sorted(foreign_languages)
        result["foreignData"] = foreign_enums

        # --- Sealed product enums ---
        if self.ctx.sealed_df is not None and not self.ctx.sealed_df.is_empty():
            sealed_enums: dict[str, list[str]] = {}
            for field in ("category", "subtype"):
                if field in self.ctx.sealed_df.columns:
                    sealed_enums[field] = self._collect_unique(self.ctx.sealed_df[field])
            if sealed_enums:
                result["sealedProduct"] = sealed_enums

        # --- Deck enums ---
        if self.ctx.decks_df is not None and not self.ctx.decks_df.is_empty():
            deck_enums: dict[str, list[str]] = {}
            if "type" in self.ctx.decks_df.columns:
                deck_enums["type"] = self._collect_unique(self.ctx.decks_df["type"])
            if deck_enums:
                result["deck"] = deck_enums

        # --- Keywords ---
        if self.ctx.keyword_data:
            result["keywords"] = {k: sorted(v) for k, v in self.ctx.keyword_data.items()}

        # --- TCGPlayer SKU enums ---
        from mtgjson5.providers.tcgplayer.models import (
            CONDITION_MAP,
            LANGUAGE_MAP,
            PRINTING_MAP,
        )

        result["tcgplayerSkus"] = {
            "condition": sorted(CONDITION_MAP.values()),
            "finishes": ["FOIL_ETCHED"],
            "language": sorted(LANGUAGE_MAP.values()),
            "printing": sorted(PRINTING_MAP.values()),
        }

        return result


class CompiledListAssembler:
    """Assembles CompiledList.json - sorted list of compiled output files."""

    COMPILED_FILES = [
        "AllDecks",
        "AllIdentifiers",
        "AllPrices",
        "AllPricesToday",
        "AllPrintings",
        "AtomicCards",
        "CardTypes",
        "CardmarketIdentifiers",
        "CompiledList",
        "DeckList",
        "EnumValues",
        "Keywords",
        "Legacy",
        "LegacyAtomic",
        "Meta",
        "Modern",
        "ModernAtomic",
        "PauperAtomic",
        "Pioneer",
        "PioneerAtomic",
        "SetList",
        "Standard",
        "StandardAtomic",
        "TcgplayerSkus",
        "Vintage",
        "VintageAtomic",
    ]

    def build(self) -> list[str]:
        """Build CompiledList data.

        Returns:
            Sorted list of compiled output file names.
        """
        return sorted(self.COMPILED_FILES)
