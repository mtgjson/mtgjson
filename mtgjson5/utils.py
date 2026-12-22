"""
MTGJSON simple utilities
"""

import collections
import hashlib
import json
import logging
import os
import pathlib
import re
import time
from collections.abc import Iterator
from functools import lru_cache
from typing import Any

import polars as pl
import requests

from . import constants
from .mtgjson_config import MtgjsonConfig

LOGGER = logging.getLogger(__name__)

_CURRENT_LOG_FILE: str | None = None


def init_logger(log_file: str | None = None) -> None:
    """Initialize the main system logger.

    Args:
        log_file: Path to the log file.  When *None* (default), a new
            timestamped file is created.  Subprocesses should pass the
            parent's log file path (via :func:`get_log_file`) so that
            all processes write to the same log.
    """
    global _CURRENT_LOG_FILE
    constants.LOG_PATH.mkdir(parents=True, exist_ok=True)

    if log_file is None:
        start_time = time.strftime("%Y-%m-%d_%H.%M.%S")
        log_file = str(constants.LOG_PATH.joinpath(f"mtgjson_{start_time}.log"))

    _CURRENT_LOG_FILE = log_file

    logging.basicConfig(
        level=(logging.DEBUG if os.environ.get("MTGJSON5_DEBUG", "").lower() in ["true", "1"] else logging.INFO),
        format="[%(levelname)s] %(asctime)s: %(message)s",
        handlers=[
            logging.StreamHandler(),
            logging.FileHandler(log_file),
        ],
        force=True,
    )
    logging.getLogger("urllib3").setLevel(logging.ERROR)


def get_log_file() -> str | None:
    """Return the active log file path, or *None* if :func:`init_logger` has not been called."""
    return _CURRENT_LOG_FILE


def url_keygen(unique_seed: int | str, with_leading: bool = True) -> str:
    """
    Generates a key that MTGJSON will use for redirection
    :param unique_seed: Link seed
    :param with_leading: Should URL be included
    :return: URL Key
    """
    return_value = "https://mtgjson.com/links/" if with_leading else ""
    return f"{return_value}{hashlib.sha256(str(unique_seed).encode()).hexdigest()[:16]}"


def to_camel_case(snake_str: str) -> str:
    """
    Convert "snake_case" => "camelCase"
    :param snake_str: Snake String
    :return: Camel String
    """
    components = snake_str.split("_")
    return components[0] + "".join(x.title() for x in components[1:])


def to_snake_case(camel_str: str) -> str:
    """
    Convert "camelCase" => "snake_case"
    :param camel_str: Camel String
    :return: Snake String
    """
    return "".join(["_" + char.lower() if char.isupper() else char for char in camel_str]).lstrip("_")


def parse_magic_rules_subset(magic_rules: str, start_header: str = "", end_header: str = "") -> str:
    """
    Split up the magic rules to get a smaller working subset for parsing
    :param magic_rules: Magic rules to split up
    :param start_header: Start of content
    :param end_header: End of content
    :return: Smaller set of content
    """
    # Keyword actions are found in section XXX
    if start_header and end_header:
        magic_rules = magic_rules.split(start_header)[2].split(end_header)[0]

    # Windows line endings... yuck
    valid_line_segments = "\n".join(magic_rules.splitlines())

    return valid_line_segments


def sort_internal_lists(data: Any) -> Any:
    """
    Sort all lists & sets within a given data structure
    :param data: Data structure to internally sort
    :return Data structure with sorted lists
    """
    if isinstance(data, dict):
        for key, value in data.items():
            data[key] = sort_internal_lists(value)
    elif isinstance(data, (set, list)):
        return sorted([x for x in list(data) if x is not None])

    return data


def get_file_hash(file_to_hash: pathlib.Path, block_size: int = 65536) -> str:
    """
    Given a file, generate a hash of the contents
    :param file_to_hash: File to generate the hash of
    :param block_size: How big a chunk to read in at a time
    :return file hash
    """
    if not file_to_hash.is_file():
        LOGGER.warning(f"Unable to find {file_to_hash}, no hashes generated")
        return ""

    # Hash can be adjusted in consts.py file
    hash_operation = constants.HASH_TO_GENERATE.copy()

    with file_to_hash.open("rb") as file:
        while True:
            data = file.read(block_size)
            if not data:
                break
            hash_operation.update(data)

    return hash_operation.hexdigest()


def generate_output_file_hashes(directory: pathlib.Path) -> None:
    """
    Given a directory, hash each file within it and write that hash
    out to the file "FILENAME.HASH_NAME"
    :param directory: Directory to hash
    """
    # Don't hash documentation or types output directories
    excluded_dirs = {"data-models", "types"}

    for file in directory.glob("**/*"):
        if file.is_dir():
            continue

        # Skip documentation and types output directories
        relative = file.relative_to(directory)
        if relative.parts[0] in excluded_dirs:
            continue

        # Skip the root TypeScript bundle
        if file.name == "AllMTGJSONTypes.ts":
            continue

        # Don't hash the hash file...
        if file.name.endswith(constants.HASH_TO_GENERATE.name):
            continue

        generated_hash = get_file_hash(file)
        if not generated_hash:
            continue

        hash_file_name = f"{file.name}.{constants.HASH_TO_GENERATE.name}"
        with file.parent.joinpath(hash_file_name).open("w", encoding="utf-8") as hash_file:
            hash_file.write(generated_hash)


# Every JSON output wraps its payload as {"meta": {...}, "data": ...}. Writers put
# meta first; deck files sort keys and put it last. Meta is flat strings, so a
# brace-free match finds its end without parsing the (up to ~700MB) file.
_META_FIRST = re.compile(rb'^\{\s*"meta"\s*:\s*\{[^{}]*\}')
_META_LAST = re.compile(rb',\s*"meta"\s*:\s*\{[^{}]*\}\s*\}\s*$')
_COMPRESSED_SUFFIXES = (".bz2", ".gz", ".xz", ".zip")


def get_content_hash(file_to_hash: pathlib.Path, block_size: int = 1 << 20) -> str | None:
    """Hash a JSON output file's payload, leaving out its daily-changing meta block.

    Two builds with the same data produce the same content hash even though
    their bytes (and full-file sha256) differ by the build date in meta.
    :param file_to_hash: JSON file to hash
    :param block_size: Read size
    :return content hash, or None if the file isn't a meta-wrapped JSON file
    """
    if file_to_hash.suffix != ".json":
        return None

    size = file_to_hash.stat().st_size
    with file_to_hash.open("rb") as file:
        head = file.read(4096)
        if match := _META_FIRST.match(head):
            start, end = match.end(), size
        else:
            file.seek(max(0, size - 4096))
            tail_offset = file.tell()
            match = _META_LAST.search(file.read())
            if not match:
                return None
            start, end = 0, tail_offset + match.start()

        hash_operation = constants.HASH_TO_GENERATE.copy()
        file.seek(start)
        remaining = end - start
        while remaining > 0:
            data = file.read(min(block_size, remaining))
            if not data:
                break
            hash_operation.update(data)
            remaining -= len(data)

    return hash_operation.hexdigest()


def _load_previous_manifest(location: str) -> dict[str, Any]:
    """Read the previous build's manifest from a path or URL; empty if unavailable."""
    if not location:
        return {}
    try:
        if location.startswith(("http://", "https://")):
            response = requests.get(location, timeout=30)
            response.raise_for_status()
            return dict(response.json())
        return dict(json.loads(pathlib.Path(location).read_text(encoding="utf-8")))
    except Exception as e:
        LOGGER.warning(f"Previous manifest unavailable at {location}, all content dates reset: {e}")
        return {}


def generate_build_manifest(
    directory: pathlib.Path,
    assembly_results: dict[str, int],
) -> None:
    """Generate BuildManifest.json cataloging all output files with sizes and hashes.

    Each file gets its full-file ``sha256`` (from the sidecar written by
    generate_output_file_hashes). Meta-wrapped JSON files, and the compressed
    copies of them, also get ``content_sha256``, which ignores the build date,
    and ``content_changed_on``, the build date that content first appeared.
    Clients can poll this one file and fetch only what actually changed.

    ``content_changed_on`` is carried forward from the manifest at
    [MTGJSON] previous_manifest (path or URL); without it, every date resets
    to today.

    Args:
        directory: Build output directory to scan.
        assembly_results: Record counts from assembly (e.g. AllIdentifiers: 117449).
    """
    import contextlib
    import datetime
    import subprocess
    from concurrent.futures import ThreadPoolExecutor

    excluded_dirs = {"data-models", "types"}
    excluded_names = {"AllMTGJSONTypes.ts", "BuildManifest.json"}

    files: dict[str, dict[str, Any]] = {}
    paths: dict[str, pathlib.Path] = {}
    total_size = 0

    for file in sorted(directory.rglob("*")):
        if file.is_dir():
            continue

        relative = file.relative_to(directory)
        relative_str = relative.as_posix()

        # Skip excluded directories
        if relative.parts[0] in excluded_dirs:
            continue

        # Skip excluded file names
        if file.name in excluded_names:
            continue

        # Skip hash sidecars, logs, and profile output
        if file.name.endswith(f".{constants.HASH_TO_GENERATE.name}"):
            continue
        if file.suffix == ".log":
            continue
        if file.name in ("profile_report.json", "profile_summary.log"):
            continue

        size = file.stat().st_size
        entry: dict[str, Any] = {"size_bytes": size}
        sidecar = file.with_name(f"{file.name}.{constants.HASH_TO_GENERATE.name}")
        if sidecar.is_file():
            entry[constants.HASH_TO_GENERATE.name] = sidecar.read_text(encoding="utf-8").strip()
        files[relative_str] = entry
        paths[relative_str] = file
        total_size += size

    # hashlib releases the GIL on large reads, so threads parallelize this
    json_files = [name for name in files if name.endswith(".json")]
    with ThreadPoolExecutor(max_workers=os.cpu_count() or 4) as executor:
        content_hashes = dict(
            zip(json_files, executor.map(lambda n: get_content_hash(paths[n]), json_files), strict=True)
        )

    previous_files = _load_previous_manifest(MtgjsonConfig().get("MTGJSON", "previous_manifest")).get("files", {})
    for name, entry in files.items():
        base = name
        for suffix in _COMPRESSED_SUFFIXES:
            if name.endswith(suffix):
                base = name[: -len(suffix)]
                break
        content_hash = content_hashes.get(base)
        if content_hash is None:
            continue

        entry["content_sha256"] = content_hash
        previous = previous_files.get(name, {})
        if previous.get("content_sha256") == content_hash and previous.get("content_changed_on"):
            entry["content_changed_on"] = previous["content_changed_on"]
        else:
            entry["content_changed_on"] = constants.MTGJSON_BUILD_DATE

    # Get git commit hash
    git_commit = ""
    try:
        result = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
        if result.returncode == 0:
            git_commit = result.stdout.strip()
    except Exception:
        pass

    # Get version from config (if available)
    version = ""
    with contextlib.suppress(Exception):
        version = MtgjsonConfig().mtgjson_version

    manifest = {
        "meta": {
            "version": version,
            "date": constants.MTGJSON_BUILD_DATE,
            "git_commit": git_commit,
            "generated_at": datetime.datetime.now(datetime.UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "total_files": len(files),
            "total_size_bytes": total_size,
        },
        "record_counts": assembly_results,
        "files": files,
    }

    manifest_path = directory / "BuildManifest.json"
    manifest_path.write_text(
        json.dumps(manifest, indent=2, sort_keys=False),
        encoding="utf-8",
    )
    LOGGER.info(f"BuildManifest.json written: {len(files)} files, {total_size:,} bytes total")


def get_str_or_none(value: Any) -> str | None:
    """
    Given a value, get its string representation
    or None object
    :param value: Input value
    :return String value of input or None
    """
    if not value:
        return None

    return str(value)


def send_push_notification(message: str) -> bool:
    """
    Send a push notification to project maintainers.
    These alerts can be disabled by removing the Pushover
    category from the properties file.
    :param message: Message to send
    :return If the message send successfully to everyone
    """
    if not MtgjsonConfig().has_section("Pushover"):
        LOGGER.warning("Pushover section not established. Skipping alerts.")
        return False

    pushover_app_token = MtgjsonConfig().get("Pushover", "app_token")
    pushover_app_users = list(filter(None, MtgjsonConfig().get("Pushover", "user_tokens").split(",")))

    if not (pushover_app_token and pushover_app_token):
        LOGGER.warning("Pushover keys values missing. Skipping alerts")
        return False

    all_succeeded = True
    for user in pushover_app_users:
        response = requests.post(
            "https://api.pushover.net/1/messages.json",
            data={
                "token": pushover_app_token,
                "user": user,
                "title": f"MTGJSON {MtgjsonConfig().mtgjson_version}",
                "message": message,
            },
            timeout=60,
        )
        if not response.ok:
            LOGGER.warning(f"Error sending Pushover notification: {response.text}")
            all_succeeded = False

    return all_succeeded


def get_all_entities_from_content(
    all_printings_content: dict[str, Any], include_sealed_product: bool = False
) -> list[dict[str, Any]]:
    """
    Convert the content of AllPrintings into a list of entity objects (mostly cards, can include sealedProduct)
    :param all_printings_content: Content of AllPrintings
    :param include_sealed_product: Should sealedProduct be included in results
    :return List of cards
    """
    entities_with_set_code = []
    for value in all_printings_content.values():
        for entity in (
            value.get("cards", [])
            + value.get("tokens", [])
            + (value.get("sealedProduct", []) if include_sealed_product else [])
        ):
            entities_with_set_code.append(entity)  # noqa: PERF402
    return entities_with_set_code


def get_all_entities(
    all_printings_path: pathlib.Path, include_sealed_product: bool = False
) -> Iterator[dict[str, Any]]:
    """
    Grab every card, token, and possible sealedProduct object from an AllPrintings file for future iteration
    :param all_printings_path: AllPrintings.json to refer when building
    :param include_sealed_product: Should sealedProduct be included in results
    :return Iterator for all card and token objects
    """
    all_printings_path = all_printings_path.expanduser()
    if not all_printings_path.exists():
        LOGGER.error(f"File {all_printings_path} does not exist, cannot iterate")
        return

    with all_printings_path.open(encoding="utf-8") as f:
        file_contents = json.load(f).get("data", {})

    yield from get_all_entities_from_content(file_contents, include_sealed_product)


def generate_entity_mapping(
    all_printings_path: pathlib.Path,
    left_side_components: tuple[str, ...],
    right_side_components: tuple[str, ...],
    include_sealed_product: bool = False,
) -> dict[str, set[Any]]:
    """
    Construct a mapping from one component of the card to another.
    The components are nested ops to get to the final value.
    :param all_printings_path: AllPrintings file to load card data from
    :param left_side_components: Inner left hand side components ([foo, bar] => card[foo][bar])
    :param right_side_components: Inner right hand side components ([foo, bar] => card[foo][bar])
    :param include_sealed_product: Should sealedProduct be included in entities
    :return Dict mapping from left components => right components
    """
    dump_map: dict[str, set[Any]] = collections.defaultdict(set)

    for entity in get_all_entities(all_printings_path, include_sealed_product):
        try:
            key = entity
            for inside_component in left_side_components:
                key = key[inside_component]

            value = entity
            for inside_component in right_side_components:
                value = value[inside_component]

            if isinstance(value, (set, list)):
                for entry in value:
                    dump_map[str(key)].add(entry)
            else:
                dump_map[str(key)].add(value)
        except KeyError:
            pass

    return dump_map


def load_local_set_data() -> dict[str, dict[str, Any]]:
    """
    Loads the local set data
    """
    with constants.RESOURCE_PATH.joinpath("additional_sets.json").open(encoding="utf-8") as f:
        data: dict[str, dict[str, Any]] = json.load(f)
    return data


def recursive_sort(unsorted_dict: dict[str, Any]) -> dict[str, Any]:
    """
    Recursively sort a dictionary's inner keys and values, as necessary
    """
    return {
        key: recursive_sort(value) if isinstance(value, dict) else value for key, value in sorted(unsorted_dict.items())
    }


def deep_sort_keys(obj: Any) -> Any:
    """
    Recursively sort dictionary keys, including within lists.
    """
    if isinstance(obj, dict):
        return {key: deep_sort_keys(value) for key, value in sorted(obj.items())}
    if isinstance(obj, list):
        return [deep_sort_keys(item) for item in obj]
    return obj


@lru_cache(maxsize=1)
def _fetch_scryfall_sets() -> pl.LazyFrame:
    """Fetch and cache the Scryfall sets list (one HTTP request per build)."""
    response = requests.get(
        "https://api.scryfall.com/sets",
        headers={"User-Agent": "MTGJSON/5.0 (https://mtgjson.com)"},
        timeout=30,
    )
    response.raise_for_status()
    data = response.json()

    return (
        pl.DataFrame(data["data"])
        .filter(
            ~pl.col("set_type").is_in(["memorabilia", "promo", "alchemy"]) & ~pl.col("name").str.contains("Art Series")
        )
        .lazy()
    )


def get_expanded_set_codes(
    set_codes: str | list[str] | None = None,
) -> list[str]:
    """
    Expand set codes to include all sets with matching release dates
    in order to selectively build Decks and other potentially cross-set products
    Returns:
        List of uppercase set codes (original + expanded by release date).
        Requested codes are always kept, even when Scryfall does not list them
        or _fetch_scryfall_sets() filters out their set type; that filter only
        limits which sets expansion adds.
    """
    sets_lf = _fetch_scryfall_sets().with_columns(
        pl.col("code").str.to_uppercase(),
        pl.col("parent_set_code").str.to_uppercase(),
    )

    # return all sets if None
    if set_codes is None:
        return sets_lf.select("code").collect().to_series().to_list()

    # Normalize to a list of uppercase codes, keeping request order
    raw_codes: list[str] = [set_codes] if isinstance(set_codes, str) else set_codes
    codes_list = list(dict.fromkeys(code.upper() for code in raw_codes))

    # Get release dates for requested sets
    release_dates = (
        sets_lf.filter(pl.col("code").is_in(codes_list)).select("released_at").unique().collect().to_series()
    )

    # Add child sets released with a requested set, plus each requested set's
    # T{code} token set (some, like TMH1, came out on a different day)
    expanded = (
        sets_lf.filter(
            (pl.col("released_at").is_in(release_dates) & pl.col("parent_set_code").is_in(codes_list))
            | pl.col("code").is_in([f"T{code}" for code in codes_list])
        )
        .select("code")
        .collect()
        .to_series()
        .to_list()
    )
    return codes_list + [code for code in expanded if code not in codes_list]
