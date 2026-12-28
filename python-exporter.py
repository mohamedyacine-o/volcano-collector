#!/usr/bin/env python3
from __future__ import annotations

import argparse
from collections import OrderedDict
import json
import re
import sys


class BoundedLookupCache:
    def __init__(self, max_items: int = 250000) -> None:
        self.max_items = max(1000, max_items)
        self._data: OrderedDict[tuple[str, str], object] = OrderedDict()

    def get(self, key: tuple[str, str]) -> tuple[bool, object]:
        if key not in self._data:
            return False, None
        self._data.move_to_end(key)
        return True, self._data[key]

    def put(self, key: tuple[str, str], value: object) -> None:
        if key in self._data:
            self._data.move_to_end(key)
            self._data[key] = value
        else:
            self._data[key] = value
            if len(self._data) > self.max_items:
                self._data.popitem(last=False)


def load_field_map(map_path: str) -> dict[tuple[str, str], str]:
    field_map: dict[tuple[str, str], str] = {}
    if not map_path:
        return field_map
    try:
        with open(map_path, "r", encoding="utf-8", errors="replace") as mf:
            for line in mf:
                parts = line.rstrip("\r\n").split("\t")
                if len(parts) == 3:
                    field_map[(parts[0].strip().lower(), parts[1].strip())] = parts[2].strip()
    except FileNotFoundError:
        pass
    return field_map


def format_multiline_as_object(text: str) -> dict[str, str]:
    lines = [ln for ln in text.splitlines() if ln.strip() != ""]
    obj: dict[str, str] = {}
    for idx, ln in enumerate(lines, start=1):
        if "=" in ln:
            k, v = ln.split("=", 1)
            key = re.sub(r"[^A-Za-z0-9_]+", "_", k.strip()).strip("_") or f"line_{idx}"
            obj[key] = v.strip()
        elif ":" in ln and not re.match(r"^[A-Za-z]:\\", ln):
            k, v = ln.split(":", 1)
            key = re.sub(r"[^A-Za-z0-9_]+", "_", k.strip()).strip("_") or f"line_{idx}"
            obj[key] = v.strip()
        else:
            obj[f"line_{idx}"] = ln
    return obj


def extract_pairs(raw_path: str, map_path: str, out_path: str) -> int:
    field_map = load_field_map(map_path)
    seen_local: set[tuple[str, str]] = set()

    with open(raw_path, "r", encoding="utf-8", errors="replace") as f, open(
        out_path, "w", encoding="utf-8"
    ) as out:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
            except Exception:
                continue

            src_table = (obj.get("source_table") or "").strip().lower()
            artifact = obj.get("artifact")
            if not src_table or not isinstance(artifact, dict):
                continue

            for k, v in artifact.items():
                if not k.endswith("_string_id") or v is None or v == "":
                    continue
                sid = str(v).strip()
                if not re.fullmatch(r"[0-9]+", sid):
                    continue

                mapped = field_map.get((src_table, k))
                targets = (
                    [mapped]
                    if mapped
                    else [
                        c
                        for c in (
                            f"{src_table}_{k[:-len('_string_id')]}",
                            k[: -len("_string_id")],
                        )
                        if re.fullmatch(r"[a-z0-9_]+", c)
                    ]
                )
                for tbl in targets:
                    pair = (tbl, sid)
                    if pair not in seen_local:
                        seen_local.add(pair)
                        out.write(f"{tbl}\t{sid}\n")
                        if len(seen_local) > 500000:
                            seen_local.clear()
    return 0


def index_resolved_file(res_path: str) -> dict[str, dict[str, int]]:
    """Build byte-offset ranges per lookup table so merge can stream with bounded RAM."""
    offsets: dict[str, list[int]] = {}
    if not res_path:
        return {}
    try:
        with open(res_path, "rb") as rf:
            pos = 0
            while True:
                line = rf.readline()
                if not line:
                    break
                start = pos
                pos = rf.tell()
                stripped = line.strip()
                if not stripped:
                    continue
                try:
                    row = json.loads(stripped.decode("utf-8", errors="replace"))
                    tbl = row.get("table")
                    if tbl:
                        if tbl not in offsets:
                            offsets[tbl] = [start, pos]
                        else:
                            offsets[tbl][1] = pos
                except Exception:
                    continue
    except FileNotFoundError:
        return {}
    return {k: {"start": v[0], "end": v[1]} for k, v in offsets.items()}


def load_table_slice_into_cache(
    res_path: str,
    tbl: str,
    span: dict[str, int] | None,
    cache: BoundedLookupCache,
) -> None:
    if not span:
        return
    with open(res_path, "rb") as rf:
        rf.seek(span["start"])
        while rf.tell() <= span["end"]:
            line = rf.readline()
            if not line:
                break
            stripped = line.strip()
            if not stripped:
                continue
            try:
                row = json.loads(stripped.decode("utf-8", errors="replace"))
                if row.get("table") == tbl:
                    cache.put((tbl, str(row["id"])), row.get("val"))
            except Exception:
                continue
            if rf.tell() >= span["end"]:
                break


def merge_ndjson(
    raw_path: str,
    map_path: str,
    res_path: str,
    out_path: str,
    cache_max: int,
) -> int:
    field_map = load_field_map(map_path)
    cache = BoundedLookupCache(max_items=cache_max)

    direct_map: dict[tuple[str, str], object] = {}
    use_direct = True
    try:
        with open(res_path, "r", encoding="utf-8", errors="replace") as rf:
            for idx, line in enumerate(rf):
                if idx >= cache_max:
                    use_direct = False
                    break
                line = line.strip()
                if not line:
                    continue
                try:
                    row = json.loads(line)
                    direct_map[(row["table"], str(row["id"]))] = row.get("val")
                except Exception:
                    continue
    except FileNotFoundError:
        pass

    spans = {} if use_direct else index_resolved_file(res_path)

    with open(raw_path, "r", encoding="utf-8", errors="replace") as src, open(
        out_path, "w", encoding="utf-8"
    ) as dst:
        for line in src:
            raw_line = line.rstrip("\r\n")
            if not raw_line:
                continue
            try:
                obj = json.loads(raw_line)
            except Exception:
                dst.write(raw_line + "\n")
                continue

            src_table = (obj.get("source_table") or "").strip().lower()
            artifact = obj.get("artifact")
            if src_table and isinstance(artifact, dict):
                additions = {}
                for k, v in list(artifact.items()):
                    if not k.endswith("_string_id") or v is None or v == "":
                        continue
                    sid = str(v).strip()
                    if not re.fullmatch(r"[0-9]+", sid):
                        continue

                    prefix = k[: -len("_string_id")]
                    mapped = field_map.get((src_table, k))
                    candidates = [mapped] if mapped else [f"{src_table}_{prefix}", prefix]

                    val = None
                    matched_tbl = None
                    for cand in candidates:
                        if not cand:
                            continue
                        if use_direct:
                            if (cand, sid) in direct_map:
                                val = direct_map[(cand, sid)]
                                matched_tbl = cand
                                break
                        else:
                            hit, cached_val = cache.get((cand, sid))
                            if hit:
                                val = cached_val
                                matched_tbl = cand
                                break
                            if cand in spans:
                                load_table_slice_into_cache(res_path, cand, spans[cand], cache)
                                hit, cached_val = cache.get((cand, sid))
                                if hit:
                                    val = cached_val
                                    matched_tbl = cand
                                    break

                    if matched_tbl is None or val is None:
                        continue

                    if isinstance(val, (dict, list)):
                        additions[prefix] = val
                    else:
                        text = str(val)
                        if "\n" in text or "\r" in text:
                            additions[prefix] = format_multiline_as_object(text)
                        else:
                            additions[prefix] = text

                artifact.update(additions)

            dst.write(json.dumps(obj, ensure_ascii=False, separators=(",", ":")) + "\n")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Streaming enricher for Volcano NDJSON artifacts.")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_ext = sub.add_parser("extract-pairs", help="Extract (lookup_table, id) pairs.")
    p_ext.add_argument("--raw", required=True)
    p_ext.add_argument("--map", default="")
    p_ext.add_argument("--out", required=True)

    p_mrg = sub.add_parser("merge", help="Stream-merge resolved lookup values into NDJSON.")
    p_mrg.add_argument("--raw", required=True)
    p_mrg.add_argument("--map", default="")
    p_mrg.add_argument("--resolved", required=True)
    p_mrg.add_argument("--out", required=True)
    p_mrg.add_argument("--cache-max", type=int, default=250000)

    args = parser.parse_args()
    if args.cmd == "extract-pairs":
        return extract_pairs(args.raw, args.map, args.out)
    if args.cmd == "merge":
        return merge_ndjson(args.raw, args.map, args.resolved, args.out, args.cache_max)
    return 1


if __name__ == "__main__":
    sys.exit(main())
