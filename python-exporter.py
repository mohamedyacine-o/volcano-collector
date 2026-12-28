#!/usr/bin/env python3
import argparse
import json
import re
import sys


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


def load_lookup_map(res_path: str) -> dict[tuple[str, str], object]:
    lookup_map: dict[tuple[str, str], object] = {}
    if not res_path:
        return lookup_map
    try:
        with open(res_path, "r", encoding="utf-8", errors="replace") as rf:
            for line in rf:
                line = line.strip()
                if not line:
                    continue
                try:
                    row = json.loads(line)
                    lookup_map[(row["table"], str(row["id"]))] = row.get("val")
                except Exception:
                    continue
    except FileNotFoundError:
        pass
    return lookup_map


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
    needed: set[tuple[str, str]] = set()

    with open(raw_path, "r", encoding="utf-8", errors="replace") as f:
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
                if mapped:
                    needed.add((mapped, sid))
                else:
                    prefix = k[: -len("_string_id")]
                    for cand in (f"{src_table}_{prefix}", prefix):
                        if re.fullmatch(r"[a-z0-9_]+", cand):
                            needed.add((cand, sid))

    with open(out_path, "w", encoding="utf-8") as out:
        for tbl, sid in sorted(needed):
            out.write(f"{tbl}\t{sid}\n")
    return 0


def merge_ndjson(raw_path: str, map_path: str, res_path: str, out_path: str) -> int:
    field_map = load_field_map(map_path)
    lookup_map = load_lookup_map(res_path)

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
                    val = None
                    mapped = field_map.get((src_table, k))
                    if mapped and (mapped, sid) in lookup_map:
                        val = lookup_map[(mapped, sid)]
                    else:
                        for cand in (f"{src_table}_{prefix}", prefix):
                            if (cand, sid) in lookup_map:
                                val = lookup_map[(cand, sid)]
                                break

                    if val is None:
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
    parser = argparse.ArgumentParser(description="Enrich Volcano NDJSON artifacts from string_lookups.")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_ext = sub.add_parser("extract-pairs", help="Extract distinct (lookup_table, id) pairs.")
    p_ext.add_argument("--raw", required=True)
    p_ext.add_argument("--map", default="")
    p_ext.add_argument("--out", required=True)

    p_mrg = sub.add_parser("merge", help="Merge resolved lookup values into NDJSON.")
    p_mrg.add_argument("--raw", required=True)
    p_mrg.add_argument("--map", default="")
    p_mrg.add_argument("--resolved", required=True)
    p_mrg.add_argument("--out", required=True)

    args = parser.parse_args()
    if args.cmd == "extract-pairs":
        return extract_pairs(args.raw, args.map, args.out)
    if args.cmd == "merge":
        return merge_ndjson(args.raw, args.map, args.resolved, args.out)
    return 1


if __name__ == "__main__":
    sys.exit(main())
