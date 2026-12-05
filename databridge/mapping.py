"""Schema mapping for DataBridge.

Two engines produce the same plan format:

* Grok mode (XAI_API_KEY set): one chat-completions call reads both schemas
  (plus sample values) and proposes the mapping. This is the whole point of
  DataBridge: schema reasoning is exactly what an LLM is good at, and it
  happens once per migration for a few cents.
* Rule mode (no key, or the Grok call fails): name similarity + type
  compatibility + sample-driven transform inference. Fully offline, so the
  demo and tests run anywhere.

Either way, the plan carries a cost estimate so users can see what the AI
mapping would cost at Grok's published rates.
"""

from __future__ import annotations

import difflib
import json
import os
import re
import urllib.error
import urllib.request

# Published xAI API rates, USD per 1M tokens (input / output).
GROK_RATES = {
    "grok-build-0.1": {"input": 1.00, "output": 2.00},
    "grok-4.6": {"input": 2.00, "output": 6.00},
}
DEFAULT_MODEL = "grok-build-0.1"
DEFAULT_BASE_URL = "https://api.x.ai/v1"


# -- name / type scoring --------------------------------------------------------


def _normalize(name: str) -> str:
    return re.sub(r"[^a-z0-9]", "", name.lower())


def _tokens(name: str) -> set[str]:
    return {t for t in re.split(r"[^a-z0-9]+", name.lower()) if t}


def name_score(a: str, b: str) -> float:
    """0..1 similarity between two column/table names."""
    if _normalize(a) == _normalize(b):
        return 1.0
    ta, tb = _tokens(a), _tokens(b)
    if ta and tb and (ta <= tb or tb <= ta):
        return 0.9  # e.g. user_age -> age, unit_price -> price
    ratio = difflib.SequenceMatcher(None, _normalize(a), _normalize(b)).ratio()
    overlap = len(ta & tb) / max(len(ta | tb), 1)
    return max(ratio, overlap)


_TYPE_COMPAT = {
    ("text", "int"): 0.75, ("text", "float"): 0.75, ("text", "date"): 0.75,
    ("text", "datetime"): 0.75, ("text", "bool"): 0.7,
    ("int", "float"): 0.9, ("int", "text"): 0.85, ("float", "text"): 0.85,
    ("int", "bool"): 0.6, ("date", "datetime"): 0.9, ("datetime", "date"): 0.85,
    ("date", "text"): 0.8, ("datetime", "text"): 0.8, ("bool", "text"): 0.7,
}


def type_score(src_family: str, tgt_family: str) -> float:
    if src_family == tgt_family:
        return 1.0
    return _TYPE_COMPAT.get((src_family, tgt_family), 0.2)


# -- transform inference ----------------------------------------------------------

_DATE_HINT = re.compile(r"\d{4}[-/.]\d{1,2}[-/.]\d{1,2}|\d{1,2}[-/.]\d{1,2}[-/.]\d{4}|\d{1,2}\s+[A-Za-z]{3,9}\s+\d{4}|[A-Za-z]{3,9}\s+\d{1,2},?\s+\d{4}")
_NUMBER_HINT = re.compile(r"^-?\$?[\d,]+(\.\d+)?$")
_BOOL_WORDS = {"true", "false", "yes", "no", "y", "n", "t", "f", "1", "0"}


def infer_transforms(src_col: dict, tgt_col: dict) -> list[str]:
    """Pick transforms from the source samples and the target type."""
    samples = [s for s in src_col.get("samples", []) if s is not None]
    str_samples = [s for s in samples if isinstance(s, str)]
    transforms: list[str] = []

    if any(s != s.strip() for s in str_samples):
        transforms.append("trim")
    if any(s.strip() == "" for s in str_samples):
        transforms.append("null_if_empty")

    tgt_family = tgt_col["family"]
    tgt_name = tgt_col["name"].lower()

    if tgt_family == "int" and src_col["family"] == "text":
        transforms.append("to_int")
    elif tgt_family == "float" and src_col["family"] in ("text", "int"):
        transforms.append("to_float")
    elif tgt_family == "bool" and src_col["family"] == "text":
        transforms.append("to_bool")
    elif tgt_family == "date" and src_col["family"] == "text":
        transforms.append("parse_date")
    elif tgt_family == "datetime" and src_col["family"] == "text":
        transforms.append("parse_datetime")

    # Case normalization for emails and status-like fields.
    if str_samples and ("mail" in tgt_name or tgt_name in ("status", "state")):
        if any(s != s.lower() for s in str_samples):
            transforms.append("lower")

    return transforms


# -- rule-based plan ---------------------------------------------------------------


def _match_tables(src_tables: list[dict], tgt_tables: list[dict]) -> list[tuple[dict, dict]]:
    pairs, used = [], set()
    scored = []
    for s in src_tables:
        for t in tgt_tables:
            scored.append((name_score(s["name"], t["name"]), s["name"], t["name"]))
    scored.sort(reverse=True)
    src_by_name = {t["name"]: t for t in src_tables}
    tgt_by_name = {t["name"]: t for t in tgt_tables}
    matched_src = set()
    for score, s_name, t_name in scored:
        if score < 0.5 or s_name in matched_src or t_name in used:
            continue
        pairs.append((src_by_name[s_name], tgt_by_name[t_name]))
        matched_src.add(s_name)
        used.add(t_name)
    return pairs


def _match_columns(src_table: dict, tgt_table: dict) -> list[dict]:
    scored = []
    for s in src_table["columns"]:
        for t in tgt_table["columns"]:
            score = 0.65 * name_score(s["name"], t["name"]) + 0.35 * type_score(
                s["family"], t["family"]
            )
            scored.append((score, s["name"], t["name"]))
    scored.sort(reverse=True)

    src_by_name = {c["name"]: c for c in src_table["columns"]}
    tgt_by_name = {c["name"]: c for c in tgt_table["columns"]}
    used_src, used_tgt, mappings = set(), set(), []
    for score, s_name, t_name in scored:
        if score < 0.45 or s_name in used_src or t_name in used_tgt:
            continue
        s, t = src_by_name[s_name], tgt_by_name[t_name]
        mappings.append(
            {
                "source": s_name,
                "target": t_name,
                "target_type": t["declared_type"],
                "transforms": infer_transforms(s, t),
                "confidence": round(score, 2),
            }
        )
        used_src.add(s_name)
        used_tgt.add(t_name)
    # Keep target column order for readability.
    order = {c["name"]: i for i, c in enumerate(tgt_table["columns"])}
    mappings.sort(key=lambda m: order[m["target"]])
    return mappings


def build_plan_rules(src_profile: dict, tgt_profile: dict) -> dict:
    tables = []
    for src_table, tgt_table in _match_tables(src_profile["tables"], tgt_profile["tables"]):
        mappings = _match_columns(src_table, tgt_table)
        mapped_src = {m["source"] for m in mappings}
        mapped_tgt = {m["target"] for m in mappings}
        tables.append(
            {
                "source_table": src_table["name"],
                "target_table": tgt_table["name"],
                "target_columns": [
                    {
                        "name": c["name"],
                        "type": c["declared_type"],
                        "nullable": c["nullable"],
                        "pk": c["pk"],
                    }
                    for c in tgt_table["columns"]
                ],
                "columns": mappings,
                "unmapped_source": [c["name"] for c in src_table["columns"] if c["name"] not in mapped_src],
                "unmapped_target": [c["name"] for c in tgt_table["columns"] if c["name"] not in mapped_tgt],
            }
        )
    return _plan_envelope(src_profile, tgt_profile, tables, mode="rules")


def _plan_envelope(src_profile, tgt_profile, tables, mode, grok_usage=None) -> dict:
    plan = {
        "version": 1,
        "created_by": "databridge 0.1.0",
        "mode": mode,
        "source": {"connection": src_profile["connection"], "dialect": src_profile["dialect"]},
        "target": {"connection": tgt_profile["connection"], "dialect": tgt_profile["dialect"]},
        "tables": tables,
    }
    plan["cost_estimate"] = estimate_cost(src_profile, tgt_profile, plan, grok_usage)
    return plan


# -- Grok-powered plan ---------------------------------------------------------------


def _schema_brief(profile: dict) -> str:
    lines = []
    for table in profile["tables"]:
        lines.append(f"Table {table['name']} ({table['row_count']} rows):")
        for col in table["columns"]:
            samples = ", ".join(repr(s) for s in col.get("samples", [])[:4])
            lines.append(
                f"  - {col['name']} {col['declared_type']}"
                f"{' PK' if col['pk'] else ''} nulls={col['null_count']} samples=[{samples}]"
            )
    return "\n".join(lines)


def build_grok_prompt(src_profile: dict, tgt_profile: dict) -> str:
    return (
        "You are a database migration planner. Given a source schema and a target "
        "schema, produce a field-mapping plan as JSON only (no prose, no markdown).\n\n"
        "Rules:\n"
        "- Match tables and columns by meaning, not just spelling.\n"
        "- For each mapped column choose transforms from this fixed list only: "
        "trim, lower, upper, null_if_empty, to_int, to_float, to_bool, parse_date, parse_datetime.\n"
        "- Infer transforms from the sample values (messy dates, string numbers, mixed-case emails).\n"
        "- Leave a column unmapped rather than guessing a bad match.\n\n"
        "Output JSON shape:\n"
        '{"tables": [{"source_table": "...", "target_table": "...", '
        '"columns": [{"source": "...", "target": "...", "transforms": ["..."]}], '
        '"unmapped_source": ["..."], "unmapped_target": ["..."]}]}\n\n'
        f"SOURCE SCHEMA ({src_profile['dialect']}):\n{_schema_brief(src_profile)}\n\n"
        f"TARGET SCHEMA ({tgt_profile['dialect']}):\n{_schema_brief(tgt_profile)}\n"
    )


def build_plan_grok(src_profile: dict, tgt_profile: dict) -> dict:
    """Ask Grok for the mapping. Raises on any failure; caller falls back."""
    api_key = os.environ.get("XAI_API_KEY")
    if not api_key:
        raise RuntimeError("XAI_API_KEY is not set")
    base_url = os.environ.get("XAI_BASE_URL", DEFAULT_BASE_URL).rstrip("/")
    model = os.environ.get("DATABRIDGE_MODEL", DEFAULT_MODEL)
    prompt = build_grok_prompt(src_profile, tgt_profile)

    payload = json.dumps(
        {
            "model": model,
            "temperature": 0,
            "messages": [
                {"role": "system", "content": "You output JSON only."},
                {"role": "user", "content": prompt},
            ],
        }
    ).encode()
    req = urllib.request.Request(
        f"{base_url}/chat/completions",
        data=payload,
        headers={"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=120) as resp:
        data = json.loads(resp.read().decode())

    content = data["choices"][0]["message"]["content"].strip()
    if content.startswith("```"):
        content = re.sub(r"^```(?:json)?\s*|\s*```$", "", content)
    try:
        raw = json.loads(content)
    except json.JSONDecodeError:
        # Tolerate prose around the JSON object rather than failing the run.
        start, end = content.find("{"), content.rfind("}")
        if start < 0 or end <= start:
            raise
        raw = json.loads(content[start : end + 1])

    src_by_name = {t["name"]: t for t in src_profile["tables"]}
    tgt_by_name = {t["name"]: t for t in tgt_profile["tables"]}
    tables = []
    for entry in raw.get("tables", []):
        # Never trust model output blindly: drop tables/columns that do not
        # exist in the real profiles instead of crashing or planning fiction.
        src_table = src_by_name.get(entry.get("source_table"))
        tgt_table = tgt_by_name.get(entry.get("target_table"))
        if src_table is None or tgt_table is None:
            continue
        src_cols = {c["name"] for c in src_table["columns"]}
        tgt_cols = {c["name"]: c for c in tgt_table["columns"]}
        columns, seen_src, seen_tgt = [], set(), set()
        for m in entry.get("columns", []):
            source, target = m.get("source"), m.get("target")
            if source not in src_cols or target not in tgt_cols:
                continue
            if source in seen_src or target in seen_tgt:
                continue
            seen_src.add(source)
            seen_tgt.add(target)
            columns.append(
                {
                    "source": source,
                    "target": target,
                    "target_type": tgt_cols[target]["declared_type"],
                    "transforms": [t for t in m.get("transforms", []) if t in KNOWN_TRANSFORMS],
                    "confidence": None,
                }
            )
        if not columns:
            continue
        tables.append(
            {
                "source_table": src_table["name"],
                "target_table": tgt_table["name"],
                "target_columns": [
                    {
                        "name": c["name"],
                        "type": c["declared_type"],
                        "nullable": c["nullable"],
                        "pk": c["pk"],
                    }
                    for c in tgt_table["columns"]
                ],
                "columns": columns,
                # Recomputed from the profiles, not copied from model output.
                "unmapped_source": [c["name"] for c in src_table["columns"] if c["name"] not in seen_src],
                "unmapped_target": [c["name"] for c in tgt_table["columns"] if c["name"] not in seen_tgt],
            }
        )
    if not tables:
        raise RuntimeError("Grok returned no usable table mappings")
    usage = data.get("usage")
    grok_usage = None
    if usage:
        grok_usage = {
            "model": model,
            "input_tokens": usage.get("prompt_tokens"),
            "output_tokens": usage.get("completion_tokens"),
        }
    return _plan_envelope(src_profile, tgt_profile, tables, mode="grok", grok_usage=grok_usage)


KNOWN_TRANSFORMS = {
    "trim", "lower", "upper", "null_if_empty",
    "to_int", "to_float", "to_bool", "parse_date", "parse_datetime",
}


# -- cost estimation -----------------------------------------------------------------


def _estimate_tokens(text: str) -> int:
    # Rough but honest heuristic: ~4 chars per token for English/JSON text.
    return max(1, (len(text) + 3) // 4)


def estimate_cost(src_profile, tgt_profile, plan, grok_usage=None) -> dict:
    """What the one-time AI mapping call costs (or would cost) at Grok rates."""
    prompt = build_grok_prompt(src_profile, tgt_profile)
    plan_text = json.dumps(plan.get("tables", []))
    if grok_usage and grok_usage.get("input_tokens"):
        in_tokens = grok_usage["input_tokens"]
        out_tokens = grok_usage["output_tokens"] or _estimate_tokens(plan_text)
        basis = "actual API usage"
    else:
        in_tokens = _estimate_tokens(prompt)
        out_tokens = _estimate_tokens(plan_text)
        basis = "estimated (~4 chars/token)"
    models = {}
    for model, rates in GROK_RATES.items():
        cost = in_tokens / 1e6 * rates["input"] + out_tokens / 1e6 * rates["output"]
        models[model] = {"usd": round(cost, 6)}
    return {
        "basis": basis,
        "input_tokens": in_tokens,
        "output_tokens": out_tokens,
        "models": models,
        "note": "One-time cost per migration plan. Data transfer itself runs locally and costs $0.",
    }


def format_cost_lines(plan: dict) -> list[str]:
    est = plan["cost_estimate"]
    lines = [
        f"AI mapping cost estimate ({est['basis']}): "
        f"~{est['input_tokens']:,} input + ~{est['output_tokens']:,} output tokens"
    ]
    for model, info in est["models"].items():
        lines.append(f"  {model:<16} ${info['usd']:.4f}  (one-time)")
    lines.append("  Data transfer: local, $0. No per-row metering.")
    if plan["mode"] == "rules":
        lines.append("  Actual AI spend this run: $0 (rule-based mode; set XAI_API_KEY for Grok mapping).")
    return lines
