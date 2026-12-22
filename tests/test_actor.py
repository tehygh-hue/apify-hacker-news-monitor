"""Local end-to-end tests for the Hacker News Monitor Actor.

Runs the real Actor (`python -m src`) against the live public Hacker News APIs
(official Firebase API + Algolia HN Search API) using the Apify SDK's local
storage, and checks the datasets it produces.

Usage (from the actor folder):
    python3 tests/test_actor.py

Outputs:
    test_results/test_report.json   – pass/fail + measured numbers
    test_results/sample_output.json – real normalized records (feeds + search)
    test_results/<scenario>/        – raw local Apify storage per scenario
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

ACTOR_DIR = Path(__file__).resolve().parent.parent
RESULTS_DIR = ACTOR_DIR / "test_results"

SCHEMA = json.loads((ACTOR_DIR / ".actor" / "output_schema.json").read_text())
SCHEMA_FIELDS = set(SCHEMA["fields"].keys())

FEED_SOURCES = ["top", "new", "best", "ask", "show", "job"]
ALL_SOURCES = FEED_SOURCES + ["search"]
STRING_FIELDS = SCHEMA_FIELDS - {
    "item_id",
    "points",
    "num_comments",
    "created_ts",
    "story_id",
    "parent_id",
    "rank",
    "comments",
    "tags",
}
INT_FIELDS = {"item_id", "points", "num_comments", "created_ts"}
NULLABLE_INT_FIELDS = {"story_id", "parent_id", "rank"}
COMMENT_KEYS = {"id", "author", "text", "created_at", "created_ts", "hn_url"}


def prepare_scenario(name: str, input_data: dict) -> Path:
    scenario_dir = RESULTS_DIR / name
    if scenario_dir.exists():
        shutil.rmtree(scenario_dir)
    kv = scenario_dir / "key_value_stores" / "default"
    kv.mkdir(parents=True)
    (kv / "INPUT.json").write_text(json.dumps(input_data, ensure_ascii=False, indent=2))
    return scenario_dir


def run_actor(scenario_dir: Path) -> tuple[int, str, float]:
    env = dict(os.environ)
    env["APIFY_LOCAL_STORAGE_DIR"] = str(scenario_dir)
    env["APIFY_LOG_LEVEL"] = "INFO"
    t0 = time.time()
    proc = subprocess.run(
        [sys.executable, "-m", "src"],
        cwd=str(ACTOR_DIR),
        env=env,
        capture_output=True,
        text=True,
        timeout=300,
    )
    return proc.returncode, (proc.stdout or "") + (proc.stderr or ""), time.time() - t0


def read_items(scenario_dir: Path) -> list[dict]:
    ds = scenario_dir / "datasets" / "default"
    if not ds.exists():
        return []
    items = []
    for f in sorted(ds.glob("0*.json")):
        items.append(json.loads(f.read_text()))
    return items


def read_kv(scenario_dir: Path, key: str, store: str = "default"):
    for name in (key + ".json", key):
        p = scenario_dir / "key_value_stores" / store / name
        if p.exists():
            return json.loads(p.read_text())
    return None


def search_blob(it: dict) -> str:
    return " ".join(
        str(it.get(k) or "") for k in ("title", "text", "url", "story_title")
    ).lower()


def validate_records(items: list[dict]) -> list[str]:
    problems: list[str] = []
    for idx, it in enumerate(items):
        missing = SCHEMA_FIELDS - set(it.keys())
        extra = set(it.keys()) - SCHEMA_FIELDS
        if missing:
            problems.append(f"item {idx}: missing fields {sorted(missing)}")
        if extra:
            problems.append(f"item {idx}: unexpected fields {sorted(extra)}")
        if not isinstance(it.get("id"), str) or not it.get("id"):
            problems.append(f"item {idx}: bad id")
        if it.get("id") != f"hn:{it.get('item_id')}":
            problems.append(f"item {idx}: id does not follow hn:<item_id>")
        if it.get("source") not in ALL_SOURCES:
            problems.append(f"item {idx}: unknown source {it.get('source')!r}")
        for k in STRING_FIELDS:
            if not isinstance(it.get(k), str):
                problems.append(f"item {idx}: {k} is not a string")
        for k in INT_FIELDS:
            if not isinstance(it.get(k), int):
                problems.append(f"item {idx}: {k} is not an integer")
        for k in NULLABLE_INT_FIELDS:
            v = it.get(k)
            if v is not None and not isinstance(v, int):
                problems.append(f"item {idx}: {k} is not integer/null")
        if not isinstance(it.get("tags"), list):
            problems.append(f"item {idx}: tags is not a list")
        if not isinstance(it.get("comments"), list):
            problems.append(f"item {idx}: comments is not a list")
        for c in it.get("comments") or []:
            if not isinstance(c, dict) or set(c.keys()) != COMMENT_KEYS:
                problems.append(f"item {idx}: malformed comment {c!r}")
                break
        if not (it.get("hn_url") or "").startswith("https://news.ycombinator.com/item?id="):
            problems.append(f"item {idx}: bad hn_url {it.get('hn_url')!r}")
        if not (it.get("url") or "").startswith("http"):
            problems.append(f"item {idx}: bad url {it.get('url')!r}")
        if not it.get("collected_at"):
            problems.append(f"item {idx}: missing collected_at")
    return problems


def summarize_source_counts(items: list[dict]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for it in items:
        counts[it["source"]] = counts.get(it["source"], 0) + 1
    return dict(sorted(counts.items()))


def main() -> int:
    RESULTS_DIR.mkdir(exist_ok=True)
    report: dict = {"run_at_kst": time.strftime("%Y-%m-%d %H:%M:%S"), "actor": "hacker-news-monitor", "scenarios": {}}
    all_ok = True
    last_log = ""

    # ------------------------------------------------------------------ #
    # A. official Firebase feeds in one run (top + best + show)
    # ------------------------------------------------------------------ #
    a_dir = prepare_scenario(
        "scenario_a_feeds",
        {
            "sources": ["top", "best", "show"],
            "lookbackHours": 168,
            "maxItemsPerSource": 10,
            "requestDelaySecs": 0.05,
        },
    )
    rc, log, elapsed = run_actor(a_dir)
    last_log = log
    a_items = read_items(a_dir)
    a_ids = [i["id"] for i in a_items]
    a_summary = read_kv(a_dir, "SUMMARY") or {}
    a_counts = summarize_source_counts(a_items)
    a_per = a_summary.get("per_source") or {}
    a_problems = validate_records(a_items)
    a_ok = (
        rc == 0
        and len(a_items) > 0
        and len(a_ids) == len(set(a_ids))
        and all(s in a_counts for s in ("top", "best", "show"))
        and a_summary.get("sources_ok") == 3
        and a_summary.get("sources_failed") == 0
        and all((a_per.get(s) or {}).get("status") == "ok" for s in ("top", "best", "show"))
        and all(i["rank"] is not None and i["rank"] >= 1 for i in a_items)
        and not a_problems
    )
    report["scenarios"]["A_feeds"] = {
        "pass": bool(a_ok),
        "exit_code": rc,
        "elapsed_secs": round(elapsed, 1),
        "items": len(a_items),
        "unique_ids": len(set(a_ids)),
        "items_by_source": a_counts,
        "summary": a_summary,
        "schema_problems": a_problems[:5],
        "log_tail": log.strip().splitlines()[-3:],
    }
    all_ok &= bool(a_ok)

    # ------------------------------------------------------------------ #
    # B. Algolia HN search: query + minPoints + date window
    # ------------------------------------------------------------------ #
    b_input = {
        "sources": ["search"],
        "searchQueries": ["AI"],
        "searchTags": ["story"],
        "lookbackHours": 168,
        "minPoints": 100,
        "maxItemsPerSource": 25,
        "requestDelaySecs": 0.05,
    }
    b_dir = prepare_scenario("scenario_b_search_points", b_input)
    rc, log, elapsed = run_actor(b_dir)
    last_log = log
    b_items = read_items(b_dir)
    b_summary = read_kv(b_dir, "SUMMARY") or {}
    b_problems = validate_records(b_items)
    b_now = int(time.time())
    b_since = b_now - 168 * 3600 - 60
    b_ok = (
        rc == 0
        and len(b_items) > 0
        and len(b_items) <= 25
        and all(i["source"] == "search" for i in b_items)
        and all(i["type"] == "story" for i in b_items)
        and all(i["points"] >= 100 for i in b_items)
        and all(i["created_ts"] >= b_since for i in b_items)
        and all((i["matched_keyword"] or "").lower() == "ai" for i in b_items)
        and not b_problems
    )
    report["scenarios"]["B_search_points"] = {
        "pass": bool(b_ok),
        "exit_code": rc,
        "elapsed_secs": round(elapsed, 1),
        "items": len(b_items),
        "min_points_seen": min((i["points"] for i in b_items), default=None),
        "sample_titles": [i["title"][:90] for i in b_items[:3]],
        "summary": b_summary,
        "schema_problems": b_problems[:5],
    }
    all_ok &= bool(b_ok)

    # ------------------------------------------------------------------ #
    # C. onlyNew monitor mode: first run delivers, immediate second run = 0
    # ------------------------------------------------------------------ #
    c_input = {
        "sources": ["best"],
        "lookbackHours": 168,
        "maxItemsPerSource": 10,
        "onlyNew": True,
        "requestDelaySecs": 0.05,
    }
    c_dir = prepare_scenario("scenario_c_only_new", c_input)
    rc1, log1, el1 = run_actor(c_dir)
    c_run1 = read_items(c_dir)
    state1 = read_kv(c_dir, "HN_MONITOR_STATE", store="hn-monitor-state") or {}
    first_ds = c_dir / "datasets" / "default"
    moved = c_dir / "run1_dataset"
    if first_ds.exists():
        shutil.move(str(first_ds), str(moved))
    rc2, log2, el2 = run_actor(c_dir)
    last_log = log2
    c_run2 = read_items(c_dir)
    state2 = read_kv(c_dir, "HN_MONITOR_STATE", store="hn-monitor-state") or {}
    c_summary2 = read_kv(c_dir, "SUMMARY") or {}
    c_ok = (
        rc1 == 0
        and rc2 == 0
        and len(c_run1) > 0
        and len(state1.get("seen_ids", [])) == len(c_run1)
        and len(c_run2) == 0
        and (c_summary2.get("already_seen") or 0) >= len(c_run1)
    )
    report["scenarios"]["C_only_new_monitor"] = {
        "pass": bool(c_ok),
        "exit_code_run1": rc1,
        "exit_code_run2": rc2,
        "run1_items": len(c_run1),
        "run2_items_after_rerun": len(c_run2),
        "state_seen_ids_after_run1": len(state1.get("seen_ids", [])),
        "run2_already_seen": c_summary2.get("already_seen"),
        "state_last_run_at": state2.get("last_run_at"),
        "elapsed_secs": [round(el1, 1), round(el2, 1)],
        "log_tail_run2": log2.strip().splitlines()[-3:],
    }
    all_ok &= bool(c_ok)

    # ------------------------------------------------------------------ #
    # D. feed filters (minPoints + excludeKeywords, client side)
    # ------------------------------------------------------------------ #
    d_dir = prepare_scenario(
        "scenario_d_feed_filters",
        {
            "sources": ["top"],
            "lookbackHours": 168,
            "minPoints": 150,
            "excludeKeywords": ["ask hn", "show hn"],
            "maxItemsPerSource": 100,
            "requestDelaySecs": 0.05,
        },
    )
    rc, log, elapsed = run_actor(d_dir)
    last_log = log
    d_items = read_items(d_dir)
    d_summary = read_kv(d_dir, "SUMMARY") or {}
    d_problems = validate_records(d_items)
    d_ok = (
        rc == 0
        and len(d_items) > 0
        and all(i["points"] >= 150 for i in d_items)
        and all("ask hn" not in search_blob(i) and "show hn" not in search_blob(i) for i in d_items)
        and d_summary.get("raw", 0) > len(d_items)
        and (d_summary.get("filtered") or 0) > 0
        and not d_problems
    )
    report["scenarios"]["D_feed_filters"] = {
        "pass": bool(d_ok),
        "exit_code": rc,
        "elapsed_secs": round(elapsed, 1),
        "items_after_filters": len(d_items),
        "raw_before_filters": d_summary.get("raw"),
        "filtered_out": d_summary.get("filtered"),
        "min_points_seen": min((i["points"] for i in d_items), default=None),
        "sample_titles": [i["title"][:90] for i in d_items[:3]],
        "summary": d_summary,
        "schema_problems": d_problems[:5],
    }
    all_ok &= bool(d_ok)

    # ------------------------------------------------------------------ #
    # E. includeComments: top-level comments attached to top stories
    # ------------------------------------------------------------------ #
    e_dir = prepare_scenario(
        "scenario_e_comments",
        {
            "sources": ["top"],
            "lookbackHours": 168,
            "maxItemsPerSource": 3,
            "includeComments": True,
            "maxCommentsPerStory": 5,
            "requestDelaySecs": 0.05,
        },
    )
    rc, log, elapsed = run_actor(e_dir)
    last_log = log
    e_items = read_items(e_dir)
    e_summary = read_kv(e_dir, "SUMMARY") or {}
    e_problems = validate_records(e_items)
    e_with_comments = [i for i in e_items if i.get("comments")]
    e_ok = (
        rc == 0
        and len(e_items) > 0
        and len(e_with_comments) > 0
        and all(len(i.get("comments") or []) <= 5 for i in e_items)
        and all(all(c.get("text") for c in i.get("comments") or []) for i in e_items)
        and not e_problems
    )
    report["scenarios"]["E_comments"] = {
        "pass": bool(e_ok),
        "exit_code": rc,
        "elapsed_secs": round(elapsed, 1),
        "items": len(e_items),
        "items_with_comments": len(e_with_comments),
        "comments_per_item": [len(i.get("comments") or []) for i in e_items],
        "sample_comment": (e_with_comments[0]["comments"][0] if e_with_comments else {}),
        "summary": e_summary,
        "schema_problems": e_problems[:5],
    }
    all_ok &= bool(e_ok)

    # ------------------------------------------------------------------ #
    # F. resilience: one source raises -> the other sources still deliver
    # ------------------------------------------------------------------ #
    f_dir = prepare_scenario(
        "scenario_f_source_failure",
        {
            "sources": ["top", "best", "new"],
            "lookbackHours": 168,
            "maxItemsPerSource": 2,
            "requestDelaySecs": 0.05,
        },
    )
    f_code = (
        "import asyncio, sys\n"
        "sys.path.insert(0, '.')\n"
        "import src.main as m\n"
        "orig = m.harvest_source\n"
        "async def fake(client, source, cfg):\n"
        "    if source == 'best':\n"
        "        raise RuntimeError('simulated HN feed outage')\n"
        "    return await orig(client, source, cfg)\n"
        "m.harvest_source = fake\n"
        "asyncio.run(m.main())\n"
    )
    f_env = dict(os.environ)
    f_env["APIFY_LOCAL_STORAGE_DIR"] = str(f_dir)
    f_env["APIFY_LOG_LEVEL"] = "WARNING"
    t0 = time.time()
    f_proc = subprocess.run(
        [sys.executable, "-c", f_code],
        cwd=str(ACTOR_DIR),
        env=f_env,
        capture_output=True,
        text=True,
        timeout=300,
    )
    f_elapsed = time.time() - t0
    f_items = read_items(f_dir)
    f_summary = read_kv(f_dir, "SUMMARY") or {}
    f_per = f_summary.get("per_source") or {}
    f_problems = validate_records(f_items)
    f_ok = (
        f_proc.returncode == 0
        and f_summary.get("sources_failed") == 1
        and f_summary.get("sources_ok") == 2
        and (f_per.get("best") or {}).get("status") == "error"
        and (f_per.get("top") or {}).get("status") == "ok"
        and (f_per.get("new") or {}).get("status") == "ok"
        and len(f_items) > 0
        and all(i["source"] in ("top", "new") for i in f_items)
        and not f_problems
    )
    report["scenarios"]["F_source_failure_isolation"] = {
        "pass": bool(f_ok),
        "exit_code": f_proc.returncode,
        "elapsed_secs": round(f_elapsed, 1),
        "items": len(f_items),
        "per_source_status": {k: v.get("status") for k, v in f_per.items()},
        "summary": f_summary,
        "schema_problems": f_problems[:5],
        "log_tail": (f_proc.stdout or "").strip().splitlines()[-3:]
        + (f_proc.stderr or "").strip().splitlines()[-2:],
    }
    all_ok &= bool(f_ok)

    # ------------------------------------------------------------------ #
    # G. comment search (Algolia tags=comment)
    # ------------------------------------------------------------------ #
    g_dir = prepare_scenario(
        "scenario_g_comment_search",
        {
            "sources": ["search"],
            "searchQueries": ["agent"],
            "searchTags": ["comment"],
            "searchByNewest": True,
            "lookbackHours": 48,
            "maxItemsPerSource": 10,
            "requestDelaySecs": 0.05,
        },
    )
    rc, log, elapsed = run_actor(g_dir)
    last_log = log
    g_items = read_items(g_dir)
    g_summary = read_kv(g_dir, "SUMMARY") or {}
    g_problems = validate_records(g_items)
    g_since = int(time.time()) - 48 * 3600 - 60
    g_ok = (
        rc == 0
        and len(g_items) > 0
        and all(i["type"] == "comment" for i in g_items)
        and all(i["story_id"] is not None for i in g_items)
        and all(i["story_title"] for i in g_items)
        and all(i["text"] for i in g_items)
        and all(i["created_ts"] >= g_since for i in g_items)
        and all(i["source"] == "search" for i in g_items)
        and not g_problems
    )
    report["scenarios"]["G_comment_search"] = {
        "pass": bool(g_ok),
        "exit_code": rc,
        "elapsed_secs": round(elapsed, 1),
        "items": len(g_items),
        "sample": [
            {
                "id": i["id"],
                "story_id": i["story_id"],
                "story_title": i["story_title"][:80],
                "text": i["text"][:80],
            }
            for i in g_items[:2]
        ],
        "summary": g_summary,
        "schema_problems": g_problems[:5],
    }
    all_ok &= bool(g_ok)

    report["all_passed"] = bool(all_ok)
    (RESULTS_DIR / "test_report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2))
    (RESULTS_DIR / "last_run_stdout.txt").write_text(last_log)

    # Sample output: real normalized records from feeds, search and comments
    sample_pool: list[dict] = []
    sample_pool += [i for i in e_items if i.get("comments")][:1]
    sample_pool += a_items[:4]
    sample_pool += b_items[:3]
    sample_pool += g_items[:2]
    sample_pool += d_items[:2]
    seen_ids = set()
    deduped = []
    for it in sample_pool:
        if it["id"] in seen_ids:
            continue
        seen_ids.add(it["id"])
        deduped.append(it)
    (RESULTS_DIR / "sample_output.json").write_text(json.dumps(deduped[:12], ensure_ascii=False, indent=2))

    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0 if all_ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
