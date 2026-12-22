"""Hacker News Monitor — official HN Firebase feeds + Algolia HN Search.

Collects Hacker News posts from **official, public, key-free APIs only**:

  * Hacker News official Firebase API   https://hacker-news.firebaseio.com/v0
      top / new / best / ask / show / job story lists + item details
  * Algolia HN Search API               https://hn.algolia.com/api/v1
      full-text search by keyword, tag, date, points and comments
      (linked from the official HN API documentation as the search endpoint)

No login, no API key, no cookies, no scraping of HTML pages.

Every item is normalized into one flat record (id, type, title, url, domain,
author, points, comments, timestamps, plain-text body), de-duplicated, pushed
to the default dataset, and can be filtered by keywords, domains, minimum
points and minimum comments. With `onlyNew` enabled the Actor remembers what
it already delivered (named key-value store `hn-monitor-state`) and emits only
fresh items on the next scheduled run.
"""

from __future__ import annotations

import asyncio
import html as html_lib
import os
import re
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlparse

import httpx
from apify import Actor

USER_AGENT = "apify-hacker-news-monitor/0.1 (+https://apify.com)"
STATE_KEY = "HN_MONITOR_STATE"
STATE_STORE_NAME = "hn-monitor-state"  # named store -> survives between runs
MAX_SEEN_IDS = 50000
RETRY_ATTEMPTS = 4

FIREBASE_BASE = "https://hacker-news.firebaseio.com/v0"
ALGOLIA_BASE = "https://hn.algolia.com/api/v1"
HN_ITEM_URL = "https://news.ycombinator.com/item?id={item_id}"

# Apify pay-per-event: when the Actor is configured with a custom PPE event named in
# PPE_EVENT_NAME, every pushed dataset item is billed under that event. Synthetic
# Apify events (apify-*) such as apify-default-dataset-item are charged automatically
# by the SDK and must NOT be passed as charged_event_name (the SDK raises ValueError).
_PPE_ENV = (os.environ.get("PPE_EVENT_NAME") or "").strip()
PPE_EVENT_NAME = _PPE_ENV if _PPE_ENV and not _PPE_ENV.startswith("apify-") else None

# Official HN Firebase feeds: source key -> (endpoint file, display name)
FEED_SOURCES: dict[str, dict[str, str]] = {
    "top": {"path": "topstories.json", "name": "Hacker News Top Stories (official Firebase API)"},
    "new": {"path": "newstories.json", "name": "Hacker News New Stories (official Firebase API)"},
    "best": {"path": "beststories.json", "name": "Hacker News Best Stories (official Firebase API)"},
    "ask": {"path": "askstories.json", "name": "Hacker News Ask HN (official Firebase API)"},
    "show": {"path": "showstories.json", "name": "Hacker News Show HN (official Firebase API)"},
    "job": {"path": "jobstories.json", "name": "Hacker News Jobs (official Firebase API)"},
}
SEARCH_SOURCE = "search"
SEARCH_SOURCE_NAME = "Hacker News Search (Algolia HN Search API)"
SOURCES = [*FEED_SOURCES.keys(), SEARCH_SOURCE]
SEARCH_TAGS = ["story", "ask_hn", "show_hn", "job", "poll", "comment"]

_WS_RE = re.compile(r"\s+")
_TAG_RE = re.compile(r"<[^>]+>")
_PARA_RE = re.compile(r"<p>", re.IGNORECASE)
_BR_RE = re.compile(r"<br\s*/?>", re.IGNORECASE)
_MULTI_BLANK_RE = re.compile(r"\n{3,}")


# --------------------------------------------------------------------------- #
# helpers
# --------------------------------------------------------------------------- #
def _clean_text(value: Any) -> str:
    if value is None:
        return ""
    return _WS_RE.sub(" ", str(value)).strip()


def strip_html(value: Any) -> str:
    """Turn an HN HTML body (comment_text / story text) into readable plain text."""
    if value is None:
        return ""
    text = str(value)
    text = _PARA_RE.sub("\n\n", text)
    text = _BR_RE.sub("\n", text)
    text = _TAG_RE.sub("", text)
    text = html_lib.unescape(text)
    lines = [re.sub(r"[ \t]+", " ", line).strip() for line in text.splitlines()]
    return _MULTI_BLANK_RE.sub("\n\n", "\n".join(lines)).strip()


def domain_of(url: str) -> str:
    try:
        host = (urlparse(url).hostname or "").lower()
    except ValueError:
        return ""
    return host[4:] if host.startswith("www.") else host


def iso_from_ts(ts: int) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_since_ts(value: Any) -> int | None:
    """Parse 'YYYY-MM-DD' or an ISO-8601 datetime into a UTC Unix timestamp."""
    if value is None:
        return None
    raw = str(value).strip()
    if not raw:
        return None
    if len(raw) == 10:
        try:
            dt = datetime.strptime(raw, "%Y-%m-%d").replace(tzinfo=timezone.utc)
        except ValueError:
            return None
        return int(dt.timestamp())
    iso = raw.replace("Z", "+00:00")
    try:
        dt = datetime.fromisoformat(iso)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.astimezone(timezone.utc).timestamp())


def _to_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _to_int_or_none(value: Any) -> int | None:
    if value is None or value == "":
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


# --------------------------------------------------------------------------- #
# input
# --------------------------------------------------------------------------- #
def parse_input(raw: dict[str, Any] | None) -> dict[str, Any]:
    raw = raw or {}

    def _list(key: str) -> list[str]:
        val = raw.get(key) or []
        if isinstance(val, str):
            val = re.split(r"[,\n]", val)
        out: list[str] = []
        for v in val:
            if v is None:
                continue
            s = str(v).strip()
            if s and s not in out:
                out.append(s)
        return out

    def _int(key: str, default: int, lo: int, hi: int | None = None) -> int:
        try:
            val = int(raw.get(key, default))
        except (TypeError, ValueError):
            val = default
        val = max(lo, val)
        if hi is not None:
            val = min(hi, val)
        return val

    requested_sources: list[str] = []
    for s in _list("sources"):
        s = s.strip().lower()
        if s in SOURCES and s not in requested_sources:
            requested_sources.append(s)
    if not requested_sources:
        requested_sources = ["top"]

    search_tags: list[str] = []
    for t in _list("searchTags"):
        t = t.strip().lower()
        if t in SEARCH_TAGS and t not in search_tags:
            search_tags.append(t)
    if not search_tags:
        search_tags = ["story"]

    now_ts = int(datetime.now(timezone.utc).timestamp())
    lookback_hours = _int("lookbackHours", 72, 1, 720)
    since_ts = parse_since_ts(raw.get("since"))
    if since_ts is None:
        since_ts = now_ts - lookback_hours * 3600

    try:
        delay = float(raw.get("requestDelaySecs", 0.15))
    except (TypeError, ValueError):
        delay = 0.15
    delay = min(10.0, max(0.0, delay))

    return {
        "sources": requested_sources,
        "searchQueries": _list("searchQueries"),
        "searchTags": search_tags,
        "searchByNewest": bool(raw.get("searchByNewest", False)),
        "keywords": _list("keywords"),
        "excludeKeywords": _list("excludeKeywords"),
        "domains": [d.lower().lstrip(".") for d in _list("domains")],
        "excludeDomains": [d.lower().lstrip(".") for d in _list("excludeDomains")],
        "minPoints": _int("minPoints", 0, 0),
        "minComments": _int("minComments", 0, 0),
        "since_ts": since_ts,
        "now_ts": now_ts,
        "maxItemsPerSource": _int("maxItemsPerSource", 100, 1, 1000),
        "includeComments": bool(raw.get("includeComments", False)),
        "maxCommentsPerStory": _int("maxCommentsPerStory", 10, 0, 100),
        "onlyNew": bool(raw.get("onlyNew", False)),
        "requestDelaySecs": delay,
    }


# --------------------------------------------------------------------------- #
# normalization -> one flat record per HN item
# --------------------------------------------------------------------------- #
def _new_record(
    *,
    item_id: int,
    source: str,
    source_name: str,
    typ: str,
    title: str,
    url: str,
    author: str,
    points: int,
    num_comments: int,
    created_ts: int,
    text: str,
    story_id: int | None,
    story_title: str,
    parent_id: int | None,
    rank: int | None,
    comments: list[dict[str, Any]],
    tags: list[str],
    collected_at: str,
) -> dict[str, Any]:
    hn_url = HN_ITEM_URL.format(item_id=item_id)
    outbound = url if url else hn_url
    return {
        "id": f"hn:{item_id}",
        "source": source,
        "source_name": source_name,
        "item_id": item_id,
        "type": typ,
        "title": title,
        "url": outbound,
        "hn_url": hn_url,
        "domain": domain_of(outbound) if url and url != hn_url else "",
        "author": author,
        "points": points,
        "num_comments": num_comments,
        "created_at": iso_from_ts(created_ts) if created_ts else "",
        "created_ts": created_ts,
        "text": text,
        "matched_keyword": "",
        "story_id": story_id,
        "story_title": story_title,
        "parent_id": parent_id,
        "rank": rank,
        "comments": comments,
        "tags": tags,
        "collected_at": collected_at,
    }


def _clean_comments(raw_comments: Any, limit: int) -> list[dict[str, Any]]:
    """Normalize the top-level comments attached by the harvesters."""
    out: list[dict[str, Any]] = []
    if not isinstance(raw_comments, list):
        return out
    for c in raw_comments:
        if not isinstance(c, dict):
            continue
        cid = _to_int_or_none(c.get("id"))
        if cid is None:
            continue
        text = strip_html(c.get("text"))
        if not text and c.get("deleted"):
            continue
        ts = _to_int(c.get("created_at_i") or c.get("time"), 0)
        out.append(
            {
                "id": cid,
                "author": _clean_text(c.get("author") or c.get("by")),
                "text": text,
                "created_at": iso_from_ts(ts) if ts else "",
                "created_ts": ts,
                "hn_url": HN_ITEM_URL.format(item_id=cid),
            }
        )
        if len(out) >= limit:
            break
    return out


def normalize_firebase(raw: dict[str, Any], source: str, collected_at: str, max_comments: int) -> dict[str, Any] | None:
    """Normalize one item returned by the official HN Firebase API."""
    if not isinstance(raw, dict):
        return None
    if raw.get("deleted") or raw.get("dead"):
        return None
    item_id = _to_int_or_none(raw.get("id"))
    if item_id is None:
        return None
    typ = str(raw.get("type") or "story").strip().lower()
    title = _clean_text(raw.get("title"))
    url = _clean_text(raw.get("url"))
    text = strip_html(raw.get("text"))
    if typ == "comment":
        # The Firebase comment item has no title; the harvester attaches the story title.
        title = title or _clean_text(raw.get("_story_title"))
    if not title and not text:
        return None

    created_ts = _to_int(raw.get("time"), 0)
    story_id = _to_int_or_none(raw.get("_story_id"))
    if story_id is None and typ != "comment":
        story_id = item_id

    return _new_record(
        item_id=item_id,
        source=source,
        source_name=FEED_SOURCES[source]["name"],
        typ=typ,
        title=title,
        url=url,
        author=_clean_text(raw.get("by")),
        points=_to_int(raw.get("score"), 0),
        num_comments=_to_int(raw.get("descendants"), 0),
        created_ts=created_ts,
        text=text,
        story_id=story_id,
        story_title=_clean_text(raw.get("_story_title")) or (title if typ != "comment" else ""),
        parent_id=_to_int_or_none(raw.get("parent")),
        rank=_to_int_or_none(raw.get("_rank")),
        comments=_clean_comments(raw.get("_comments"), max_comments) if max_comments else [],
        tags=[typ] if typ else [],
        collected_at=collected_at,
    )


def normalize_algolia(raw: dict[str, Any], collected_at: str, max_comments: int) -> dict[str, Any] | None:
    """Normalize one hit returned by the Algolia HN Search API."""
    if not isinstance(raw, dict):
        return None
    item_id = _to_int_or_none(raw.get("objectID"))
    if item_id is None:
        return None

    tags = [str(t) for t in (raw.get("_tags") or []) if isinstance(t, str)]
    is_comment = "comment" in tags or (raw.get("comment_text") is not None and raw.get("title") is None)
    title = _clean_text(raw.get("title"))
    story_title = _clean_text(raw.get("story_title"))
    text = strip_html(raw.get("comment_text") if is_comment else (raw.get("story_text") or raw.get("comment_text")))
    if not title and not text:
        return None

    created_ts = _to_int(raw.get("created_at_i"), 0)
    points = 0 if is_comment else _to_int(raw.get("points"), 0)
    num_comments = 0 if is_comment else _to_int(raw.get("num_comments"), 0)
    url = "" if is_comment else _clean_text(raw.get("url"))
    story_id = _to_int_or_none(raw.get("story_id"))
    parent_id = _to_int_or_none(raw.get("parent_id"))

    return _new_record(
        item_id=item_id,
        source=SEARCH_SOURCE,
        source_name=SEARCH_SOURCE_NAME,
        typ="comment" if is_comment else "story",
        title=title or story_title,
        url=url,
        author=_clean_text(raw.get("author")),
        points=points,
        num_comments=num_comments,
        created_ts=created_ts,
        text=text,
        story_id=story_id if story_id is not None else (None if is_comment else item_id),
        story_title=story_title or title,
        parent_id=parent_id,
        rank=_to_int_or_none(raw.get("_rank")),
        comments=_clean_comments(raw.get("_comments"), max_comments) if (max_comments and not is_comment) else [],
        tags=tags,
        collected_at=collected_at,
    )


# --------------------------------------------------------------------------- #
# filters
# --------------------------------------------------------------------------- #
def search_blob(item: dict[str, Any]) -> str:
    return " ".join(
        [
            item.get("title") or "",
            item.get("text") or "",
            item.get("url") or "",
            item.get("story_title") or "",
        ]
    ).lower()


def first_keyword_match(item: dict[str, Any], keywords: list[str]) -> str:
    if not keywords:
        return ""
    blob = search_blob(item)
    for kw in keywords:
        if kw.lower() in blob:
            return kw
    return ""


def passes_filters(item: dict[str, Any], cfg: dict[str, Any]) -> bool:
    if _to_int(item.get("created_ts"), 0) < cfg["since_ts"]:
        return False

    # Comments have no points / comment count of their own -> skip those checks for them.
    if item.get("type") != "comment":
        if _to_int(item.get("points"), 0) < cfg["minPoints"]:
            return False
        if _to_int(item.get("num_comments"), 0) < cfg["minComments"]:
            return False

    blob = search_blob(item)
    if cfg["keywords"] and not any(kw.lower() in blob for kw in cfg["keywords"]):
        return False
    if cfg["excludeKeywords"] and any(kw.lower() in blob for kw in cfg["excludeKeywords"]):
        return False

    domain = (item.get("domain") or "").lower()
    if cfg["domains"]:
        if not domain or not any(d in domain for d in cfg["domains"]):
            return False
    if cfg["excludeDomains"]:
        if domain and any(d in domain for d in cfg["excludeDomains"]):
            return False
    return True


# --------------------------------------------------------------------------- #
# HTTP client (public endpoints only, polite backoff)
# --------------------------------------------------------------------------- #
class HttpClient:
    def __init__(self, delay: float) -> None:
        self._delay = delay
        self._client = httpx.AsyncClient(
            headers={"User-Agent": USER_AGENT, "Accept": "application/json"},
            follow_redirects=True,
            timeout=httpx.Timeout(60.0, connect=15.0),
        )
        self.requests = 0
        self.errors = 0

    async def aclose(self) -> None:
        await self._client.aclose()

    async def _sleep(self) -> None:
        if self._delay > 0:
            await asyncio.sleep(self._delay)

    async def get_json(
        self,
        url: str,
        params: dict[str, Any] | None = None,
        allow_not_found: bool = False,
    ) -> Any | None:
        for attempt in range(1, RETRY_ATTEMPTS + 1):
            try:
                resp = await self._client.get(url, params=params or {})
            except httpx.HTTPError as exc:
                self.errors += 1
                Actor.log.warning(f"request error {url}: {exc!r} (attempt {attempt}/{RETRY_ATTEMPTS})")
                await asyncio.sleep(min(8.0, 1.5 * attempt))
                continue

            self.requests += 1
            await self._sleep()
            status = resp.status_code

            if status == 200:
                try:
                    return resp.json()
                except ValueError:
                    self.errors += 1
                    Actor.log.warning(f"non-JSON response from {url}")
                    return None

            if status == 404 and allow_not_found:
                Actor.log.info(f"HTTP 404 (item not available) from {url}")
                return None

            if status == 429 or status >= 500:
                self.errors += 1
                wait = None
                retry_after = resp.headers.get("Retry-After")
                if retry_after:
                    try:
                        wait = float(retry_after)
                    except ValueError:
                        wait = None
                if wait is None:
                    wait = min(20.0, 2.0 * attempt)
                wait = min(60.0, max(1.0, wait))
                Actor.log.warning(
                    f"HTTP {status} from {url} — backing off {wait:.1f}s (attempt {attempt}/{RETRY_ATTEMPTS})"
                )
                await asyncio.sleep(wait)
                continue

            self.errors += 1
            Actor.log.warning(f"HTTP {status} from {url} — skipping request")
            return None
        return None


# --------------------------------------------------------------------------- #
# harvesters
# --------------------------------------------------------------------------- #
async def fetch_story_comments(client: HttpClient, story_id: int, limit: int) -> list[dict[str, Any]]:
    """Return up to `limit` top-level comments of a story via Algolia's items endpoint."""
    if limit <= 0:
        return []
    data = await client.get_json(f"{ALGOLIA_BASE}/items/{story_id}", allow_not_found=True)
    if not isinstance(data, dict):
        return []
    children = data.get("children")
    if not isinstance(children, list):
        return []
    out: list[dict[str, Any]] = []
    for child in children:
        if not isinstance(child, dict):
            continue
        if child.get("deleted") or child.get("dead"):
            continue
        out.append(
            {
                "id": child.get("id"),
                "author": child.get("author"),
                "text": child.get("text"),
                "created_at_i": child.get("created_at_i"),
                "deleted": child.get("deleted"),
            }
        )
        if len(out) >= limit:
            break
    return out


async def harvest_feed(client: HttpClient, source: str, cfg: dict[str, Any]) -> list[dict[str, Any]]:
    """Read one official HN Firebase feed (top/new/best/ask/show/job) + item details."""
    path = FEED_SOURCES[source]["path"]
    ids = await client.get_json(f"{FIREBASE_BASE}/{path}")
    if not isinstance(ids, list):
        return []

    wanted: list[tuple[int, int]] = []  # (item_id, rank)
    for idx, raw_id in enumerate(ids, start=1):
        item_id = _to_int_or_none(raw_id)
        if item_id is None:
            continue
        wanted.append((item_id, idx))
        if len(wanted) >= cfg["maxItemsPerSource"]:
            break

    rows: list[dict[str, Any]] = []
    for item_id, rank in wanted:
        item = await client.get_json(f"{FIREBASE_BASE}/item/{item_id}.json", allow_not_found=True)
        if not isinstance(item, dict):
            continue
        row = dict(item)
        row["_rank"] = rank
        if cfg["includeComments"] and cfg["maxCommentsPerStory"] > 0 and row.get("type") != "comment":
            row["_comments"] = await fetch_story_comments(client, item_id, cfg["maxCommentsPerStory"])
        rows.append(row)
    return rows


async def harvest_search(client: HttpClient, cfg: dict[str, Any]) -> list[dict[str, Any]]:
    """Query the Algolia HN Search API (full-text, tags, date window, points/comments)."""
    queries: list[str] = cfg["searchQueries"] or [""]
    tags: list[str] = cfg["searchTags"]
    tags_param = tags[0] if len(tags) == 1 else "(" + ",".join(tags) + ")"
    endpoint = "search_by_date" if cfg["searchByNewest"] else "search"
    includes_comments = "comment" in tags

    numeric_filters = [f"created_at_i>{cfg['since_ts']}"]
    if not includes_comments:
        if cfg["minPoints"] > 0:
            numeric_filters.append(f"points>={cfg['minPoints']}")
        if cfg["minComments"] > 0:
            numeric_filters.append(f"num_comments>={cfg['minComments']}")

    max_items = cfg["maxItemsPerSource"]
    per_query_budget = max(1, max_items // len(queries))
    collected: list[dict[str, Any]] = []

    for query in queries:
        remaining_total = max_items - len(collected)
        if remaining_total <= 0:
            break
        want = min(per_query_budget, remaining_total)
        hits_per_page = max(1, min(100, want))
        page = 0
        got = 0
        while got < want and page < 1000:
            params = {
                "query": query,
                "tags": tags_param,
                "numericFilters": ",".join(numeric_filters),
                "page": page,
                "hitsPerPage": hits_per_page,
            }
            data = await client.get_json(f"{ALGOLIA_BASE}/{endpoint}", params)
            if not isinstance(data, dict):
                break
            hits = [h for h in (data.get("hits") or []) if isinstance(h, dict)]
            if not hits:
                break
            for hit in hits:
                if got >= want:
                    break
                row = dict(hit)
                row["_query"] = query
                row["_rank"] = None
                collected.append(row)
                got += 1
            nb_pages = _to_int(data.get("nbPages"), 0)
            page += 1
            if page >= nb_pages:
                break

    collected = collected[:max_items]

    if cfg["includeComments"] and cfg["maxCommentsPerStory"] > 0:
        for row in collected:
            row_tags = row.get("_tags") or []
            if "comment" in row_tags:
                continue
            item_id = _to_int_or_none(row.get("objectID"))
            if item_id is None:
                continue
            row["_comments"] = await fetch_story_comments(client, item_id, cfg["maxCommentsPerStory"])
    return collected


async def harvest_source(client: HttpClient, source: str, cfg: dict[str, Any]) -> list[dict[str, Any]]:
    if source == SEARCH_SOURCE:
        return await harvest_search(client, cfg)
    return await harvest_feed(client, source, cfg)


# --------------------------------------------------------------------------- #
# main
# --------------------------------------------------------------------------- #
async def main() -> None:
    async with Actor:
        raw_input = await Actor.get_input()
        cfg = parse_input(raw_input)
        Actor.log.info(
            "Starting Hacker News monitor: "
            f"sources={cfg['sources']} queries={cfg['searchQueries']} tags={cfg['searchTags']} "
            f"keywords={cfg['keywords']} domains={cfg['domains']} minPoints={cfg['minPoints']} "
            f"minComments={cfg['minComments']} since_ts={cfg['since_ts']} "
            f"maxPerSource={cfg['maxItemsPerSource']} includeComments={cfg['includeComments']} "
            f"onlyNew={cfg['onlyNew']}"
        )

        state_store = await Actor.open_key_value_store(name=STATE_STORE_NAME) if cfg["onlyNew"] else None
        state = await state_store.get_value(STATE_KEY) if state_store else None
        state = state if isinstance(state, dict) else {}
        previously_seen: set[str] = set(state.get("seen_ids") or [])
        seen_this_run: set[str] = set()
        delivered_ids: list[str] = []

        collected_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        client = HttpClient(cfg["requestDelaySecs"])
        stats: dict[str, Any] = {
            "sources_requested": len(cfg["sources"]),
            "sources_ok": 0,
            "sources_failed": 0,
            "raw": 0,
            "duplicates": 0,
            "filtered": 0,
            "already_seen": 0,
            "pushed": 0,
        }
        per_source: dict[str, dict[str, Any]] = {}

        try:
            for source in cfg["sources"]:
                entry: dict[str, Any] = {"status": "error", "raw": 0, "pushed": 0}
                per_source[source] = entry
                try:
                    raw_records = await harvest_source(client, source, cfg)
                except Exception as exc:  # one failing source must not stop the rest
                    stats["sources_failed"] += 1
                    entry["error"] = repr(exc)
                    Actor.log.warning(f"source {source} failed: {exc!r}")
                    continue

                stats["sources_ok"] += 1
                entry["raw"] = len(raw_records)
                stats["raw"] += len(raw_records)
                entry["status"] = "ok" if raw_records else "empty"

                batch: list[dict[str, Any]] = []
                for raw in raw_records:
                    if source == SEARCH_SOURCE:
                        item = normalize_algolia(raw, collected_at, cfg["maxCommentsPerStory"])
                    else:
                        item = normalize_firebase(raw, source, collected_at, cfg["maxCommentsPerStory"])
                    if item is None:
                        continue
                    rid = item["id"]
                    if rid in seen_this_run:
                        stats["duplicates"] += 1
                        continue
                    seen_this_run.add(rid)
                    if cfg["onlyNew"] and rid in previously_seen:
                        stats["already_seen"] += 1
                        continue
                    if not passes_filters(item, cfg):
                        stats["filtered"] += 1
                        continue

                    matched = first_keyword_match(item, cfg["keywords"])
                    if not matched and source == SEARCH_SOURCE:
                        matched = _clean_text(raw.get("_query"))
                    item["matched_keyword"] = matched
                    batch.append(item)

                if batch:
                    stats["pushed"] += len(batch)
                    entry["pushed"] = len(batch)
                    delivered_ids.extend(i["id"] for i in batch)
                    await Actor.push_data(batch, charged_event_name=PPE_EVENT_NAME)
                    Actor.log.info(f"pushed {len(batch)} items from {source} (raw {len(raw_records)})")
                else:
                    Actor.log.info(f"no items to push from {source} (raw {len(raw_records)})")
        finally:
            await client.aclose()

        if cfg["onlyNew"]:
            merged = list(state.get("seen_ids") or []) + delivered_ids
            deduped: list[str] = []
            seen_set: set[str] = set()
            for x in merged:
                if x not in seen_set:
                    seen_set.add(x)
                    deduped.append(x)
            deduped = deduped[-MAX_SEEN_IDS:]
            await state_store.set_value(
                STATE_KEY,
                {
                    "seen_ids": deduped,
                    "last_run_at": collected_at,
                    "last_run_pushed": stats["pushed"],
                },
            )

        summary = {
            **stats,
            "per_source": per_source,
            "api_requests": client.requests,
            "api_errors": client.errors,
            "since": iso_from_ts(cfg["since_ts"]),
            "until": iso_from_ts(cfg["now_ts"]),
            "collected_at": collected_at,
        }
        await Actor.set_value("SUMMARY", summary)
        Actor.log.info(f"Finished: {summary}")


if __name__ == "__main__":
    asyncio.run(main())
