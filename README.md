# Hacker News Monitor — Official HN API Feeds, Keyword Search & Comments

Monitor Hacker News with **official, key-free public APIs only**: the HN Firebase feeds (top, new, best, Ask HN, Show HN, jobs) and the Algolia HN Search API. Every item comes back in one normalized schema, with keyword, domain, points and comment filters, optional top-comment expansion and **incremental "only new" monitoring** for scheduled runs.

No login, no cookies, no API key, no proxy, no HTML scraping.

## Why this Actor?

Most HN Actors on the Store are one-shot scrapers. This Actor is built for **monitoring**:

1. **Both official APIs in one run** — the official HN Firebase feeds (`top`, `new`, `best`, `ask`, `show`, `job`) and the Algolia HN Search API (full-text queries by story / Ask HN / Show HN / job / poll / comment, sortable by relevance or newest first).
2. **One normalized schema** — id, type, title, outbound URL, HN URL, domain, author, points, comment count, timestamps, plain-text body, parent story, rank, tags.
3. **Filters at collection time** — include/exclude keywords, include/exclude domains, minimum points, minimum comments, lookback window or explicit `since` date.
4. **Incremental monitoring (`onlyNew`)** — remembers every HN item ID it has delivered (named key-value store `hn-monitor-state`) and on the next scheduled run pushes **only fresh items**.
5. **Top-level comments (`includeComments`)** — attach up to `maxCommentsPerStory` top-level comments (id, author, text, timestamp, HN link) to each story.
6. **Stays resilient** — if one source fails or rate-limits, the other sources still return; 429/5xx responses are retried with exponential backoff.

## Input

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `sources` | string[] | `["top"]` | `top`, `new`, `best`, `ask`, `show`, `job` (official HN Firebase feeds) and/or `search` (Algolia HN Search API) |
| `searchQueries` | string[] | `[]` | Full-text queries for the `search` source, e.g. `["AI agent", "rust"]` (empty = all items) |
| `searchTags` | string[] | `["story"]` | Item types for `search`: `story`, `ask_hn`, `show_hn`, `job`, `poll`, `comment` (OR-combined) |
| `searchByNewest` | boolean | `false` | Sort `search` results by date (Algolia `search_by_date`) instead of relevance |
| `keywords` | string[] | `[]` | Case-insensitive; kept when **any** keyword matches title, text, story title or URL |
| `excludeKeywords` | string[] | `[]` | Dropped when any keyword matches the same text |
| `domains` | string[] | `[]` | Keep only stories whose linked article domain contains any string (e.g. `github.com`) |
| `excludeDomains` | string[] | `[]` | Drop stories whose linked domain contains any string |
| `minPoints` | integer | `0` | Drop stories with fewer points |
| `minComments` | integer | `0` | Drop stories with fewer comments |
| `lookbackHours` | integer | `72` | Only items created within this many hours (1–720) |
| `since` | string | – | Explicit start date (`YYYY-MM-DD` or ISO 8601), overrides `lookbackHours` |
| `maxItemsPerSource` | integer | `100` | Cap on raw items pulled per source before filters (1–1000) |
| `includeComments` | boolean | `false` | Attach top-level comments to each story |
| `maxCommentsPerStory` | integer | `10` | Max top-level comments per story (0–100) |
| `onlyNew` | boolean | `false` | Emit only items not delivered by a previous run |
| `requestDelaySecs` | number | `0.15` | Pause between API calls |

### Example inputs

**Daily front page + new stories digest (only what is new):**
```json
{
  "sources": ["top", "new", "best"],
  "lookbackHours": 24,
  "minPoints": 50,
  "onlyNew": true,
  "maxItemsPerSource": 100
}
```

**AI topic watch (full-text search, last 7 days, 100+ points):**
```json
{
  "sources": ["search"],
  "searchQueries": ["AI agent", "LLM"],
  "searchTags": ["story"],
  "minPoints": 100,
  "lookbackHours": 168,
  "searchByNewest": true,
  "onlyNew": true
}
```

**Show HN radar for a domain (e.g. GitHub, arXiv):**
```json
{
  "sources": ["show", "search"],
  "searchTags": ["show_hn"],
  "domains": ["github.com", "arxiv.org"],
  "lookbackHours": 168
}
```

**Story with its top comments:**
```json
{
  "sources": ["top"],
  "maxItemsPerSource": 5,
  "includeComments": true,
  "maxCommentsPerStory": 10
}
```

**Comment search (what HN is saying about a keyword):**
```json
{
  "sources": ["search"],
  "searchQueries": ["claude"],
  "searchTags": ["comment"],
  "searchByNewest": true,
  "lookbackHours": 48,
  "maxItemsPerSource": 100
}
```

## Output

Every HN item is one dataset row:

| Field | Example |
| --- | --- |
| `id` | `hn:51002442` |
| `source` | `top`, `new`, `best`, `ask`, `show`, `job`, `search` |
| `source_name` | `Hacker News Top Stories (official Firebase API)` |
| `item_id` | `51002442` |
| `type` | `story`, `job`, `poll`, `comment` |
| `title` | `Claude won't finish an XSS audit on my own website ...` |
| `url` | outbound article URL, or the HN item URL for text posts/comments |
| `hn_url` | `https://news.ycombinator.com/item?id=51002442` |
| `domain` | `comentr.com` (empty for Ask HN / comments) |
| `author` | `hoodied` |
| `points`, `num_comments` | `508`, `143` |
| `created_at`, `created_ts` | `2026-12-22T06:05:14Z`, `1797919514` |
| `text` | plain-text body (Ask HN / Show HN text or comment text) |
| `matched_keyword` | keyword or search query that matched (empty if none) |
| `story_id`, `story_title` | story the item belongs to (for a story: its own id/title) |
| `parent_id` | parent item id for comments; `null` for stories |
| `rank` | 1-based position in the source list (feed sources); `null` for search |
| `comments` | top-level comments when `includeComments` is true (else `[]`) |
| `tags` | e.g. `["story"]` or Algolia tags `["comment","author_x","story_123"]` |
| `collected_at` | ISO 8601 UTC |

## Use cases

- **Developers & founders** — daily HN digest of what is trending in your stack (AI, Rust, security, DevOps), filtered by points and keywords.
- **Marketing / community teams** — get alerted the moment your company, product, domain or competitor is posted or mentioned on Hacker News.
- **Venture / recruiting** — track Ask HN, Show HN launches and job posts, or search comments for buying intent.
- **AI agents / RAG pipelines** — scheduled incremental pulls with `onlyNew` keep a knowledge base current without re-fetching everything.
- **Research** — build a timestamped, source-linked HN dataset (stories + comments) for trend analysis.

## Data sources & limits

| Source | Endpoint | Auth | Notes |
| --- | --- | --- | --- |
| HN Firebase feeds & items | `hacker-news.firebaseio.com/v0` | none | official HN API; top/new keep 500 IDs, best 200, ask/show/job fewer (measured 2026-12-22: ask 76, show 152, job 31) |
| Algolia HN Search | `hn.algolia.com/api/v1/search` and `/search_by_date` | none | search endpoint linked from the official HN API docs; up to 1,000 hits per query |
| Algolia HN items | `hn.algolia.com/api/v1/items/{id}` | none | used for `includeComments` (top-level comments of a story) |
| HN volume (measured 2026-12-22) | – | – | last 24h: ~1,208 stories, ~12,444 comments, ~61 Ask HN, ~186 Show HN |

- This Actor is **not affiliated with or endorsed by Y Combinator or Hacker News**. Data is provided as published by the HN API; always confirm critical decisions on the original source page.
- The official HN API is anonymous; please keep `requestDelaySecs` at its default (0.15 s) or higher for large runs.
- Algolia search returns at most 1,000 hits per query; the Actor caps each source at `maxItemsPerSource` (max 1,000).
- HN feed lists are snapshots — `lookbackHours` (default 72 h) drops older items; raise it (up to 720 h) or use `since` for history.
- Comments have no points/comment count, so `minPoints`/`minComments` are skipped for comment records.

## Pricing (suggested PAY_PER_EVENT)

- `apify-actor-start`: $0.003 per run
- `apify-default-dataset-item`: $0.0008 per item delivered

A 100-item run costs about $0.083. A daily `onlyNew` schedule that delivers 30–100 fresh items costs roughly $0.03–$0.08 per day. No charge for records filtered out or already seen.

## Local development

```bash
pip install -r requirements.txt
python3 tests/test_actor.py     # live end-to-end tests (7 scenarios) -> test_results/
```

The Actor entry point is `python -m src`; local runs use `APIFY_LOCAL_STORAGE_DIR` with `INPUT.json` in `key_value_stores/default/`.
