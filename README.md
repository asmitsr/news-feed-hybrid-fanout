# 05 — News Feed Service (hybrid fan-out)

A news feed that picks its fan-out strategy per author. Normal authors
**fan out on write**: a post is copied into every follower's materialized
timeline, so reads are one indexed lookup. Celebrity authors (follower
count at or above a configurable threshold) **fan out on read** instead:
their posts write zero timeline rows and are merged into each follower's
feed at read time — one celebrity post must not become millions of writes.

Python 3 standard library only. Users, follows, posts, and timelines
persist in SQLite.

## Architecture

```
POST /posts ──► follower count >= threshold?
                  │ no                    │ yes (celebrity)
                  ▼                       ▼
        insert into timeline        insert post only
        (one row per follower       (fanned_out = 0,
         + the author)               writes avoided counted)

GET /feed/{user} ──► merge, dedup (UNION), newest first:
                       ├─ timeline rows for user      (fan-out-on-write)
                       └─ non-fanned posts by followees + self
                                                      (fan-out-on-read)
                     keyset cursor: WHERE id < last_seen_id
```

## The system-design lesson

- **Hybrid fan-out.** Pure fan-out-on-write makes reads trivial but a
  celebrity with 10M followers turns one post into 10M writes. Pure
  fan-out-on-read makes writes trivial but every feed read must scan
  every followee. The hybrid caps write amplification at the threshold
  while keeping most reads a single timeline lookup; `/stats` counts
  `fanout_writes_avoided` so the saving is measurable, not claimed.
- **Merge + dedup at read.** A post can legitimately sit in both sources
  (e.g. backfilled into a new follower's timeline and still merged as a
  celebrity post), so the read path unions both and returns it once.
- **Keyset pagination, not OFFSET.** The cursor is the last post id seen
  (`WHERE id < cursor`), so pages stay stable and exact while new posts
  arrive — OFFSET would shift and repeat or skip items. Post ids are
  monotonic, which gives a total newest-first order across both sources.
- **Bounded backfill.** Following someone copies only their most recent
  N posts (default 50) into your timeline; unfollowing purges their
  fanned-out rows, and their celebrity posts disappear because the merge
  only covers current followees.

## API

| Method | Path | Description |
|---|---|---|
| `POST` | `/users` | Create a user. Body: `{"id": "amy"}` → `201`; `409` if taken, `400` on invalid id |
| `POST` | `/follow` | Body: `{"follower", "followee"}` → backfills recent posts; `400` self-follow, `404` unknown user |
| `POST` | `/unfollow` | Body: `{"follower", "followee"}` → removes their entries from the feed |
| `POST` | `/posts` | Body: `{"author", "text"}` (1–500 chars) → `201 {"id", "fanned_out", "fanout_writes", ...}` |
| `GET` | `/feed/{user}?cursor=&limit=` | Newest-first page (limit 1–50, default 20) → `{"items", "next_cursor"}`; `400` bad cursor/limit, `404` unknown user |
| `GET` | `/stats` | Users, posts, timeline rows, celebrity posts, fan-out writes done vs avoided |
| `GET` | `/health` | `{"status": "ok"}` |

```bash
curl -s -X POST localhost:8005/users -H 'Content-Type: application/json' -d '{"id": "amy"}'
curl -s -X POST localhost:8005/users -H 'Content-Type: application/json' -d '{"id": "ben"}'
curl -s -X POST localhost:8005/follow -H 'Content-Type: application/json' \
  -d '{"follower": "amy", "followee": "ben"}'
curl -s -X POST localhost:8005/posts -H 'Content-Type: application/json' \
  -d '{"author": "ben", "text": "hello feed"}'
curl -s 'localhost:8005/feed/amy?limit=10'
curl -s localhost:8005/stats
```

## Run and test

```bash
python3 app.py                 # PORT env var overrides 8005
python3 -m unittest -v         # 11 tests, no installs needed
```

The celebrity threshold (default 1000 followers) and backfill bound
(default 50 posts) are constructor parameters, so tests inject a small
threshold and exercise the celebrity path with three followers.

## Scaling to production (not used here)

This build is single-process by design: one SQLite file, one lock
serializing writes. In production the same design moves outward —
timelines become per-user lists in **Redis**, fan-out runs asynchronously
through a queue (e.g. **Kafka**) with worker pools, posts and the follow
graph live in a sharded store such as **PostgreSQL** or Cassandra, and
celebrity posts are cached once and merged by many readers. Ranking
would replace pure recency order, and timelines would be trimmed to a
fixed length. None of Redis/Kafka/PostgreSQL are used in this code —
SQLite and the standard library only.
