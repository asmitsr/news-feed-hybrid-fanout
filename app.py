"""News feed service with hybrid fan-out.

Normal authors fan out on write into followers' materialized timelines;
celebrity authors (follower count >= threshold) skip fan-out and their
posts are merged in at read time. Feed reads merge both sources, dedup,
and paginate with a keyset cursor (no OFFSET).

Run:  python3 app.py            # PORT env var, default 8005
Test: python3 -m unittest
"""
import base64
import json
import os
import re
import sqlite3
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlparse

USER_RE = re.compile(r"^[A-Za-z0-9_]{1,32}$")
MAX_TEXT = 500
MAX_LIMIT = 50


class NotFound(Exception):
    pass


class Conflict(Exception):
    pass


def encode_cursor(post_id):
    return base64.urlsafe_b64encode(f"p:{post_id}".encode()).decode()


def decode_cursor(cursor):
    try:
        raw = base64.urlsafe_b64decode(cursor.encode()).decode()
        prefix, _, value = raw.partition(":")
        post_id = int(value)
    except (ValueError, UnicodeDecodeError):
        raise ValueError("invalid cursor")
    if prefix != "p" or post_id < 1:
        raise ValueError("invalid cursor")
    return post_id


class FeedService:
    def __init__(self, db_path="feed.db", celebrity_threshold=1000,
                 backfill_limit=50):
        if celebrity_threshold < 1 or backfill_limit < 0:
            raise ValueError("threshold must be >= 1, backfill_limit >= 0")
        self.threshold = celebrity_threshold
        self.backfill_limit = backfill_limit
        self._db = sqlite3.connect(db_path, check_same_thread=False)
        self._lock = threading.Lock()  # serializes all DB access
        with self._lock, self._db:
            self._db.executescript(
                """
                CREATE TABLE IF NOT EXISTS users (id TEXT PRIMARY KEY);
                CREATE TABLE IF NOT EXISTS follows (
                    follower TEXT NOT NULL, followee TEXT NOT NULL,
                    PRIMARY KEY (follower, followee));
                CREATE TABLE IF NOT EXISTS posts (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    author TEXT NOT NULL, text TEXT NOT NULL,
                    created_at REAL NOT NULL, fanned_out INTEGER NOT NULL);
                CREATE INDEX IF NOT EXISTS idx_posts_author
                    ON posts (author, id DESC);
                CREATE TABLE IF NOT EXISTS timeline (
                    user TEXT NOT NULL, post_id INTEGER NOT NULL,
                    PRIMARY KEY (user, post_id));
                CREATE INDEX IF NOT EXISTS idx_timeline_user
                    ON timeline (user, post_id DESC);
                CREATE TABLE IF NOT EXISTS meta (
                    key TEXT PRIMARY KEY, value INTEGER NOT NULL);
                """)

    # -- helpers --------------------------------------------------------
    def _require_user(self, user):
        if not isinstance(user, str) or not USER_RE.match(user):
            raise ValueError("user id must match [A-Za-z0-9_]{1,32}")
        row = self._db.execute(
            "SELECT 1 FROM users WHERE id = ?", (user,)).fetchone()
        if row is None:
            raise NotFound(f"user '{user}' not found")

    def _bump(self, key, delta):
        self._db.execute(
            "INSERT INTO meta VALUES (?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value = value + excluded.value",
            (key, delta))

    # -- writes ---------------------------------------------------------
    def create_user(self, user):
        if not isinstance(user, str) or not USER_RE.match(user):
            raise ValueError("user id must match [A-Za-z0-9_]{1,32}")
        with self._lock:
            try:
                with self._db:
                    self._db.execute("INSERT INTO users VALUES (?)", (user,))
            except sqlite3.IntegrityError:
                raise Conflict(f"user '{user}' already exists")
        return {"id": user}

    def follow(self, follower, followee):
        """Follow, backfilling the followee's most recent posts (bounded
        by backfill_limit) into the follower's timeline. Re-following
        someone already followed is a no-op."""
        if follower == followee:
            raise ValueError("cannot follow yourself")
        with self._lock, self._db:
            self._require_user(follower)
            self._require_user(followee)
            cur = self._db.execute(
                "INSERT OR IGNORE INTO follows VALUES (?, ?)",
                (follower, followee))
            backfilled = 0
            if cur.rowcount:  # newly following: bounded backfill
                cur = self._db.execute(
                    "INSERT OR IGNORE INTO timeline "
                    "SELECT ?, id FROM posts WHERE author = ? "
                    "ORDER BY id DESC LIMIT ?",
                    (follower, followee, self.backfill_limit))
                backfilled = cur.rowcount
        return {"follower": follower, "followee": followee,
                "backfilled": backfilled}

    def unfollow(self, follower, followee):
        """Unfollow and purge the followee's fanned-out entries. Their
        celebrity (non-fanned) posts vanish too, since the read-time
        merge only covers current followees."""
        with self._lock, self._db:
            self._require_user(follower)
            self._require_user(followee)
            self._db.execute(
                "DELETE FROM follows WHERE follower = ? AND followee = ?",
                (follower, followee))
            cur = self._db.execute(
                "DELETE FROM timeline WHERE user = ? AND post_id IN "
                "(SELECT id FROM posts WHERE author = ?)",
                (follower, followee))
        return {"follower": follower, "followee": followee,
                "removed": cur.rowcount}

    def post(self, author, text):
        if not isinstance(text, str) or not text.strip():
            raise ValueError("text must be a non-empty string")
        if len(text) > MAX_TEXT:
            raise ValueError(f"text must be at most {MAX_TEXT} characters")
        with self._lock, self._db:
            self._require_user(author)
            followers = [r[0] for r in self._db.execute(
                "SELECT follower FROM follows WHERE followee = ?",
                (author,))]
            celebrity = len(followers) >= self.threshold
            cur = self._db.execute(
                "INSERT INTO posts (author, text, created_at, fanned_out) "
                "VALUES (?, ?, ?, ?)",
                (author, text, time.time(), 0 if celebrity else 1))
            post_id = cur.lastrowid
            writes = 0
            if celebrity:
                # No timeline writes; followers merge this in at read.
                self._bump("celebrity_posts", 1)
                self._bump("fanout_writes_avoided", len(followers))
            else:
                targets = followers + [author]  # author sees own posts
                self._db.executemany(
                    "INSERT OR IGNORE INTO timeline VALUES (?, ?)",
                    [(user, post_id) for user in targets])
                writes = len(targets)
                self._bump("fanout_writes", writes)
        return {"id": post_id, "author": author, "text": text,
                "fanned_out": not celebrity, "fanout_writes": writes}

    # -- reads ----------------------------------------------------------
    def feed(self, user, cursor=None, limit=20):
        """Newest-first page merging the materialized timeline with
        non-fanned (celebrity) posts from followees and self. UNION
        dedups posts present in both. Keyset cursor = last post id
        seen, so pages stay stable while new posts arrive."""
        if not isinstance(limit, int) or not 1 <= limit <= MAX_LIMIT:
            raise ValueError(f"limit must be an integer 1..{MAX_LIMIT}")
        before = decode_cursor(cursor) if cursor else None
        with self._lock:
            self._require_user(user)
            rows = self._db.execute(
                """
                SELECT id, author, text, created_at FROM (
                    SELECT p.id, p.author, p.text, p.created_at
                    FROM timeline t JOIN posts p ON p.id = t.post_id
                    WHERE t.user = :user
                      AND (:before IS NULL OR p.id < :before)
                    UNION
                    SELECT p.id, p.author, p.text, p.created_at
                    FROM posts p
                    WHERE p.fanned_out = 0
                      AND (:before IS NULL OR p.id < :before)
                      AND p.author IN (
                          SELECT followee FROM follows
                          WHERE follower = :user
                          UNION SELECT :user)
                ) ORDER BY id DESC LIMIT :lim
                """,
                {"user": user, "before": before, "lim": limit + 1}).fetchall()
        items = [{"id": r[0], "author": r[1], "text": r[2],
                  "created_at": r[3]} for r in rows[:limit]]
        next_cursor = (encode_cursor(items[-1]["id"])
                       if len(rows) > limit else None)
        return {"user": user, "items": items, "next_cursor": next_cursor}

    def stats(self):
        with self._lock:
            count = lambda sql: self._db.execute(sql).fetchone()[0]
            meta = dict(self._db.execute("SELECT key, value FROM meta"))
            return {
                "users": count("SELECT COUNT(*) FROM users"),
                "posts": count("SELECT COUNT(*) FROM posts"),
                "timeline_rows": count("SELECT COUNT(*) FROM timeline"),
                "celebrity_threshold": self.threshold,
                "celebrity_posts": meta.get("celebrity_posts", 0),
                "fanout_writes": meta.get("fanout_writes", 0),
                "fanout_writes_avoided": meta.get("fanout_writes_avoided", 0),
            }


def make_handler(service):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def _send(self, status, body):
            data = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def _body(self):
            length = int(self.headers.get("Content-Length", 0))
            if length <= 0 or length > 8192:
                raise ValueError("body must be JSON, at most 8192 bytes")
            payload = json.loads(self.rfile.read(length))
            if not isinstance(payload, dict):
                raise ValueError("body must be a JSON object")
            return payload

        def do_GET(self):
            parsed = urlparse(self.path)
            try:
                if parsed.path == "/health":
                    return self._send(200, {"status": "ok"})
                if parsed.path == "/stats":
                    return self._send(200, service.stats())
                if parsed.path.startswith("/feed/"):
                    user = unquote(parsed.path[len("/feed/"):])
                    query = parse_qs(parsed.query)
                    raw_limit = query.get("limit", ["20"])[0]
                    try:
                        limit = int(raw_limit)
                    except ValueError:
                        raise ValueError("limit must be an integer")
                    return self._send(200, service.feed(
                        user, query.get("cursor", [None])[0], limit))
            except NotFound as exc:
                return self._send(404, {"error": str(exc)})
            except ValueError as exc:
                return self._send(400, {"error": str(exc)})
            return self._send(404, {"error": "not found"})

        def do_POST(self):
            path = urlparse(self.path).path
            try:
                payload = self._body()
                if path == "/users":
                    user = payload.get("id") or payload.get("user")
                    return self._send(201, service.create_user(user))
                if path == "/follow":
                    return self._send(200, service.follow(
                        payload.get("follower"), payload.get("followee")))
                if path == "/unfollow":
                    return self._send(200, service.unfollow(
                        payload.get("follower"), payload.get("followee")))
                if path == "/posts":
                    return self._send(201, service.post(
                        payload.get("author"), payload.get("text")))
            except NotFound as exc:
                return self._send(404, {"error": str(exc)})
            except Conflict as exc:
                return self._send(409, {"error": str(exc)})
            except (ValueError, json.JSONDecodeError) as exc:
                return self._send(400, {"error": str(exc)})
            return self._send(404, {"error": "not found"})

    return Handler


def make_server(port, service=None):
    return ThreadingHTTPServer(("127.0.0.1", port),
                               make_handler(service or FeedService()))


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8005"))
    print(f"news-feed-service listening on http://127.0.0.1:{port}")
    make_server(port).serve_forever()
