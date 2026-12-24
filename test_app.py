import json
import threading
import unittest
import urllib.request

from app import Conflict, FeedService, NotFound, make_server


class FeedTest(unittest.TestCase):
    def setUp(self):
        # Threshold 3: an author with >= 3 followers is a celebrity.
        self.svc = FeedService(":memory:", celebrity_threshold=3,
                               backfill_limit=3)
        for user in ("alice", "bob", "carol", "dave", "star"):
            self.svc.create_user(user)

    def make_celebrity(self, author="star"):
        for follower in ("alice", "bob", "carol"):
            self.svc.follow(follower, author)

    def feed_ids(self, user, **kwargs):
        return [item["id"] for item in self.svc.feed(user, **kwargs)["items"]]

    def test_normal_post_fans_out_to_followers(self):
        self.svc.follow("alice", "bob")
        result = self.svc.post("bob", "hello")
        self.assertTrue(result["fanned_out"])
        self.assertEqual(result["fanout_writes"], 2)  # alice + bob himself
        self.assertEqual(self.feed_ids("alice"), [result["id"]])
        self.assertEqual(self.feed_ids("bob"), [result["id"]])  # own post
        self.assertEqual(self.feed_ids("carol"), [])  # not following

    def test_celebrity_post_skips_timeline_but_appears_via_merge(self):
        self.make_celebrity()
        before = self.svc.stats()["timeline_rows"]
        result = self.svc.post("star", "big news")
        self.assertFalse(result["fanned_out"])
        self.assertEqual(result["fanout_writes"], 0)
        stats = self.svc.stats()
        self.assertEqual(stats["timeline_rows"], before)  # zero new rows
        self.assertEqual(stats["celebrity_posts"], 1)
        self.assertEqual(stats["fanout_writes_avoided"], 3)
        self.assertEqual(self.feed_ids("alice"), [result["id"]])
        self.assertEqual(self.feed_ids("dave"), [])  # not following star

    def test_merged_ordering_across_both_sources(self):
        self.make_celebrity()
        self.svc.follow("alice", "bob")
        ids = [self.svc.post("bob", "n1")["id"],
               self.svc.post("star", "c1")["id"],
               self.svc.post("bob", "n2")["id"],
               self.svc.post("star", "c2")["id"]]
        self.assertEqual(self.feed_ids("alice"), list(reversed(ids)))

    def test_cursor_pagination_walks_all_exactly_once(self):
        self.make_celebrity()
        self.svc.follow("alice", "bob")
        expected = []
        for i in range(7):
            author = "star" if i % 2 else "bob"
            expected.append(self.svc.post(author, f"post {i}")["id"])
        seen, cursor = [], None
        while True:
            page = self.svc.feed("alice", cursor=cursor, limit=3)
            seen += [item["id"] for item in page["items"]]
            cursor = page["next_cursor"]
            if cursor is None:
                break
        self.assertEqual(seen, list(reversed(expected)))
        self.assertEqual(len(seen), len(set(seen)))

    def test_no_duplicate_when_post_in_both_sources(self):
        # Star posts as celebrity (merge-only), then dave follows and the
        # bounded backfill also puts it in dave's timeline: still once.
        self.make_celebrity()
        post_id = self.svc.post("star", "both sources")["id"]
        self.svc.follow("dave", "star")
        self.assertEqual(self.feed_ids("dave"), [post_id])

    def test_follow_backfills_recent_posts_bounded(self):
        ids = [self.svc.post("bob", f"old {i}")["id"] for i in range(5)]
        result = self.svc.follow("alice", "bob")  # backfill_limit=3
        self.assertEqual(result["backfilled"], 3)
        self.assertEqual(self.feed_ids("alice"), list(reversed(ids[-3:])))
        # Re-follow is a no-op, no extra backfill.
        self.assertEqual(self.svc.follow("alice", "bob")["backfilled"], 0)

    def test_unfollow_removes_fanned_and_merged(self):
        self.make_celebrity()
        self.svc.follow("alice", "bob")
        self.svc.post("bob", "normal")
        self.svc.post("star", "celebrity")
        self.assertEqual(len(self.feed_ids("alice")), 2)
        removed = self.svc.unfollow("alice", "bob")
        self.assertEqual(removed["removed"], 1)
        self.svc.unfollow("alice", "star")
        self.assertEqual(self.feed_ids("alice"), [])

    def test_author_crossing_threshold(self):
        self.svc.follow("alice", "star")
        early = self.svc.post("star", "before fame")  # 1 follower: fan-out
        self.assertTrue(early["fanned_out"])
        self.svc.follow("bob", "star")
        self.svc.follow("carol", "star")  # now 3 followers = celebrity
        late = self.svc.post("star", "after fame")
        self.assertFalse(late["fanned_out"])
        self.assertEqual(self.feed_ids("alice"), [late["id"], early["id"]])

    def test_validation_errors(self):
        with self.assertRaises(ValueError):
            self.svc.follow("alice", "alice")  # self-follow
        with self.assertRaises(NotFound):
            self.svc.follow("alice", "ghost")
        with self.assertRaises(NotFound):
            self.svc.post("ghost", "hi")
        with self.assertRaises(NotFound):
            self.svc.feed("ghost")
        with self.assertRaises(ValueError):
            self.svc.post("alice", "   ")  # empty text
        with self.assertRaises(ValueError):
            self.svc.post("alice", "x" * 501)  # oversize text
        with self.assertRaises(ValueError):
            self.svc.feed("alice", cursor="not-a-cursor!!")
        with self.assertRaises(ValueError):
            self.svc.feed("alice", limit=0)
        with self.assertRaises(ValueError):
            self.svc.feed("alice", limit=51)
        with self.assertRaises(Conflict):
            self.svc.create_user("alice")
        with self.assertRaises(ValueError):
            self.svc.create_user("bad name!")

    def test_concurrent_posts_do_not_corrupt_feed(self):
        self.make_celebrity()
        self.svc.follow("alice", "bob")
        errors = []

        def post_many(author):
            try:
                for i in range(10):
                    self.svc.post(author, f"{author} {i}")
            except Exception as exc:  # noqa: BLE001 - collected for assert
                errors.append(exc)

        threads = [threading.Thread(target=post_many, args=(a,))
                   for a in ("bob", "star", "bob", "star")]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])
        seen, cursor = [], None
        while True:
            page = self.svc.feed("alice", cursor=cursor, limit=50)
            seen += [item["id"] for item in page["items"]]
            cursor = page["next_cursor"]
            if cursor is None:
                break
        self.assertEqual(len(seen), 40)
        self.assertEqual(len(seen), len(set(seen)))  # no dupes
        self.assertEqual(seen, sorted(seen, reverse=True))  # newest first


class HttpTest(unittest.TestCase):
    def test_http_flow_and_errors(self):
        server = make_server(0, FeedService(":memory:", celebrity_threshold=2))
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = f"http://127.0.0.1:{server.server_address[1]}"

        def call(method, path, body=None):
            req = urllib.request.Request(
                base + path, method=method,
                data=json.dumps(body).encode() if body is not None else None,
                headers={"Content-Type": "application/json"})
            try:
                with urllib.request.urlopen(req) as resp:
                    return resp.status, json.loads(resp.read())
            except urllib.error.HTTPError as exc:
                return exc.code, json.loads(exc.read())

        try:
            self.assertEqual(call("GET", "/health")[1], {"status": "ok"})
            self.assertEqual(call("POST", "/users", {"id": "amy"})[0], 201)
            self.assertEqual(call("POST", "/users", {"id": "amy"})[0], 409)
            call("POST", "/users", {"id": "ben"})
            self.assertEqual(
                call("POST", "/follow",
                     {"follower": "amy", "followee": "amy"})[0], 400)
            self.assertEqual(
                call("POST", "/follow",
                     {"follower": "amy", "followee": "ghost"})[0], 404)
            call("POST", "/follow", {"follower": "amy", "followee": "ben"})
            status, post = call("POST", "/posts",
                                {"author": "ben", "text": "hi amy"})
            self.assertEqual(status, 201)
            status, feed = call("GET", "/feed/amy?limit=10")
            self.assertEqual([i["id"] for i in feed["items"]], [post["id"]])
            self.assertEqual(call("GET", "/feed/amy?cursor=junk")[0], 400)
            self.assertEqual(call("GET", "/feed/ghost")[0], 404)
            self.assertEqual(call("GET", "/stats")[1]["posts"], 1)
        finally:
            server.shutdown()
            server.server_close()


if __name__ == "__main__":
    unittest.main()
