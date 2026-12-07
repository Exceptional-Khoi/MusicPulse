"""Generate synthetic listening events from a Kafka or JSONL track catalog.

Use only for load testing or synthetic history development.
"""
import argparse
import json
import logging
import math
import os
import random
import socket
import sys
import time
import uuid

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "shared"))

from common import TOPIC_CHARTS, TOPIC_EVENTS, TOPIC_PLAYLISTS, make_sink, now_ms, setup_logging  # noqa: E402
from textnorm import GENRE_BUCKETS, genre_bucket  # noqa: E402

log = logging.getLogger("simulator")

# Hệ số hoạt động theo giờ trong ngày (giờ VN) - cao điểm 20h-23h
HOURLY = [0.25, 0.15, 0.1, 0.08, 0.08, 0.15, 0.35, 0.55, 0.65, 0.6, 0.6, 0.7,
          0.8, 0.7, 0.6, 0.6, 0.65, 0.75, 0.9, 1.0, 1.15, 1.2, 1.0, 0.6]


# ------------------------------------------------------------------ catalog
class Catalog:
    def __init__(self):
        self.tracks = {}          # track_key -> dict(title, artists, genre, pop, duration_s)
        self.by_genre = {}        # genre -> [track_key]
        self.by_artist = {}       # artist -> [track_key]
        self.loaded_at = 0

    def _index(self):
        self.by_genre, self.by_artist = {}, {}
        for k, t in self.tracks.items():
            self.by_genre.setdefault(t["genre"], []).append(k)
            if t["artists"]:
                self.by_artist.setdefault(t["artists"][0], []).append(k)

    def load_from_records(self, values):
        """Dựng catalog từ bản ghi crawl thô (chart_entry / playlist_item)."""
        best = {}
        for v in values:
            k = v.get("track_key")
            if not k or v.get("record_type") not in ("chart_entry", "playlist_item"):
                continue
            pos = v.get("rank") or v.get("position") or 100
            pts = (1.0 - min(pos, 100) / 101) * (1.0 if v["record_type"] == "chart_entry" else 0.3)
            t = best.setdefault(k, dict(title=v.get("title"), artists=v.get("artists") or [], genres=set(), pop=0.0,
                                        duration_s=v.get("duration_s") or 210))
            t["genres"].update(v.get("genres") or [])
            t["pop"] = max(t["pop"], pts)
        if len(best) < 20:
            return False
        self.tracks = {k: dict(title=t["title"], artists=t["artists"], pop=0.05 + t["pop"], duration_s=t["duration_s"],
                               genre=genre_bucket(sorted(t["genres"]), t["title"], t["artists"]))
                       for k, t in best.items()}
        self._index()
        return True

    def load_from_kafka(self, bootstrap, seconds=20):
        """Đọc dữ liệu crawl từ Kafka để dựng catalog thử nghiệm."""
        from kafka import KafkaConsumer

        consumer = KafkaConsumer(TOPIC_CHARTS, TOPIC_PLAYLISTS, bootstrap_servers=bootstrap.split(","),
                                 auto_offset_reset="earliest", enable_auto_commit=False, group_id=None,
                                 consumer_timeout_ms=seconds * 1000,
                                 value_deserializer=lambda v: json.loads(v.decode("utf-8")))
        try:
            return self.load_from_records(m.value for m in consumer)
        finally:
            consumer.close()

    def refresh(self, bootstrap, force=False):
        if not force and time.time() - self.loaded_at < 600:
            return
        ok = bootstrap and self.load_from_kafka(bootstrap)
        if ok:
            self.loaded_at = time.time()
            log.info("catalog: %d tracks, %d genres", len(self.tracks), len(self.by_genre))
        elif not self.tracks:
            raise RuntimeError("catalog empty - chạy crawler trước")


# ------------------------------------------------------------------ users
class User:
    def __init__(self, uid, rng):
        self.id = uid
        self.taste = {g: math.exp(rng.gauss(0, 0.6)) for g in GENRE_BUCKETS}
        self.activity = math.exp(rng.gauss(0, 0.8))
        self.recent = []
        self.fav_artists = []

    def top_taste(self):
        return max(self.taste.values())


def pick_track(user, cat, rng):
    last = user.recent[-1] if user.recent else None
    r = rng.random()
    pool = None
    if last and r < 0.35:  # nghe tiếp bài tương tự (cùng nghệ sĩ / cùng thể loại)
        lt = cat.tracks.get(last)
        if lt:
            same_artist = cat.by_artist.get(lt["artists"][0], []) if lt["artists"] else []
            pool = same_artist if (same_artist and rng.random() < 0.4) else cat.by_genre.get(lt["genre"])
    elif r < 0.70:
        pool = list(cat.tracks)
    if not pool:  # nghe theo khẩu vị thể loại
        genres = [g for g in cat.by_genre]
        g = rng.choices(genres, weights=[user.taste.get(x, 0.3) * len(cat.by_genre[x]) ** 0.5 for x in genres])[0]
        pool = cat.by_genre[g]
    pool = [k for k in pool if k not in user.recent[-5:]] or pool
    return rng.choices(pool, weights=[cat.tracks[k]["pop"] for k in pool])[0]


def make_events(user, cat, rng, ts_ms, source="simulator"):
    key = pick_track(user, cat, rng)
    t = cat.tracks[key]
    match = user.taste.get(t["genre"], 0.3) / user.top_taste()
    dur_ms = int((t.get("duration_s") or 210) * 1000)
    skip = rng.random() < (0.45 - 0.35 * match)
    listen = int(rng.uniform(3, 28) * 1000) if skip else int(dur_ms * rng.uniform(0.8, 1.0))
    base = {"user_id": user.id, "track_key": key, "title": t["title"],
            "artists": t["artists"], "genre": t["genre"], "duration_ms": dur_ms, "source": source}
    events = [dict(base, event_id=str(uuid.uuid4()), action="skip" if skip else "play", listen_ms=listen, ts_ms=ts_ms)]
    if not skip and rng.random() < 0.05 + 0.15 * match:
        events.append(dict(base, event_id=str(uuid.uuid4()), action="like", listen_ms=0, ts_ms=ts_ms + 1000))
    user.recent = (user.recent + [key])[-20:]
    return events


def ordinal():
    host = os.getenv("HOSTNAME", socket.gethostname())
    tail = host.rsplit("-", 1)[-1]
    return int(tail) if tail.isdigit() else 0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sink", default=os.getenv("SINK", "kafka"), choices=["kafka", "stdout", "jsonl"])
    ap.add_argument("--jsonl-dir", default=os.getenv("JSONL_DIR", "./out"))
    ap.add_argument("--users", type=int, default=int(os.getenv("SIM_USERS", "300")))
    ap.add_argument("--eps", type=float, default=float(os.getenv("SIM_EVENTS_PER_SEC", "5")),
                    help="số lượt nghe mỗi giây của replica này")
    ap.add_argument("--backfill-days", type=float, default=0)
    ap.add_argument("--backfill-events", type=int, default=0)
    ap.add_argument("--catalog-jsonl", default="", help="(test cục bộ) dựng catalog từ file jsonl của crawler")
    args = ap.parse_args()
    setup_logging()

    bootstrap = os.getenv("KAFKA_BOOTSTRAP", "")
    idx = ordinal()
    rng = random.Random(1000 + idx)
    cat = Catalog()
    if args.catalog_jsonl:
        load_catalog_from_jsonl(cat, args.catalog_jsonl)
    else:
        while True:
            try:
                cat.refresh(bootstrap, force=True)
                break
            except Exception as e:  # noqa: BLE001
                log.warning("waiting for catalog: %s", e)
                time.sleep(30)
    users = [User(f"sim{idx}-{i:04d}", random.Random(f"{idx}-{i}")) for i in range(args.users)]
    weights = [u.activity for u in users]
    sink = make_sink(args.sink, bootstrap=bootstrap, directory=args.jsonl_dir)
    log.info("replica %d: %d users, %.1f events/s", idx, len(users), args.eps)

    if args.backfill_events:
        end = now_ms()
        start = end - int(args.backfill_days * 86400_000)
        for i in range(args.backfill_events):
            ts = rng.randint(start, end)
            hour = int((ts / 3600_000 + 7) % 24)  # giờ VN
            if rng.random() > HOURLY[hour] / max(HOURLY):
                continue
            u = rng.choices(users, weights=weights)[0]
            for ev in make_events(u, cat, rng, ts):
                sink.send(TOPIC_EVENTS, ev["user_id"], ev)
            if i % 20000 == 0:
                log.info("backfill %d/%d", i, args.backfill_events)
        sink.close()
        log.info("backfill done: %d events", sink.count)
        return

    last_log = time.time()
    while True:
        tick = time.time()
        hour = int((tick / 3600 + 7) % 24)
        factor = HOURLY[hour] if os.getenv("SIM_DIURNAL", "false").lower() == "true" else 1.0
        n = max(1, int(round(args.eps * factor)))
        for u in rng.choices(users, weights=weights, k=n):
            for ev in make_events(u, cat, rng, now_ms()):
                sink.send(TOPIC_EVENTS, ev["user_id"], ev)
        if time.time() - last_log > 60:
            log.info("sent %d events total", sink.count)
            last_log = time.time()
            if not args.catalog_jsonl:
                try:
                    cat.refresh(bootstrap)
                except Exception as e:  # noqa: BLE001
                    log.warning("catalog refresh failed: %s", e)
        time.sleep(max(0.0, 1.0 - (time.time() - tick)))


def load_catalog_from_jsonl(cat, path):
    def values():
        for fn in path.split(","):
            with open(fn, encoding="utf-8") as f:
                for line in f:
                    yield json.loads(line)["value"]
    cat.load_from_records(values())
    log.info("catalog from jsonl: %d tracks", len(cat.tracks))


if __name__ == "__main__":
    main()
