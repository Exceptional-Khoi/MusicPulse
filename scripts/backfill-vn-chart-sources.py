#!/usr/bin/env python3
"""Collect a VN chart-history pilot locally before any cloud publication."""
import argparse
from datetime import datetime, timezone
from hashlib import sha256
from html import unescape
import json
from pathlib import Path
import re
import runpy
import sys
from urllib.parse import urljoin, urlsplit

import requests

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / module) for module in ("crawler", "serving", "shared")]
from common import chart_entry, track_fields
from insights import complete
from src_zing import BASE as ZING, ZingClient, _track, weekly_chart_period

history = runpy.run_path(str(ROOT / "scripts" / "backfill-dashboard-history.py"))
TOP = history["TOP"]
CHARTIVE = "https://chartive.adaptivemind.tech"
CHARTS = {
    "apple_music_chartive": ("apple_music", "apple-music-top-songs-vn", "song"),
    "youtube_chartive": ("youtube", "youtube-most-popular-music-vn", "video"),
}
ZING_WEEKS = {46: "2026-11-15", 47: "2026-11-22", 48: "2026-11-29"}


def edition_rows(page, provider, day):
    source, slug, entity = CHARTS[provider]
    selected = re.findall(r'<option value="(\d{4}-\d{2}-\d{2})" selected="">', page)
    if selected != [day]:
        raise ValueError("Archive response does not confirm the requested date")
    table = re.search(r'<table\b.*?</table>', page, re.S)
    if not table or not re.search(r'<caption\b[^>]*>', table[0]):
        raise ValueError("Missing ranked archive table")
    rows = []
    for row in re.findall(r'<tr\b[^>]*>(.*?)</tr>', table[0], re.S):
        rank = re.search(r'<td class="rank-cell">(\d+)', row)
        if not rank or int(rank[1]) > TOP:
            continue
        image = re.search(r'<img[^>]+src="([^"]+)"', row)
        title = re.search(rf'<a class="entity-name" href="(/{entity}/[^"]+)">([^<]+)</a>', row)
        artist = re.search(r'<a class="entity-sub"[^>]*>([^<]+)</a>', row)
        if not title or not artist:
            raise ValueError("Ranked row lacks a title or artist")
        thumbnail = unescape(image[1]) if image else None
        if source == "youtube":
            path = urlsplit(thumbnail or "").path
            video = re.fullmatch(r'/vi/([A-Za-z0-9_-]{11})/[^/]+', path)
            if not video or urlsplit(thumbnail).hostname != "i.ytimg.com":
                raise ValueError("YouTube row lacks a confirmed video ID")
            identifier = video[1]
            link = f"https://www.youtube.com/watch?v={identifier}"
        else:
            # Chartive does not expose Apple platform IDs on the edition page.
            identifier = "chartive:" + title[1].rsplit("/", 1)[-1]
            link = urljoin(CHARTIVE, title[1])
        track = track_fields(unescape(title[2]), unescape(artist[1]), source,
                             platform_id=identifier, url=link, thumbnail=thumbnail)
        rows.append((int(rank[1]), track))
    return rows


def write_capture(output, provider, day, edition, url, raw, ranked, now_ms, chart_id, extra=None):
    if [rank for rank, _ in ranked] != list(range(1, TOP + 1)):
        raise ValueError("Expected contiguous ranks 1–20")
    raw_path = output / "source" / f"{provider}-{day}.raw"
    raw_path.parent.mkdir(parents=True, exist_ok=True)
    history["atomic_bytes"](raw_path, raw)
    evidence = {"url": url, "sha256": sha256(raw).hexdigest(), "fetched_ms": now_ms,
                "file": raw_path.relative_to(output).as_posix()}
    rows = []
    for rank, track in ranked:
        row = chart_entry(chart_id, now_ms, rank, TOP, track)
        row.update(data_provider=provider, country_code="VN", period_type=edition,
                   source_period=day, source_url=url, source_evidence=evidence,
                   snapshot_id=f"{chart_id}@{day}")
        row.update(extra or {})
        rows.append(row)
    if not complete(rows):
        raise ValueError("Duplicate or incomplete Top 20")
    entry = history["status"](provider, "VN", (extra or {}).get("chart_period_start", day),
                              day, edition, url, "SUCCESS", "Dated source and complete Top 20 verified.")
    entry.update(verified_source_period=day, valid_records=TOP, snapshot_complete=True,
                 source_evidence=evidence)
    history["write_capture"](output, entry, rows)
    return entry


def fetch_chartive(fetch, output, provider, day):
    _, slug, _ = CHARTS[provider]
    url = f"{CHARTIVE}/charts/{slug}?date={day}"
    cache = output / "source" / f"{provider}-{day}.raw"
    if not cache.exists():
        cache.parent.mkdir(parents=True, exist_ok=True)
        history["atomic_bytes"](cache, fetch(url))
    now_ms = int(cache.stat().st_mtime * 1000)
    raw = cache.read_bytes()
    ranked = edition_rows(raw.decode("utf-8"), provider, day)
    return write_capture(output, provider, day, "daily", url, raw, ranked, now_ms,
                         f"{slug.replace('-', '_')}_chartive_top20")


def fetch_zing(client, output, source_id, week, day):
    chart = client.week_chart(source_id, week, 2026)
    period = weekly_chart_period(chart)
    if chart.get("country") != "vn" or chart.get("type") != "song" or period.get("source_period") != day:
        raise ValueError("Zing response does not confirm the requested VN song chart week")
    # Metadata, including chart period, is taken from the response for this week.
    raw = json.dumps(chart, ensure_ascii=False).encode()
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    ranked = [(rank, _track(item)) for rank, item in enumerate(chart["items"][:TOP], 1)]
    url = f"{ZING}/api/v2/page/get/week-chart?id={source_id}&week={week}&year=2026"
    return write_capture(output, "zing", day, "weekly", url, raw, ranked, now_ms,
                         "zing_week_vn_top20", period)


def reuse_spotify(archive, output, days):
    origin = json.loads((archive / "manifest.json").read_text(encoding="utf-8"))
    for entry in origin["entries"]:
        if (entry["source"], entry["country"], entry["period_type"], entry["status"]) != (
                "spotify_kworb", "VN", "daily", "SUCCESS") or entry["requested_period"] not in days:
            continue
        day = entry["requested_period"]
        relative = Path("spotify_kworb") / f"VN-daily-{day}.jsonl"
        if Path(entry["file"]) != relative:
            raise ValueError("Unexpected Spotify capture path")
        raw = (archive / relative).read_bytes()
        if sha256(raw).hexdigest() != entry["sha256"]:
            raise ValueError("Spotify archive checksum mismatch")
        rows = [json.loads(line)["value"] for line in raw.splitlines()]
        if len(rows) != TOP or not complete(rows) or any(r["source_period"] != day for r in rows):
            raise ValueError("Spotify archive does not establish the requested Top 20")
        target = output / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        history["atomic_bytes"](target, raw)
        yield dict(entry, kafka_status="NOT_SENT", hdfs_status="NOT_INGESTED",
                   reason="Reused verified local capture. Cloud presence has not been inventoried for this plan.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--spotify-archive", type=Path, required=True)
    args = parser.parse_args()
    output = args.output
    output.mkdir(parents=True, exist_ok=True)
    first, last = history["PILOT"], history["END"]
    days = history["dates"](first, last)
    entries = list(reuse_spotify(args.spotify_archive, output, days))
    fetch = history["Fetch"](20, 0.6)
    for provider, (_, slug, _) in CHARTS.items():
        for day in days:
            try:
                entry = fetch_chartive(fetch, output, provider, day)
            except (ValueError, OSError, RuntimeError) as error:
                url = f"{CHARTIVE}/charts/{slug}?date={day}"
                entry = history["status"](provider, "VN", day, day, "daily", url, "FAILED", str(error))
            entries.append(entry)
    with requests.Session() as session:
        client = ZingClient(session)
        current = client.chart_home()["weekChart"]["vn"]
        path = current.get("link", "")
        chart_id = re.search(r"/([A-Za-z0-9]+)\.html$", path)
        if not chart_id:
            raise ValueError("Zing did not provide a VN weekly chart ID")
        for week, day in ZING_WEEKS.items():
            try:
                entry = fetch_zing(client, output, chart_id[1], week, day)
            except (ValueError, KeyError, RuntimeError, requests.RequestException) as error:
                entry = history["status"]("zing", "VN", day, day, "weekly", ZING, "FAILED", type(error).__name__)
            entries.append(entry)
    for provider in ("youtube_kworb", "itunes_rss", "apple_music_rss"):
        for day in days:
            url = (history["kworb_url"](provider, "VN", "daily") if provider == "youtube_kworb"
                   else history["DAILY_FEEDS"][provider].format(market="vn"))
            entries.append(history["status"](provider, "VN", day, day, "daily", url, "UNSUPPORTED",
                                             "Current feed exposes no date selector for these past editions."))
    manifest = output / "manifest.json"
    manifest.write_text(json.dumps(dict(start=history["START"], pilot_start=first, end=last,
                                        stage="pilot", market="VN", entries=entries),
                                   indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"Manifest SHA-256: {sha256(manifest.read_bytes()).hexdigest()}")


if __name__ == "__main__":
    main()
