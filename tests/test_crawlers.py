"""Unit tests cho parser/fallback của crawler, không gọi Internet."""
import os
import sys

ROOT = os.path.join(os.path.dirname(__file__), "..")
sys.path.insert(0, os.path.join(ROOT, "crawler"))
sys.path.insert(0, os.path.join(ROOT, "shared"))

import src_youtube  # noqa: E402
import src_spotify
from pathlib import Path


def test_kworb_preserves_native_period_and_country():
    import pytest
    archive = Path(ROOT) / 'out/country-feasibility-20261007T154533Z/http/spotify_kworb_vn.html'
    if not archive.exists():
        pytest.skip('Optional local crawl archive is not checked into Git')
    class Response:
        text = archive.read_text(encoding='utf-8')
        def raise_for_status(self):
            pass
    class Session:
        def get(self, *args, **kwargs):
            return Response()
    rows = [r for _, _, r in src_spotify.crawl_kworb_daily(Session(), 1000, 'vn')]
    assert len(rows) == 200
    assert {r['rank'] for r in rows} == set(range(1,201))
    assert all(r['source_period']=='2026-10-05' and r['chart_scope']=='VN' and r['chart_size']==200 for r in rows)


class _Response:
    status_code = 200
    text = ""

    def json(self):
        return {
            "items": [{
                "id": "video-1",
                "snippet": {
                    "title": "DATG MUSIC | BÀI MỚI | OFFICIAL MUSIC VIDEO",
                    "channelTitle": "DatG Music",
                    "publishedAt": "2026-10-01T01:02:03Z",
                    "thumbnails": {"high": {"url": "https://img.example/high.jpg"}},
                },
                "contentDetails": {"duration": "PT3M42S"},
                "statistics": {"viewCount": "123456", "likeCount": "789"},
            }]
        }


class _Session:
    def get(self, url, params=None, timeout=None):
        assert url == "https://www.googleapis.com/youtube/v3/videos"
        assert params["chart"] == "mostPopular"
        assert params["videoCategoryId"] == "10"
        assert params["regionCode"] == "VN"
        return _Response()


def test_youtube_duration_parser():
    assert src_youtube._duration_seconds("PT3M42S") == 222
    assert src_youtube._duration_seconds("PT1H2M3S") == 3723
    assert src_youtube._duration_seconds("P1DT2S") == 86402
    assert src_youtube._duration_seconds(None) is None


def test_youtube_data_api_fallback_mapping():
    rows = src_youtube._api_popular_music(_Session(), "test-key")
    chart_id, video_id, track, views, meta = rows[0]
    assert chart_id == "youtube_most_popular_music_vn"
    assert video_id == "video-1"
    assert track["title"] == "BÀI MỚI"
    assert track["artists"] == ["DatG"]
    assert track["duration_s"] == 222
    assert track["release_date"] == "2026-10-01"
    assert views == "123456"
    assert meta["_total_plays"] == 123456
    assert meta["_total_likes"] == 789


def test_youtube_label_title_extracts_performers():
    title, artists = src_youtube._api_title_artists(
        "TRỄ GIỜ CƠM - Quang Hùng MasterD, WEAN, Sơn.K | TINH HÀ SAY HI", "Vie Channel -")
    assert title == "TRỄ GIỜ CƠM"
    assert artists == ["Quang Hùng MasterD", "WEAN", "Sơn.K"]
    title, artists = src_youtube._api_title_artists(
        "CONGB - chờ chút... | TINH HÀ SAY HI", "Vie Channel -")
    assert title == "chờ chút..."
    assert artists == ["CONGB"]


def test_youtube_chart_falls_back_with_api_key(monkeypatch):
    monkeypatch.setenv("YOUTUBE_API_KEY", "test-key")
    monkeypatch.setattr(src_youtube, "_internal_chart_videos", lambda _: (_ for _ in ()).throw(RuntimeError("429")))
    monkeypatch.setattr(src_youtube, "_api_popular_music", lambda _, __: ["fallback"])
    assert src_youtube.chart_videos(object()) == ["fallback"]


def test_comment_candidates_respect_total_limit(monkeypatch):
    monkeypatch.delenv("YOUTUBE_API_KEY", raising=False)
    monkeypatch.setenv("YT_COMMENT_VIDEOS", "2")
    monkeypatch.setenv("YT_COMMENT_ZING_EXTRA", "true")
    monkeypatch.setattr(src_youtube, "chart_videos", lambda _: (_ for _ in ()).throw(RuntimeError("429")))
    monkeypatch.setattr(src_youtube, "_zing_candidates", lambda _: [
        {"track_key": f"song-{i}__artist", "title": f"Song {i}", "artists": ["Artist"]}
        for i in range(5)
    ])
    searched = []

    def no_result(_, query):
        searched.append(query)
        return None

    monkeypatch.setattr(src_youtube, "search_video", no_result)
    assert list(src_youtube.crawl_comments(object(), 1_000)) == []
    assert len(searched) == 2


def test_kworb_strips_html_tags_in_counts_and_movement():
    html_doc = (
        '<span class="pagetitle">2026/10/01</span><tbody><tr>'
        '<td><span>1</span></td><td><span>+2</span></td><td></td>'
        '<td><a href="../artist/a.html">Artist</a> - <a href="../track/trk1.html">Song &amp; One</a></td>'
        '<td></td><td></td><td><span data-value="999">1,234</span></td>'
        '</tr></tbody>'
    )

    class Response:
        text = html_doc

        def raise_for_status(self):
            pass

    class Session:
        def get(self, *args, **kwargs):
            return Response()

    rows = [r for _, _, r in src_spotify.crawl_kworb_daily(Session(), 1000, "vn")]
    assert len(rows) == 1
    assert rows[0]["previous_rank"] == 3
    assert rows[0]["metric_value"] == 1234.0


def test_trends_emits_anchor_when_first_group_fails(monkeypatch):
    import src_trends

    cands = [{"track_key": f"s{i}__a", "title": f"S{i}", "artists": ["A"], "query": f"q{i}"} for i in range(6)]
    monkeypatch.setattr(src_trends, "candidates", lambda *_: cands)
    monkeypatch.setattr(src_trends.time, "sleep", lambda *_: None)

    class FakeClient:
        calls = 0

        def compare_by_region(self, queries):
            FakeClient.calls += 1
            if FakeClient.calls <= 2:
                return [{"hasData": [i == 0 for i in range(len(queries))]} for _ in range(1)]
            if FakeClient.calls == 3:
                raise RuntimeError("group 0 temporary failure")
            return [
                {"geoCode": "VN-HN", "geoName": "Ha Noi", "value": [100] + [50] * (len(queries) - 1),
                 "hasData": [True] * len(queries)},
                {"geoCode": "VN-SG", "geoName": "HCM", "value": [100], "hasData": [True]},  # mismatched length -> skipped
            ]

    monkeypatch.setattr(src_trends, "TrendsClient", FakeClient)
    recs = [r for _, _, r in src_trends.crawl_trends(object(), 1_790_000_000_000)]
    assert any(r["is_anchor"] and r["track_key"] == "s0__a" for r in recs)
    assert all(r["geo_code"] == "VN-HN" for r in recs)


def test_youtube_comments_deduplicates_videos_and_comment_ids(monkeypatch):
    monkeypatch.delenv("YOUTUBE_API_KEY", raising=False)
    monkeypatch.setenv("YT_COMMENT_VIDEOS", "5")
    monkeypatch.setenv("YT_COMMENT_ZING_EXTRA", "true")
    tr = {"track_key": "song__artist", "title": "Song", "artists": ["Artist"]}
    monkeypatch.setattr(src_youtube, "chart_videos", lambda _: [("youtube_top_tracks_vn", "vid-1", tr, "100", {"currentPosition": 1})])
    monkeypatch.setattr(src_youtube, "_zing_candidates", lambda _: [{"track_key": "song-dup__artist", "title": "Song", "artists": ["Artist"]}])
    monkeypatch.setattr(src_youtube, "search_video", lambda *_: "vid-1")
    monkeypatch.setattr(src_youtube.time, "sleep", lambda *_: None)

    scrape_calls = []

    def fake_scrape(vid, max_n, since_ms, sort="recent"):
        scrape_calls.append((vid, sort))
        yield {"comment_id": "c-1", "text": "hello", "like_count": 1, "published_ms": 1000, "is_reply": False, "author_hash": "h1"}
        yield {"comment_id": "c-2" if sort == "recent" else "c-1", "text": "world", "like_count": 0, "published_ms": 2000, "is_reply": False, "author_hash": "h2"}

    monkeypatch.setattr(src_youtube, "_scrape_comments", fake_scrape)
    recs = [r for _, _, r in src_youtube.crawl_comments(object(), 1_000_000)]
    assert scrape_calls == [("vid-1", "popular"), ("vid-1", "recent")]
    assert [r["comment_id"] for r in recs] == ["c-1", "c-2"]
