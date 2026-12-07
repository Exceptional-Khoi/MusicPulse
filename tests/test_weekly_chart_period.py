from pathlib import Path
import sys
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "crawler"))
import src_zing


@pytest.mark.parametrize("year,week,start,end,expected", [
    (2026, 48, "23/11", "29/11", "2026-11-29"),
    (2025, 1, "30/12", "05/01", "2025-01-05"),
    (2026, 48, "23/11", None, None),
    (2026, 48, "23/11", "30/11", None),
    (2026, 54, "01/01", "07/01", None),
])
def test_zing_period_requires_source_metadata(year, week, start, end, expected):
    period = src_zing.weekly_chart_period(
        {"year": year, "week": week, "startDate": start, "endDate": end})

    assert period.get("source_period") == expected
    if expected is not None:
        assert period["period_type"] == "weekly"
        assert period["chart_period_end"] == expected


def test_zing_keeps_weekly_source_period_separate_from_realtime(monkeypatch):
    track = {"encodeId": "ABC", "title": "Bài thử", "artistsNames": "Nghệ sĩ"}
    explicit_week = {"year": 2026, "week": 48, "startDate": "23/11",
                     "endDate": "29/11", "items": [track]}
    snapshot = {"RTChart": {"items": [track]}, "weekChart": {"vn": explicit_week}}
    monkeypatch.setattr(src_zing, "ZingClient",
                        lambda session: SimpleNamespace(chart_home=lambda: snapshot))
    monkeypatch.setenv("ZING_SONG_INFO_LIMIT", "0")
    rows = {row["chart_id"]: row for _, _, row in src_zing.crawl_charts(None, 1796544000000)}

    assert rows["zing_week_vn"]["source_period"] == "2026-11-29"
    assert rows["zing_week_vn"]["chart_period_start"] == "2026-11-23"
    assert rows["zing_week_vn"]["crawled_ms"] == 1796544000000
    assert "source_period" not in rows["zing_realtime"]
