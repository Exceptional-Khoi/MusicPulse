import json
from pathlib import Path
import runpy

import pytest

BACKFILL = runpy.run_path(str(Path(__file__).resolve().parents[1] / 'scripts/backfill-dashboard-history.py'))


def test_campaign_scope_and_week_labels():
    rows = BACKFILL['make_plan']({})
    selected = [r for r in rows if r['source'] == 'spotify_kworb' and r['country'] == 'VN']
    daily = [r['requested_period'] for r in selected if r['period_type'] == 'daily']
    assert (len(set(daily)), daily[0], daily[-1]) == (30, '2026-11-05', '2026-12-04')
    assert [(r['requested_start'], r['requested_period']) for r in selected
            if r['period_type'] == 'weekly'] == [
                ('2026-11-06', '2026-11-12'), ('2026-11-13', '2026-11-19'),
                ('2026-11-20', '2026-11-26'), ('2026-11-27', '2026-12-03')]
    assert {r['source'] for r in rows} == {
        'spotify_kworb', 'youtube_kworb', 'youtube_charts', 'zing', 'apple_music_rss', 'itunes_rss'}
    assert all(r['verified_source_period'] is None for r in rows)


def test_kworb_heading_defines_source_period_and_distinguishes_weekly():
    title = '<span class="pagetitle">Spotify Weekly Chart - Vietnam - 2026/12/03 | <a href="vn_weekly_totals.html">Totals</a></span>'
    body = ''.join(f'<tr><td>{rank}</td><td></td><td><a href="../artist/x">Artist</a>'
                   f'<a href="../track/{rank:022d}.html">Song {rank}</a></td>'
                   '<td></td><td></td><td></td><td>1,234</td></tr>' for rank in range(1, 21))
    page = title + '<tbody>' + body + '</tbody>'
    rows = BACKFILL['spotify_page'](page, 'VN', 'weekly', 456)
    assert {r['source_period'] for r in rows} == {'2026-12-03'}
    assert {r['crawled_ms'] for r in rows} == {456}
    assert len(rows) == 20 and {r['metric_value'] for r in rows} == {1234}
    with pytest.raises(ValueError):
        BACKFILL['spotify_page'](page, 'VN', 'daily', 456)
    with pytest.raises(ValueError):
        BACKFILL['spotify_page'](page.replace('<td>20</td>', '<td>19</td>'), 'VN', 'weekly', 456)


def test_incomplete_pilot_blocks_expansion(tmp_path):
    proof = tmp_path / 'spark.json'
    proof.write_text(json.dumps({'verified_stage': 'pilot', 'spark_version': '3.5.9',
                                 'requested_vn_days': BACKFILL['dates']('2026-11-28', '2026-12-04'),
                                 'complete_vn_daily_series': []}), encoding='utf8')
    with pytest.raises(ValueError, match='pilot'):
        BACKFILL['verify_gate'](proof, 'full-vn')


def test_campaign_reads_current_markets_and_only_counts_verified_periods(monkeypatch):
    monkeypatch.setenv('COUNTRY_MARKETS', ' VN, fr, KR,fr ')
    markets = BACKFILL['all_markets']()
    assert markets == ('VN', 'FR', 'KR')
    rows = BACKFILL['make_plan']({}, markets)
    assert {r['country'] for r in rows} == set(markets)
    assert sum(r['country'] == 'FR' and r['source'] == 'spotify_kworb' for r in rows) == 34
    assert BACKFILL['country_coverage'](markets, rows)['configured'] == 3
    assert BACKFILL['country_coverage'](markets, rows)['with_verified_requested_periods'] == 0
