"""Chart, playlist and country analyses."""
from collections import Counter, defaultdict
from datetime import datetime, timezone, timedelta
from math import isfinite
import json
import hashlib
import os
import re
import unicodedata
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RETIRED_GEO_CHART = 'youtube_geo_search'
LIFECYCLE_NOTE = 'Lần đầu quan sát trong cửa sổ được chọn không phải ngày phát hành. Luật ổn định: dao động ≤3 hạng trong 3 kỳ.'
PLAYLIST_NOTE = 'Đếm playlist khác nhau đã quan sát trong khoảng chọn; gồm playlist nhỏ, chưa phân loại và bản sao BXH. Mỗi playlist ghi rõ nguồn, loại và lần thấy gần nhất; không khẳng định đây là lịch sử đầy đủ.'
COUNTRY_NOTE = 'Bài nổi bật dựa trên điểm thứ hạng trung bình của các BXH/nguồn có dữ liệu trong kỳ. Không phải thị phần lượt nghe toàn cầu; nước không có dữ liệu không được gán số 0.'



def canonical(record):
    return json.dumps(record, sort_keys=True, ensure_ascii=False, default=str)


def timestamp(r):
    value = r.get('ts_ms')
    if value is None:
        value = r.get('crawled_ms')
    if value is not None:
        try:
            if isinstance(value, bool) or not isfinite(float(value)):
                raise ValueError('Timestamp must be finite')
            return datetime.fromtimestamp(float(value) / 1000, timezone.utc)
        except (TypeError, OverflowError, OSError) as exc:
            raise ValueError('Timestamp outside supported range') from exc
    value = r.get('crawled_at') or r.get('event_time')
    if not value:
        return None
    if not isinstance(value, str):
        raise ValueError('Timestamp must be an ISO string')
    parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
    return (parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)).astimezone(timezone.utc)


def identity(r):
    # Platform IDs preserve Japanese/Thai titles without fuzzy cross-platform merges.
    return str(r.get('platform_id') or r.get('track_key') or r.get('track_id') or '')


def chart_group(r):
    return (r.get('data_provider') or r.get('source'), r.get('chart_id'),
            r.get('country_code') or r.get('chart_scope'), r.get('period_type'), r.get('source'))


def normalize(raw):
    if not isinstance(raw, dict):
        raise ValueError('Record must be a JSON object')
    r = dict(raw['value'] if isinstance(raw.get('value'), dict) else raw)
    if 'record_type' not in r and r.get('rank') and r.get('chart_id'):
        r['record_type'] = 'chart_entry'
    return r


def load_local():
    """Read explicit archives, not fabricated fixtures or arbitrary temporary files."""
    paths = list((ROOT / 'out').glob('country-*/records/*.jsonl'))
    paths += list((ROOT / 'out-test').glob('*/charts/*.jsonl'))
    paths += [ROOT / 'out' / f'music.{topic}.jsonl'
              for topic in ('charts', 'playlists', 'country-charts')]
    paths += [run / f'music.{topic}.jsonl'
              for run in (ROOT / 'out-test').glob('*') if run.is_dir()
              for topic in ('charts', 'playlists', 'country-charts')]
    extra = os.getenv('INSIGHT_DATA_DIR')
    if extra:
        paths += list(Path(extra).rglob('*.jsonl'))
    records, errors, seen = [], [], set()
    for path in sorted(path for path in set(paths) if path.is_file()):
        for n, line in enumerate(path.read_text(encoding='utf-8-sig').splitlines(), 1):
            if not line.strip():
                continue
            try:
                r = normalize(json.loads(line))
                key = json.dumps(r, sort_keys=True, ensure_ascii=False)
                if key not in seen:
                    records.append(r)
                    seen.add(key)
            except (ValueError, TypeError) as exc:
                errors.append(f'{path.name}:{n}: {type(exc).__name__}')
    return records, {'mode': 'archive', 'files': len(set(paths)), 'errors': errors,
                     'note': 'Dữ liệu lưu trữ; không tự đổi ngày cũ thành hôm nay.'}


def window(records, days, as_of=None):
    end = datetime.fromisoformat(as_of).replace(tzinfo=timezone.utc) + timedelta(days=1) if as_of else datetime.now(timezone.utc)
    start = end - timedelta(days=days)
    return [r for r in records if timestamp(r) and start <= timestamp(r) < end]


def chart_snapshots(records):
    snapshots = defaultdict(list)
    seen = set()
    invalid_snapshots = set()
    for r in records:
        if r.get('record_type') == 'chart_entry' and r.get('chart_id') != RETIRED_GEO_CHART and identity(r):
            # Crawler IDs are rounded buckets, not unique crawl executions.
            # Keep each capture intact before choosing the latest source period.
            capture = timestamp(r)
            snapshot = (chart_group(r), (r.get('source_period'), r.get('snapshot_id'), capture))
            rank, size = r.get('rank'), r.get('chart_size')
            if type(rank) is not int or rank < 1 or (size is not None and (type(size) is not int or size < rank)):
                invalid_snapshots.add(snapshot)
                continue
            # Retain a fixed-size dedup key rather than a second full JSON copy.
            fingerprint = hashlib.sha256(canonical(r).encode('utf8')).digest()
            if fingerprint in seen:
                continue
            seen.add(fingerprint)
            snapshots[snapshot].append(r)
    # Use latest entire snapshot for a source period; never union partial snapshots.
    periods = {}
    for (group, snap), rows in snapshots.items():
        incomplete = (group, snap) in invalid_snapshots
        unique = {}
        for row in rows:
            old = unique.get(identity(row))
            if old is not None and (old.get('rank'), old.get('chart_size')) != (row.get('rank'), row.get('chart_size')):
                incomplete = True
            if old is None or canonical(row) > canonical(old):
                unique[identity(row)] = row
        rows = list(unique.values())
        if incomplete:
            rows = [dict(r, _snapshot_incomplete=True) for r in rows]
        period = rows[0].get('source_period')
        key = (group, period) if period else (group, 'unknown', str(snap))
        time = max((timestamp(r) for r in rows if timestamp(r)), default=datetime.min.replace(tzinfo=timezone.utc))
        rows.sort(key=canonical)
        previous = periods.get(key)
        if (previous is None or time > previous[0]
                or (time == previous[0] and canonical(rows) > canonical(previous[1]))):
            periods[key] = (time, rows)
    # Preserve the original deterministic tie order without retaining all JSON
    # candidate strings alongside every snapshot throughout the grouping pass.
    return [rows for _, rows in sorted(periods.values(), key=lambda p: (p[0], canonical(p[1])))]


def complete(rows):
    if not rows:
        return False
    ranks = [r.get('rank') for r in rows]
    size = rows[0].get('chart_size')
    return bool(type(size) is int and size > 0 and all(r.get('chart_size') == size and not r.get('_snapshot_incomplete') for r in rows)
                and all(type(rank) is int for rank in ranks)
                and len(set(identity(r) for r in rows)) == len(rows) == size
                and set(ranks) == set(range(1, size + 1)))


def analyze_track_lifecycle(records, track_key=None):
    return lifecycle_from_snapshots(chart_snapshots(records), track_key)


def lifecycle_from_snapshots(snapshots, track_key=None):
    """Apply the lifecycle rules to ordered, selected captures."""
    groups = defaultdict(list)
    for rows in snapshots:
        if rows and rows[0].get('chart_id') != RETIRED_GEO_CHART:
            groups[chart_group(rows[0])].append(rows)
    output = []
    for group, snapshots in groups.items():
        by_track = defaultdict(list)
        for rows in snapshots:
            for r in rows:
                by_track[identity(r)].append(r)
        for track, observations in sorted(by_track.items()):
            if track_key and track_key not in (track, observations[0].get('track_key')):
                continue
            known = sorted([r for r in observations if r.get('source_period')], key=lambda r: r['source_period'])
            status, reason = 'insufficient_data', 'Chưa có ít nhất 3 kỳ nguồn xác định; thời điểm crawl không thay cho kỳ BXH.'
            if len(known) >= 3:
                ranks = [r['rank'] for r in known[-3:]]
                if ranks[0] > ranks[1] > ranks[2]:
                    status, reason = 'rising', 'Hạng tốt lên trong hai khoảng chuyển kỳ liên tiếp.'
                elif ranks[0] < ranks[1] < ranks[2]:
                    status, reason = 'falling', 'Hạng xấu đi trong hai khoảng chuyển kỳ liên tiếp.'
                elif max(ranks) - min(ranks) <= 3:
                    status, reason = 'stable', 'Ba kỳ gần nhất dao động không quá 3 hạng.'
                else:
                    status, reason = 'fluctuating', 'Hạng biến động, chưa có hướng liên tiếp.'
            if known:
                later = [rows for rows in snapshots if (rows[0].get('source_period') or '') > known[-1]['source_period']]
                if later:
                    latest = max(later, key=lambda rows: rows[0]['source_period'])
                    if complete(latest) and all(identity(r) != track for r in latest):
                        status, reason = 'left_chart', 'Không xuất hiện ở kỳ tiếp theo đã crawl đủ hạng; chỉ kết luận rời BXH này.'
            times = sorted(timestamp(r) for r in observations if timestamp(r))
            output.append({'track_id': track, 'title': observations[0].get('title'), 'source': group[4] or group[0], 'data_provider': group[0],
                           'url': observations[-1].get('url'), 'thumbnail': observations[-1].get('thumbnail'), 'artists': observations[-1].get('artists'), 'chart_id': group[1], 'country': group[2], 'best_rank': min(r['rank'] for r in observations),
                           'periods': len(known), 'observations': len(observations), 'status': status, 'reason': reason,
                           'first_observed': times[0].isoformat() if times else None,
                           'tracking_days': (times[-1] - times[0]).days if times else 0,
                           'history': [{'period': r.get('source_period'), 'rank': r['rank'],
                                        'crawled_at': timestamp(r).isoformat() if timestamp(r) else None} for r in sorted(observations, key=lambda r: str(r.get('source_period') or ''))]})
    return {'items': output, 'note': LIFECYCLE_NOTE}


def song_key(row):
    artists = row.get('artists') or []
    artist = artists[0] if isinstance(artists, list) and artists else artists
    if isinstance(row.get('title'), str) and artist:
        return (unicodedata.normalize('NFC', row['title']).strip().casefold(),
                unicodedata.normalize('NFC', str(artist)).strip().casefold())
    return (row.get('source') or '', identity(row))


def song_info(row):
    return {k: row.get(k) for k in ('title', 'artists', 'url', 'thumbnail', 'source', 'track_key')}


def playlist_link(row):
    from urllib.parse import urlsplit, quote
    supplied = row.get('playlist_url') or row.get('playlist_link')
    if isinstance(supplied, str) and urlsplit(supplied).scheme in ('http', 'https'):
        return supplied
    pid = str(row.get('playlist_id') or '')
    if row.get('source') == 'spotify' and pid:
        return 'https://open.spotify.com/playlist/' + quote(pid.removeprefix('spotify:'), safe='')
    # A Zing slug cannot be recovered reliably from an ID. Keep it unlinked until crawled.
    return None


def playlist_ranking(records):
    def capture_order(row):
        return (timestamp(row) or datetime.min.replace(tzinfo=timezone.utc), canonical(row))

    captures = defaultdict(list)
    playlist_metadata = {}
    for row in records:
        if row.get('record_type') != 'playlist_item':
            continue
        if row.get('playlist_id') and identity(row):
            captures[(row.get('source'), row['playlist_id'], timestamp(row))].append(row)
            if playlist_link(row):
                old = playlist_metadata.get((row.get('source'), row['playlist_id']))
                if old is None or capture_order(row) > capture_order(old):
                    playlist_metadata[row.get('source'), row['playlist_id']] = row
    memberships = defaultdict(dict)
    songs = {}
    for (source, playlist, _), rows in captures.items():
        observed = len({identity(r) for r in rows})
        reported = max((r['playlist_size'] for r in rows if type(r.get('playlist_size')) is int), default=0)
        for row in sorted(rows, key=canonical):
            key = song_key(row)
            pos = row.get('position')
            entry = {'id': playlist, 'name': row.get('playlist_name') or playlist, 'source': source,
                     'url': playlist_link(row) or playlist_link(playlist_metadata.get((source, playlist), {})), 'type': row.get('playlist_type') or 'unknown',
                     'position': pos if type(pos) is int and pos > 0 else None,
                     'size': reported or observed, 'last_seen': timestamp(row).isoformat() if timestamp(row) else None}
            previous = memberships[key].get((source, playlist))
            if previous is None or (entry['last_seen'] or '') >= (previous['last_seen'] or ''):
                memberships[key][source, playlist] = entry
            info = song_info(row)
            order = (capture_order(row)[0], canonical(info))
            if key not in songs or order >= songs[key][0]:
                songs[key] = (order, info)
    items = [dict(songs[k][1], playlist_count=len(memberships[k]),
                  playlists=sorted(memberships[k].values(), key=lambda p: (p['source'] or '', p['name'], p['id'])))
             for k in sorted(songs, key=lambda k: (-len(memberships[k]), k))]
    return {'items': items, 'unique_playlists': len({pair for values in memberships.values() for pair in values}),
            'note': PLAYLIST_NOTE}


def winner_by_score(scores):
    # The raw and per-day reducers add the same terms in different groupings.
    return min(scores, key=lambda song: (-round(scores[song], 12), song))


def country_winners(records, countries, days, end):
    start = end - timedelta(days=days-1)
    charts = {}
    for rows in chart_snapshots(records):
        row = rows[0]
        country = row.get('country_code') or row.get('chart_scope')
        if not re.fullmatch('[A-Z]{2}', country or '') or row.get('chart_id') in ('youtube_geo_search', 'zing_new_release'):
            continue
        if not complete(rows):
            continue
        period = row.get('source_period') or timestamp(row).date().isoformat()
        if not start.isoformat() <= period <= end.isoformat():
            continue
        key = (country, period, row.get('source'), row.get('chart_id'))
        charts[key] = rows
    scores = defaultdict(dict)
    songs = {}
    country_sources = defaultdict(set)
    latest = {}
    details = defaultdict(dict)
    for (country, day, source, _), rows in charts.items():
        size = max(r.get('chart_size') or r['rank'] for r in rows)
        votes = scores[country, day, source]
        country_sources[country].add(source)
        latest[country] = max(latest.get(country, ''), day)
        top = min(rows, key=lambda r: r['rank'])
        if source not in details[country] or day >= details[country][source]['date']:
            details[country][source] = dict(song_info(top), date=day, rank=top['rank'],
                                           chart_id=top.get('chart_id'), chart_url=top.get('source_url'))
        for r in rows:
            metric = r.get('metric_value')
            if isinstance(metric, float) and not isfinite(metric):
                raise ValueError('Non-finite chart metric')
            song = song_key(r)
            votes[song] = max(votes.get(song, 0), (size-r['rank']+1)/size)
            songs[country, song] = song_info(r)
    daily = defaultdict(list)
    for (country, day, _), votes in scores.items():
        daily[country, day].append(votes)
    totals = defaultdict(Counter)
    counts = Counter()
    for (country, _), sources in daily.items():
        counts[country] += 1
        for votes in sources:
            totals[country].update({k:v/len(sources) for k,v in votes.items()})
    items = []
    for country in sorted(totals):
        if countries and country not in countries:
            continue
        scores = totals[country]
        winner = winner_by_score(scores)
        items.append(dict(songs[country, winner], country=country, score=scores[winner]/counts[country],
                          sources=sorted(country_sources[country]), source_count=len(country_sources[country]),
                          observed_days=counts[country], chart_date=latest[country],
                          charts=list(details[country].values())))
    return {'items': items, 'available_countries': sorted(totals),
            'sources': sorted({s for values in country_sources.values() for s in values}),
            'note': COUNTRY_NOTE}


def analyze(records, feature, days=30, as_of=None, **params):
    filtered = window(records, days, as_of)
    if feature == 'lifecycle':
        result = analyze_track_lifecycle(filtered, params.get('track'))
    elif feature == 'playlists':
        result = playlist_ranking(filtered)
    elif feature == 'countries':
        end = datetime.fromisoformat(as_of).date() if as_of else datetime.now(timezone.utc).date()
        result = country_winners([r for r in records if timestamp(r) and timestamp(r).date() <= end], params.get('countries'), days, end)
    else:
        raise ValueError('Unknown feature')
    result.update({'window_days': days, 'as_of': as_of or datetime.now(timezone.utc).date().isoformat(),
                   'input_records': len(filtered)})
    return result
