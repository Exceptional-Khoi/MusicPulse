#!/usr/bin/env python3
"""Publish verified historical charts with durable per-record acknowledgments."""
import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3
import sys
from urllib.parse import urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'crawler'))
from country_markets import configured_country_markets

TOPIC = 'music.country-charts'
PROVIDERS = {'spotify_kworb', 'youtube_kworb', 'youtube_charts', 'zing', 'apple_music_rss', 'itunes_rss'}


def verified_captures(manifest, markets, include_present=False):
    plan = json.loads(manifest.read_text(encoding='utf-8-sig'))
    root = manifest.resolve().parent
    selected = []
    for entry in plan['entries']:
        provider, country = entry['source'], entry['country']
        if (provider not in PROVIDERS or country not in markets or entry['status'] != 'SUCCESS'
                or not entry['snapshot_complete'] or not entry.get('file')
                or (not include_present and entry['hdfs_status'] == 'PRESENT')):
            continue
        edition, day = entry['period_type'], entry['verified_source_period']
        url = urlsplit(entry['source_url'])
        if (edition not in ('daily', 'weekly') or not day or day != entry['requested_period']
                or not plan['start'] <= day <= plan['end'] or url.scheme != 'https' or not url.hostname):
            raise ValueError('Capture edition or source URL is invalid')
        path = (root / entry['file']).resolve()
        if path.parent != root / provider:
            raise ValueError('Capture outside its manifest directory')
        content = path.read_bytes()
        if sha256(content).hexdigest() != entry['sha256']:
            raise ValueError('Capture checksum mismatch')
        records = [json.loads(line) for line in content.splitlines()]
        size = entry['valid_records']
        if not 1 <= size <= 20 or [item['value']['rank'] for item in records] != list(range(1, size + 1)):
            raise ValueError('Capture is incomplete or ranks are out of order')
        ids = set()
        charts = set()
        for item in records:
            row = item['value']
            if (item['topic'] != TOPIC or row['record_type'] != 'chart_entry' or not row['historical_backfill']
                    or row['data_provider'] != provider or row['country_code'] != country
                    or row['period_type'] != edition or row['source_period'] != day
                    or row['chart_size'] != size or not row.get('crawled_ms') or not row.get('title')):
                raise ValueError('Record disagrees with the verified capture manifest')
            ids.add(row.get('platform_id') or row['track_key'])
            charts.add(row['chart_id'])
        if len(ids) != size or len(charts) != 1 or not all(ids):
            raise ValueError('Capture has duplicate tracks or more than one chart')
        selected.append(records)
    return selected


def record_id(value):
    key = [value[field] for field in ('data_provider', 'country_code', 'chart_id', 'period_type', 'source_period')]
    key.append(value.get('platform_id') or value['track_key'])
    return sha256(json.dumps(key, ensure_ascii=False, separators=(',', ':')).encode()).hexdigest()


def publish(producer, database, namespace, captures):
    database.execute('''CREATE TABLE IF NOT EXISTS deliveries (
        scope TEXT NOT NULL, identity TEXT NOT NULL, state TEXT NOT NULL,
        partition INTEGER, offset INTEGER, PRIMARY KEY(scope, identity)
    )''')
    database.commit()
    for series in captures:
        for item in series:
            value = item['value']
            identity = record_id(value)
            payload = json.dumps(value, ensure_ascii=False, allow_nan=False).encode('utf8')
            if len(payload) > 65536:
                raise ValueError('Record exceeds 64 KiB')
            with database:
                inserted = database.execute('INSERT OR IGNORE INTO deliveries VALUES (?, ?, ?, NULL, NULL)',
                                            (namespace, identity, 'pending')).rowcount
            if not inserted:
                state, = database.execute('SELECT state FROM deliveries WHERE scope=? AND identity=?',
                                          (namespace, identity)).fetchone()
                if state != 'acked':
                    raise RuntimeError(f'Unresolved Kafka delivery {identity}; reconcile broker offsets before rerun')
                continue
            # A process/network error after send leaves a pending entry, never an automatic replay.
            ack = producer.send(TOPIC, key=identity.encode(), value=payload).get(timeout=20)
            with database:
                database.execute('UPDATE deliveries SET state=?, partition=?, offset=? WHERE scope=? AND identity=?',
                                 ('acked', ack.partition, ack.offset, namespace, identity))
            yield dict(record_id=identity, topic=TOPIC, partition=ack.partition, offset=ack.offset,
                       period_type=value['period_type'], period=value['source_period'])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('manifest', type=Path)
    parser.add_argument('--country', action='append', default=[])
    parser.add_argument('--execute', action='store_true')
    parser.add_argument('--ledger', type=Path)
    parser.add_argument('--max-captures', type=int, default=4)
    args = parser.parse_args()
    configured = {market.upper() for market in configured_country_markets()}
    markets = {market.upper() for market in args.country} if args.country else configured
    if not markets <= configured or not 1 <= args.max_captures <= 8:
        parser.error('Market outside COUNTRY_MARKETS or capture limit outside 1 through 8')
    captures = verified_captures(args.manifest, markets)
    if len(captures) > args.max_captures:
        parser.error('Capture budget exceeded; select a smaller verified manifest or market subset')
    print(json.dumps({'captures': len(captures), 'records': sum(map(len, captures)), 'executed': args.execute}))
    if not args.execute or not captures:
        return
    bootstrap = os.environ.get('KAFKA_BOOTSTRAP')
    if not bootstrap or not args.ledger:
        parser.error('Set Kafka brokers and a persistent SQLite ledger before publishing')
    from kafka import KafkaProducer
    producer = KafkaProducer(bootstrap_servers=bootstrap.split(','), acks='all', retries=3,
                             max_in_flight_requests_per_connection=1, max_block_ms=10000)
    try:
        with sqlite3.connect(args.ledger) as ledger:
            scope = sha256(bootstrap.encode()).hexdigest()
            for acknowledgement in publish(producer, ledger, scope, captures):
                print(json.dumps(acknowledgement), flush=True)
    finally:
        producer.close(timeout=15)


if __name__ == '__main__':
    main()
