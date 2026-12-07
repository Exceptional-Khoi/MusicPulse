"""SERVING LAYER - REST API + dashboard web.

Phục vụ bảng xếp hạng, playlist, bản đồ âm nhạc và báo cáo bình luận.

Chạy cục bộ:  uvicorn api:app --port 8000
"""
import asyncio
import json
import os
import re
import sys
import time
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone
from typing import Literal, Optional

import comment_topics
import httpx
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field
import insights

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "shared"))
import materialized_insights  # noqa: E402

# ISO 3166-1 alpha-2, including territories. Do not accept arbitrary Unicode pairs.
COUNTRY_CODES = frozenset('''AD AE AF AG AI AL AM AO AQ AR AS AT AU AW AX AZ
BA BB BD BE BF BG BH BI BJ BL BM BN BO BQ BR BS BT BV BW BY BZ
CA CC CD CF CG CH CI CK CL CM CN CO CR CU CV CW CX CY CZ
DE DJ DK DM DO DZ EC EE EG EH ER ES ET FI FJ FK FM FO FR
GA GB GD GE GF GG GH GI GL GM GN GP GQ GR GS GT GU GW GY
HK HM HN HR HT HU ID IE IL IM IN IO IQ IR IS IT JE JM JO JP
KE KG KH KI KM KN KP KR KW KY KZ LA LB LC LI LK LR LS LT LU LV LY
MA MC MD ME MF MG MH MK ML MM MN MO MP MQ MR MS MT MU MV MW MX MY MZ
NA NC NE NF NG NI NL NO NP NR NU NZ OM PA PE PF PG PH PK PL PM PN PR PS PT PW PY
QA RE RO RS RU RW SA SB SC SD SE SG SH SI SJ SK SL SM SN SO SR SS ST SV SX SY SZ
TC TD TF TG TH TJ TK TL TM TN TO TR TT TV TW TZ UA UG UM US UY UZ
VA VC VE VG VI VN VU WF WS YE YT ZA ZM ZW'''.split())

ES_URL = os.getenv("ES_URL", "http://localhost:9200")
STATIC_DIR = os.getenv("STATIC_DIR", os.path.join(HERE, "static"))

es = httpx.AsyncClient(base_url=ES_URL, timeout=15)


@asynccontextmanager
async def lifespan(_app):
    try:  # tạo index template (idempotent) trước khi phục vụ
        import es_setup
        await asyncio.to_thread(es_setup.ensure, ES_URL, 3)
    except Exception as e:  # noqa: BLE001
        print("es_setup skipped:", e, flush=True)
    yield
    await es.aclose()


app = FastAPI(title="VN Music Pulse API", version="1.0", lifespan=lifespan)
_cache = {}
# Raw-history reads and snapshot analysis can each hold a large working set.
# Bound those jobs per process; health/static routes never acquire this lock.
_insight_work_lock = asyncio.Lock()


# ------------------------------------------------------------------ helpers
async def search(index, body):
    r = await es.post(f"/{index}/_search", json=body)
    if r.status_code == 404:  # index chưa được tạo (pipeline chưa chạy tới)
        return {"hits": {"hits": [], "total": {"value": 0}}, "aggregations": {}}
    r.raise_for_status()
    return r.json()


def sources(res):
    return [h["_source"] for h in res.get("hits", {}).get("hits", [])]


def now_ms():
    return int(time.time() * 1000)


def insight_backend():
    mode = os.getenv('INSIGHT_BACKEND', 'archive')
    if mode not in ('archive', 'elasticsearch', 'materialized'):
        raise HTTPException(503, 'INSIGHT_BACKEND phải là archive, elasticsearch hoặc materialized')
    return mode


# ------------------------------------------------------------------ hệ thống
@app.get("/api/health")
async def health():
    out = {"time": now_ms()}
    mode = insight_backend()
    if mode == 'archive':
        return dict(out, backend=mode)
    try:
        r = await es.get("/_cluster/health")
        r.raise_for_status()
        out["elasticsearch"] = r.json().get("status")
        if out['elasticsearch'] not in ('green', 'yellow'):
            raise ValueError('Elasticsearch not ready')
        if mode == 'materialized':
            generation = await materialized_insights.read_generation(es)
            await materialized_insights.manifest(es, generation)
    except Exception as e:  # noqa: BLE001
        detail = 'Batch Analytics chưa sẵn sàng' if mode == 'materialized' else 'Elasticsearch chưa sẵn sàng'
        raise HTTPException(503, detail) from e
    return out


@app.get('/api/live')
async def live():
    return {'alive': True}


@app.get("/api/charts")
async def charts():
    res = await search("music-rt-charts", {"size": 0, "query": {"term": {"chart_scope": "VN"}}, "aggs": {
        "c": {"terms": {"field": "chart_id", "size": 50},
              "aggs": {"last": {"max": {"field": "crawled_ms"}}, "src": {"terms": {"field": "source", "size": 1}}}}}})
    return {"items": [{"chart_id": b["key"], "entries": b["doc_count"], "last_crawl_ms": b["last"]["value"],
                       "source": (b["src"]["buckets"] or [{"key": None}])[0]["key"]}
                      for b in res.get("aggregations", {}).get("c", {}).get("buckets", [])]}


@app.get("/api/charts/{chart_id}")
async def chart(chart_id: str, limit: int = Query(50, ge=1, le=200)):
    res = await search("music-rt-charts", {"size": limit, "sort": [{"rank": "asc"}], "query": {"bool": {"filter": [
        {"term": {"chart_id": chart_id}}, {"term": {"chart_scope": "VN"}}]}}})
    return {"chart_id": chart_id, "items": sources(res)}


# ------------------------------------------------------------------ phân tích (batch views)
ANALYTICS = {"hourly", "platform-overlap", "artists", "rising", "chart-history"}


@app.get("/api/realtime/streaming")
async def streaming(minutes: int = Query(30, ge=1, le=720)):
    """Throughput các streaming query của Spark (speed layer tự ghi mỗi 30 giây)."""
    active = {"terms": {"query": ["ingest_raw", "insight_raw", "comment_samples", "rt_charts"]}}
    latest, hist = await asyncio.gather(
        search("music-metrics", {"size": 20, "query": active}),
        search("music-metrics-history", {"size": 2000, "sort": [{"ts_ms": "asc"}],
                                         "query": {"bool": {"filter": [
                                             active, {"range": {"ts_ms": {"gte": now_ms() - minutes * 60_000}}},
                                         ]}}}))
    return {"latest": sources(latest), "history": sources(hist)}


# ------------------------------------------------------------------ tìm bài hát
# ------------------------------------------------------------------ dashboard tĩnh
if os.path.isdir(STATIC_DIR):
    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


@app.get("/")
async def index():
    return FileResponse(os.path.join(STATIC_DIR, "insights.html"))


def insight_read_query(feature, days, as_of):
    """Query only the requested data window; legacy unindexed envelopes remain readable."""
    end = datetime.combine(date.fromisoformat(as_of) + timedelta(days=1), datetime.min.time(), timezone.utc) if as_of else datetime.now(timezone.utc)
    start = end - timedelta(days=days)
    def missing(field):return {'bool': {'must_not': [{'exists': {'field': field}}]}}
    crawl_range = {'range': {'insight_crawled_ms': {'gte': int(start.timestamp()*1000), 'lt': int(end.timestamp()*1000)}}}
    time_query = {'bool': {'minimum_should_match': 1, 'should': [crawl_range, missing('insight_crawled_ms')]}}
    if feature == 'countries':
        day_end = date.fromisoformat(as_of) if as_of else datetime.now(timezone.utc).date()
        time_query = {'bool': {'minimum_should_match': 1, 'should': [
            {'range': {'insight_period': {'gte': (day_end-timedelta(days=days-1)).isoformat(), 'lte': day_end.isoformat()}}},
            {'bool': {'filter': [missing('insight_period'), time_query]}}]}}
    types = ['playlist_item'] if feature == 'playlists' else ['chart_entry']
    return {'bool': {'filter': [
        {'bool': {'minimum_should_match': 1, 'should': [{'terms': {'insight_type': types}}, missing('insight_type')]}},
        time_query]}}


@app.get("/api/insights/{feature}")
async def insight_api(feature: str, days: int = Query(30, ge=1, le=365), as_of: Optional[str] = None,
                      countries: str = '', chart_date: Optional[str] = None,
                      top_n: int = Query(50, ge=1, le=200),
                      track: Optional[str] = None, genre: Optional[str] = None):
    if feature not in ('lifecycle', 'playlists', 'countries'):
        raise HTTPException(404, 'Không tìm thấy tính năng')
    cs = list(dict.fromkeys(c.strip().upper() for c in countries.split(',') if c.strip()))
    if any(c not in COUNTRY_CODES for c in cs):
        raise HTTPException(400, 'Quốc gia không hợp lệ')
    try:
        for d in (as_of, chart_date):
            if d:
                if not re.fullmatch(r'\d{4}-\d{2}-\d{2}', d, flags=re.ASCII):
                    raise ValueError('Expected YYYY-MM-DD')
                from datetime import date
                date.fromisoformat(d)
    except ValueError:
        raise HTTPException(400, 'Ngày phải theo YYYY-MM-DD')
    mode = insight_backend()
    response_key = ('insight-response', mode, feature, days, as_of, tuple(cs), chart_date, top_n, track, genre)
    if mode == 'elasticsearch':
        hit = _cache.get(response_key)
        if hit and time.time() - hit[0] < 20:
            return hit[1]
    async with _insight_work_lock:
        return await execute_insight(feature, days, as_of, cs, chart_date, top_n, track, genre, mode, response_key)


async def execute_insight(feature, days, as_of, cs, chart_date, top_n, track, genre, mode, response_key):
    if mode == 'materialized':
        try:
            generation = await materialized_insights.read_generation(es)
            key = (*response_key, generation)
            hit = _cache.get(key)
            if hit and time.time() - hit[0] < 20:
                return hit[1]
            result = await materialized_insights.read(es, generation, feature, days, as_of, track, cs)
        except (httpx.HTTPError, TimeoutError, materialized_insights.BatchUnavailable) as exc:
            raise HTTPException(503, 'Batch Analytics chưa sẵn sàng. Kiểm tra phiên bản đang phục vụ.') from exc
        except materialized_insights.BatchResultTooLarge as exc:
            raise HTTPException(422, 'Kết quả vượt ngân sách bộ nhớ. Hãy chọn khoảng ngày ngắn hơn.') from exc
        except (ValueError, TypeError, KeyError, OverflowError) as exc:
            raise HTTPException(422, 'Dữ liệu Batch Analytics không đúng schema') from exc
        cache_insight_result(key, result)
        return result
    # A matching request may have completed while this one waited for its turn.
    if mode == 'elasticsearch':
        hit = _cache.get(response_key)
        if hit and time.time() - hit[0] < 20:
            return hit[1]
    if mode == 'elasticsearch':
        records = []
        raw_count = 0
        invalid_records = 0
        invalid_ids = []
        scroll = None
        try:
            response = await es.post('/music-insight-raw/_search', params={'scroll': '1m'},
                                     json={'size': 1000, 'sort': ['_doc'], 'query': insight_read_query(feature, days, as_of)})
            response.raise_for_status()
            page = response.json()
            while True:
                scroll = page.get('_scroll_id')
                hits = page['hits']['hits']
                if not hits:
                    break
                raw_count += len(hits)
                if raw_count > 200000:
                    raise HTTPException(422, 'Vượt giới hạn 200.000 bản ghi; cần batch view cho tập dữ liệu này.')
                for hit in hits:
                    try:
                        records.append(insights.normalize(json.loads(hit['_source']['value'])))
                    except (ValueError, TypeError, KeyError, AttributeError):
                        # A malformed ES envelope without an addressable document cannot
                        # be audited/quarantined. Retain the existing controlled 422 contract.
                        if not hit.get('_id'):
                            raise HTTPException(422, 'Dữ liệu raw Elasticsearch không đúng schema')
                        invalid_records += 1
                        if len(invalid_ids) < 100:
                            invalid_ids.append(hit['_id'])
                response = await es.post('/_search/scroll', json={'scroll': '1m', 'scroll_id': scroll})
                response.raise_for_status()
                page = response.json()
            if invalid_records and not records:
                raise HTTPException(422, 'Không có bản ghi raw hợp lệ; kiểm tra dữ liệu cách ly')
        except httpx.HTTPError:
            raise HTTPException(503, 'Chưa đọc được music-insight-raw; kiểm tra streaming/import dữ liệu.')
        except (ValueError, TypeError, KeyError, AttributeError, OverflowError) as exc:
            raise HTTPException(422, 'Dữ liệu raw Elasticsearch không đúng schema') from exc
        finally:
            if scroll:
                try:
                    await es.request('DELETE', '/_search/scroll', json={'scroll_id': [scroll]})
                except httpx.HTTPError:
                    pass
        metadata = {'mode': mode, 'note': 'Dữ liệu raw từ pipeline/import; không dùng archive thay thế khi ES lỗi.'}
        if invalid_records:
            metadata.update(partial=True, invalid_records=invalid_records, invalid_document_ids=invalid_ids)
    else:
        try:
            records, metadata = await asyncio.to_thread(insights.load_local)
        except OSError as exc:
            raise HTTPException(503, 'Không đọc được dữ liệu archive') from exc
    try:
        result = await asyncio.to_thread(insights.analyze, records, feature, days, as_of,
                                        countries=cs, chart_date=chart_date, top_n=top_n,
                                        track=track, genre=genre)
        del records
        json.dumps(result, allow_nan=False)
    except (ValueError, TypeError, KeyError, OverflowError, OSError) as exc:
        raise HTTPException(422, f'Dữ liệu không đúng schema: {type(exc).__name__}')
    result['data'] = metadata
    if mode == 'elasticsearch':
        cache_insight_result(response_key, result)
    return result


def cache_insight_result(key, result):
    _cache[key] = (time.time(), result)
    keys = [k for k in _cache if isinstance(k, tuple) and k and k[0] == 'insight-response']
    for old in sorted(keys, key=lambda k: _cache[k][0])[:-4]:
        _cache.pop(old, None)

class CommentRequest(BaseModel):
    track: str = Field(min_length=1, max_length=1024)
    as_of: Optional[date] = None
    days: int = Field(default=7, ge=1, le=365)
    sort: Literal['recent','popular','all'] = 'all'
    limit: int = Field(default=50, ge=1, le=500)


@app.get('/api/comments/tracks')
async def comment_tracks(days: int = Query(7, ge=1, le=365), as_of: Optional[date] = None,
                         sort: Literal['recent','popular','all'] = 'all'):
    start, end = comment_topics.bounds(as_of, days)
    try:
        backend = None if insight_backend() == 'archive' else es
        tracks = await comment_topics.select_comments(backend,start,end,None,sort,0)
        if not tracks and as_of is None:
            latest = await comment_topics.latest_day(backend, sort)
            if latest:
                start, end = comment_topics.bounds(latest, days)
                tracks = await comment_topics.select_comments(backend,start,end,None,sort,0)
    except (OSError, ValueError, TypeError, KeyError, IndexError, AttributeError, OverflowError,
            httpx.HTTPError, comment_topics.sqlite3.Error):
        raise HTTPException(503,'Chưa đọc được bình luận.')
    return {'items':[{'key':k,'title':v} for k,v in tracks], 'as_of':comment_topics.utc_day(end-1)}


@app.post('/api/comments/report')
async def comment_report(request: CommentRequest):
    start, end = comment_topics.bounds(request.as_of, request.days)
    try:
        rows = await comment_topics.select_comments(None if insight_backend() == 'archive' else es,
                                                   start,end,request.track,request.sort,request.limit)
        if not rows:
            raise HTTPException(404,'Chưa có bình luận cho lựa chọn này.')
        return await comment_topics.summarize(rows,dict(track=request.track, start_ms=start,end_ms=end,
            sort=request.sort, sample_sorts=sorted({r.get('comment_sort') or 'unknown' for r in rows})))
    except (OSError, ValueError, TypeError, KeyError, IndexError, AttributeError, OverflowError,
            httpx.HTTPError, comment_topics.sqlite3.Error):
        raise HTTPException(502,'Chưa thể hoàn tất báo cáo bình luận. Vui lòng thử lại.')
