"""Cấu hình & tiện ích dùng chung cho các Spark job (speed layer + batch layer).

Đường dẫn dữ liệu (mặc định trên HDFS):
  {BASE}/datalake/raw/topic=<topic>/dt=<yyyy-MM-dd>/*.parquet   master dataset (bất biến, append-only)
  {BASE}/views/dashboard/<alias>/run_id=<id>/                               batch view (giữ 3 phiên bản gần nhất)
  {BASE}/checkpoints/<query>/                                    checkpoint của Structured Streaming
"""
import json
import os
import time
import urllib.request

from pyspark.sql import SparkSession
from pyspark.sql import types as T

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
ES_NODES = os.getenv("ES_NODES", "")          # rỗng -> ghi JSON ra LOCAL_ES_OUT (chỉ để test cục bộ)
ES_PORT = os.getenv("ES_PORT", "9200")
BASE = os.getenv("DATA_BASE") or os.getenv("HDFS_URL") or "file:///tmp/music"
LAKE = BASE + "/datalake"
VIEWS = BASE + "/views"
CKPT = os.getenv("CHECKPOINT_PATH") or BASE + "/checkpoints"   # đổi khi nâng cấp query có trạng thái (schema/state store)
LOCAL_ES_OUT = os.getenv("LOCAL_ES_OUT", "/tmp/music/es_out")

TOPICS = {
    "countries": "music.country-charts",
    "charts": os.getenv("TOPIC_CHARTS", "music.charts"),
    "playlists": os.getenv("TOPIC_PLAYLISTS", "music.playlists"),
    "comments": os.getenv("TOPIC_COMMENTS", "music.comments"),
    "events": os.getenv("TOPIC_EVENTS", "music.events"),
    # Preserve the raw streaming query's existing Kafka subscription and offsets.
    "trends": os.getenv("TOPIC_TRENDS", "music.trends"),
}

# ------------------------------------------------------------------ schemas (khớp crawler/common.py)
_S, _L, _I, _D, _B = T.StringType(), T.LongType(), T.IntegerType(), T.DoubleType(), T.BooleanType()
_ARR = T.ArrayType(T.StringType())
TRACK_FIELDS = [
    T.StructField("track_key", _S), T.StructField("title", _S), T.StructField("raw_title", _S),
    T.StructField("artists", _ARR), T.StructField("source", _S), T.StructField("platform_id", _S),
    T.StructField("url", _S), T.StructField("thumbnail", _S), T.StructField("duration_s", _I),
    T.StructField("genres", _ARR), T.StructField("release_date", _S), T.StructField("album", _S),
]
CHART_SCHEMA = T.StructType([
    T.StructField("record_type", _S), T.StructField("chart_id", _S), T.StructField("chart_scope", _S),
    T.StructField("snapshot_id", _S), T.StructField("crawled_ms", _L), T.StructField("rank", _I),
    T.StructField("chart_size", _I), T.StructField("previous_rank", _I), T.StructField("metric_name", _S),
    T.StructField("metric_value", _D), T.StructField("total_plays", _L), T.StructField("total_likes", _L),
] + TRACK_FIELDS)
COMMENT_SCHEMA = T.StructType([
    T.StructField("record_type", _S), T.StructField("source", _S), T.StructField("video_id", _S),
    T.StructField("crawled_ms", _L), T.StructField("track_key", _S), T.StructField("title", _S),
    T.StructField("artists", _ARR), T.StructField("comment_sort", _S), T.StructField("comment_id", _S),
    T.StructField("text", _S), T.StructField("like_count", _L), T.StructField("published_ms", _L),
    T.StructField("is_reply", _B), T.StructField("author_hash", _S),
])


def get_spark(app_name):
    b = (SparkSession.builder.appName(app_name)
         .config("spark.sql.session.timeZone", os.getenv("TZ_NAME", "Asia/Ho_Chi_Minh")))
    if os.getenv("STATE_STORE", "").lower() == "rocksdb":
        # state streaming trong RocksDB (ngoài heap, tràn xuống đĩa được) thay vì giữ hết trên heap.
        # Bật trên k8s (Linux). Trên Windows bản JNI của RocksDB từng crash khi thiếu RAM -> mặc định tắt.
        b = b.config("spark.sql.streaming.stateStore.providerClass",
                     "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
        memory_mb = int(os.getenv("ROCKSDB_MEMORY_MB", "64"))
        if memory_mb <= 0:
            raise ValueError("ROCKSDB_MEMORY_MB must be positive")
        b = (b.config("spark.sql.streaming.stateStore.rocksdb.boundedMemoryUsage", "true")
             .config("spark.sql.streaming.stateStore.rocksdb.maxMemoryUsageMB", str(memory_mb)))
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    return spark


# ------------------------------------------------------------------ đọc master dataset
def _fs(spark, path):
    jvm = spark.sparkContext._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    return p.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()), p


def path_size_bytes(spark, path):
    try:
        fs, p = _fs(spark, path)
        return int(fs.getContentSummary(p).getLength())
    except Exception:  # noqa: BLE001
        return 0


# ------------------------------------------------------------------ Elasticsearch (serving layer)
def es_write(df, index, id_col=None):
    if not ES_NODES:
        df.write.mode("append").json(f"{LOCAL_ES_OUT}/{index}")
        return
    w = (df.write.format("org.elasticsearch.spark.sql")
         .option("es.nodes", ES_NODES).option("es.port", ES_PORT)
         .option("es.nodes.wan.only", "true")          # chỉ đi qua Service k8s, không dò IP pod
         .option("es.batch.size.entries", "2000")
         .option("es.batch.write.retry.count", "6").option("es.batch.write.retry.wait", "5s")
         .option("es.resource", index))
    if id_col:
        w = w.option("es.mapping.id", id_col)        # ghi đè theo id -> idempotent (exactly-once hiệu quả)
    w.mode("append").save()


def write_latest_partition(rows, endpoint, index, id_col, version_col):
    """Atomic latest-capture updates; a stale microbatch is a no-op, not a 409."""
    from urllib.error import HTTPError, URLError
    from urllib.parse import quote
    script = ("def old = ctx._source[params.field]; "
              "if (ctx.op == 'create' || old == null || params.doc[params.field] >= old) "
              "{ ctx._source = params.doc; } else { ctx.op = 'noop'; }")
    pending = []

    def flush(batch):
        lines = []
        for doc in batch:
            lines.extend([json.dumps({'update': {'_id': str(doc[id_col]), 'retry_on_conflict': 3}}),
                          json.dumps({'scripted_upsert': True, 'script': {'source': script,
                              'params': {'field': version_col, 'doc': doc}}, 'upsert': {}}, allow_nan=False)])
        req = urllib.request.Request(endpoint + '/' + quote(index, safe='') + '/_bulk', method='POST',
              data=('\n'.join(lines) + '\n').encode(), headers={'Content-Type': 'application/x-ndjson'})
        for attempt in range(3):
            try:
                with urllib.request.urlopen(req, timeout=30) as response:
                    result = json.load(response)
                statuses = [item['update']['status'] for item in result.get('items', [])]
                if len(statuses) != len(batch):
                    raise RuntimeError('Incomplete Elasticsearch bulk response')
                if all(200 <= status < 300 for status in statuses):
                    return
                if not all(200 <= status < 300 or status in (429, 502, 503, 504) for status in statuses):
                    raise RuntimeError('Elasticsearch latest-capture bulk rejected document')
            except HTTPError as exc:
                if exc.code not in (429, 502, 503, 504):
                    raise
            except (URLError, TimeoutError):
                pass
            if attempt == 2:
                raise RuntimeError('Elasticsearch latest-capture bulk retries exhausted')
            time.sleep(.5 * (attempt + 1))

    for row in rows:
        doc = row.asDict(recursive=True) if hasattr(row, 'asDict') else dict(row)
        if doc.get(id_col) is None or type(doc.get(version_col)) is not int:
            raise ValueError('Latest-capture document requires ID and integer timestamp')
        pending.append(doc)
        if len(pending) == 200:
            flush(pending); pending = []
    if pending:
        flush(pending)


def es_write_latest(df, index, id_col, version_col='crawled_ms'):
    if not ES_NODES:
        return es_write(df, index, id_col)
    # Capture driver configuration: standalone executors need not inherit ES env.
    endpoint = f'http://{ES_NODES}:{ES_PORT}'
    df.foreachPartition(lambda rows: write_latest_partition(rows, endpoint, index, id_col, version_col))


def _es_request(method, path, body=None):
    if not ES_NODES:
        return None
    req = urllib.request.Request(f"http://{ES_NODES}:{ES_PORT}{path}", method=method,
                                 data=json.dumps(body).encode() if body is not None else None,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.loads(r.read().decode() or "{}")


def es_put(index, doc_id, doc):
    from pathlib import Path
    from urllib.parse import quote
    if not ES_NODES:
        if not isinstance(index, str) or not index or index in ('.', '..') or any(c in index for c in '/\\\x00'):
            raise ValueError('Invalid index directory')
        directory = Path(LOCAL_ES_OUT).resolve() / index
        if directory.resolve().parent != Path(LOCAL_ES_OUT).resolve():
            raise ValueError('Index directory escapes local output')
        if not isinstance(doc_id, str) or not doc_id or any(c in doc_id for c in '/\\\x00'):
            raise ValueError('Invalid local document ID')
        directory.mkdir(parents=True, exist_ok=True)
        with (directory / (quote(doc_id, safe='') + '.json')).open('w', encoding='utf-8') as f:
            json.dump(doc, f, ensure_ascii=False, allow_nan=False)
        return
    _es_request("PUT", f"/{index}/_doc/{quote(doc_id, safe='')}?refresh=true", doc)


def now_ms():
    return int(time.time() * 1000)
