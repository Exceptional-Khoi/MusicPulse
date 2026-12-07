"""SPEED LAYER - Spark Structured Streaming đọc Kafka, chạy liên tục.

Các streaming query (chọn bằng SPEED_QUERIES, mặc định chạy tất cả trong 1 driver):
  ingest    : mọi topic -> HDFS master dataset (parquet, phân vùng topic/dt)   [cầu nối sang batch layer]
  comments  : bình luận -> ES music-comments
  charts    : BXH vừa crawl -> ES music-rt-charts (snapshot mới nhất)           [BXH realtime đa nền tảng]

Chịu lỗi: mỗi query có checkpoint trên HDFS; pod driver chết -> k8s khởi động lại -> Spark đọc
checkpoint và tiếp tục từ offset Kafka cuối cùng. Ghi ES theo id cố định nên ghi lại không bị trùng.
"""
import os

from pyspark.sql import Window
from pyspark.sql import functions as F

from driver_telemetry import emit_memory, emit_progress
from jobs_common import (CKPT, COMMENT_SCHEMA, CHART_SCHEMA, KAFKA_BOOTSTRAP, LAKE, TOPICS,
                         es_put, es_write, es_write_latest, get_spark, now_ms)

spark = get_spark("music-speed-layer")
QUERIES = [q.strip() for q in os.getenv("SPEED_QUERIES", "ingest,comments,charts").split(",") if q.strip()]
STARTING = os.getenv("STARTING_OFFSETS", "earliest")


def kafka_stream(topics, max_offsets=20000):
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
            .option("subscribe", ",".join(topics))
            .option("startingOffsets", STARTING)
            .option("maxOffsetsPerTrigger", max_offsets)
            .option("failOnDataLoss", "false")
            .load())


def parsed(topic_name, schema, alias="v"):
    return (kafka_stream([TOPICS[topic_name]])
            .select(F.from_json(F.col("value").cast("string"), schema).alias(alias)).select(f"{alias}.*"))


started = []

# Full raw records retain source periods and playlist classification, independent of
# the legacy VN-only parsed schemas. Topic/partition/offset makes replay idempotent.
if "ingest" in QUERIES:
    insight_raw = (kafka_stream([TOPICS['charts'], TOPICS['playlists'], 'music.country-charts'])
                   .select(F.concat_ws(':', 'topic', F.col('partition').cast('string'),
                                       F.col('offset').cast('string')).alias('doc_id'),
                           F.col('value').cast('string').alias('value'))
                   .withColumn('insight_type', F.coalesce(F.get_json_object('value', '$.record_type'),
                       F.when(F.get_json_object('value', '$.rank').isNotNull(), F.lit('chart_entry'))))
                   .withColumn('insight_crawled_ms', F.coalesce(
                       F.get_json_object('value', '$.ts_ms').cast('long'),
                       F.get_json_object('value', '$.crawled_ms').cast('long')))
                   .withColumn('insight_period', F.when(
                       F.get_json_object('value', '$.source_period').rlike(r'^\d{4}-\d{2}-\d{2}$'),
                       F.get_json_object('value', '$.source_period'))))
    started.append(insight_raw.writeStream.outputMode('append').queryName('insight_raw')
                   .foreachBatch(lambda df, _: es_write(df, 'music-insight-raw', 'doc_id'))
                   .option('checkpointLocation', CKPT + '/insight-raw')
                   .trigger(processingTime='30 seconds').start())

if "ingest" in QUERIES:
    raw = (kafka_stream(list(TOPICS.values()), 50000)
           .select("topic", F.col("key").cast("string").alias("key"), F.col("value").cast("string").alias("value"),
                   F.col("timestamp").alias("kafka_ts"), "partition", "offset")
           .withColumn("dt", F.date_format("kafka_ts", "yyyy-MM-dd")))
    started.append(raw.writeStream.format("parquet").queryName("ingest_raw")
                   .option("path", LAKE + "/raw").option("checkpointLocation", CKPT + "/ingest")
                   .partitionBy("topic", "dt")
                   .trigger(processingTime=os.getenv("INGEST_TRIGGER", "1 minute")).start())

if "comments" in QUERIES:
    comments = parsed("comments", COMMENT_SCHEMA).where("comment_id IS NOT NULL AND text IS NOT NULL")
    def write_comment_sample(df, _):
        sample = df.where("published_ms IS NOT NULL AND trim(text) != ''").select(
            F.concat_ws('|', 'track_key', 'comment_id', 'comment_sort').alias('doc_id'),
            'track_key', 'title', 'artists', 'video_id', 'comment_id', 'comment_sort', 'published_ms', 'text')
        es_write(sample, 'music-comments', 'doc_id')

    started.append(comments.writeStream.queryName('comment_samples').foreachBatch(write_comment_sample)
                   .option('checkpointLocation', CKPT + '/comment-samples').start())

if "charts" in QUERIES:
    charts = parsed("charts", CHART_SCHEMA).where("rank IS NOT NULL AND chart_id IS NOT NULL")

    def write_charts(df, _):
        w = Window.partitionBy("chart_id", "chart_scope")
        latest = df.withColumn("_mx", F.max("crawled_ms").over(w)).where("crawled_ms = _mx").drop("_mx", "raw_title")
        latest = latest.dropDuplicates(["chart_id", "chart_scope", "rank"])
        es_write_latest(latest.withColumn("doc_id", F.concat_ws("|", "chart_id", "chart_scope", F.col("rank").cast("string"))),
                 "music-rt-charts", "doc_id")

    started.append(charts.writeStream.queryName("rt_charts").foreachBatch(write_charts)
                   .option("checkpointLocation", CKPT + "/charts")
                   .trigger(processingTime=os.getenv("CHARTS_TRIGGER", "30 seconds")).start())

print("Started streaming queries:", [q.name for q in started], flush=True)


def report_progress():
    """Ghi throughput từng query vào ES (music-metrics) để theo dõi khi test scalability."""
    emit_memory(spark)
    for q in spark.streams.active:
        p = q.lastProgress
        if not p:
            continue
        doc = {"query": q.name, "batch_id": p.get("batchId"), "input_rows": p.get("numInputRows"),
               "input_rps": round(p.get("inputRowsPerSecond") or 0.0, 2),
               "processed_rps": round(p.get("processedRowsPerSecond") or 0.0, 2),
               "duration_ms": (p.get("durationMs") or {}).get("triggerExecution"), "ts_ms": now_ms()}
        emit_progress(p)
        print("PROGRESS", doc, flush=True)
        try:
            es_put("music-metrics", q.name, doc)
            es_put("music-metrics-history", f"{q.name}|{doc['batch_id']}", doc)
        except Exception as e:  # noqa: BLE001 - không để lỗi ghi metric làm dừng pipeline
            print("metrics write failed:", e, flush=True)


# 1 query lỗi -> awaitAnyTermination ném exception -> pod thoát -> k8s restart -> phục hồi từ checkpoint
while not spark.streams.awaitAnyTermination(int(os.getenv("PROGRESS_EVERY_SEC", "30"))):
    report_progress()
raise SystemExit("a streaming query stopped")
