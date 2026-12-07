"""Regression for the checkpoint identities retained by the dashboard streams."""

import ast
import os
from pathlib import Path

import yaml


ROOT = Path(__file__).resolve().parents[1]


def test_active_streams_keep_their_checkpoint_paths():
    driver = ast.parse((ROOT / "spark/speed_layer.py").read_text(encoding="utf-8"))
    root = "hdfs://test/checkpoints"
    checkpoints = {}
    for statement in ast.walk(driver):
        if not isinstance(statement, ast.Call) or ast.unparse(statement.func) != "started.append":
            continue
        options = [node for node in ast.walk(statement) if isinstance(node, ast.Call)
                   and isinstance(node.func, ast.Attribute)]
        query = next(ast.literal_eval(node.args[0]) for node in options if node.func.attr == "queryName")
        path = next(node.args[1] for node in options if node.func.attr == "option"
                    and ast.literal_eval(node.args[0]) == "checkpointLocation")
        checkpoints[query] = eval(compile(ast.Expression(path), "<checkpoint>", "eval"), {"CKPT": root})
    assert checkpoints == {
        "insight_raw": root + "/insight-raw",
        "ingest_raw": root + "/ingest",
        "comment_samples": root + "/comment-samples",
        "rt_charts": root + "/charts",
    }


def test_deploy_starts_the_retained_queries():
    path = ROOT / "k8s/41-speed-layer.yaml"
    resources = yaml.safe_load_all(path.read_text(encoding="utf-8"))
    manifest = next(resource for resource in resources if resource["kind"] == "Deployment")
    container = manifest["spec"]["template"]["spec"]["containers"][0]
    env = {item["name"]: item.get("value") for item in container["env"]}
    assert env["SPEED_QUERIES"].split(",") == ["ingest", "comments", "charts"]


def test_raw_ingest_preserves_the_existing_kafka_subscription(monkeypatch):
    for name in ("TOPIC_CHARTS", "TOPIC_PLAYLISTS", "TOPIC_COMMENTS", "TOPIC_EVENTS", "TOPIC_TRENDS"):
        monkeypatch.delenv(name, raising=False)
    source = (ROOT / "spark/jobs_common.py").read_text(encoding="utf-8")
    tree = ast.parse(source)
    assignment = next(node for node in tree.body if isinstance(node, ast.Assign)
                      and any(isinstance(target, ast.Name) and target.id == "TOPICS" for target in node.targets))
    namespace = {"os": os}
    exec(compile(ast.Module(body=[assignment], type_ignores=[]), "<topics>", "exec"), namespace)
    assert list(namespace["TOPICS"].values()) == [
        "music.country-charts", "music.charts", "music.playlists", "music.comments", "music.events", "music.trends",
    ]
    driver = (ROOT / "spark/speed_layer.py").read_text(encoding="utf-8")
    assert "kafka_stream(list(TOPICS.values()), 50000)" in driver
