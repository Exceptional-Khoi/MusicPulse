import json
import math
import time
import urllib.parse

import pytest

from .cases import case
from .safety import poll
from .test_e2e_pipeline import hits
from .storage_audit import FRESH_HDFS_CODE,assert_fresh_acks


@case('CR-001','Driver restart resumes same checkpoint query without raw duplication',200,kind='reliability',destructive=True,timeout=500)
def test_driver_checkpoint_recovery(stack,dataset):
    first=dataset.publish([dataset.event('before')],'music.events');stack.await_records(first)
    before=stack.rpc('checkpoints');stack.restart('speed-layer')
    poll(lambda:stack.rpc('checkpoints'),lambda c:'plays' in c,timeout=120,interval=3,guard=stack.guard)
    second=dataset.publish([dataset.event('after')],'music.events');proof=stack.await_records(second,timeout=240)
    after=stack.rpc('checkpoints')
    assert all(after[k]['query_id']==before[k]['query_id'] for k in before if k in after)
    observed=stack.rpc('hdfs_records')['rows']
    for ack in first+second:
        assert sum((r['topic'],r['partition'],r['offset'])==(ack['topic'],ack['partition'],ack['offset']) for r in observed)==1
    poll(lambda: hits(stack,'music-rt-plays',{'match':{'track_key':dataset.track()}}),
         lambda rows: sum(r['_source']['plays'] for r in rows)==2,timeout=120,interval=3,guard=stack.guard)


@pytest.mark.parametrize('app',['spark-worker','music-api','kafka','hdfs-datanode'])
@case('CR-002','Owned component restart retains acknowledged records',210,kind='reliability',destructive=True,timeout=500)
def test_component_restart(stack,dataset,app):
    before=dataset.publish([dataset.event('before')],'music.events');stack.await_records(before)
    inflight=dataset.publish([dataset.event('inflight')],'music.events')
    stack.restart(app)
    after=dataset.publish([dataset.event('after')],'music.events');stack.await_records(before+inflight+after,timeout=240)
    poll(lambda: hits(stack,'music-rt-plays',{'match':{'track_key':dataset.track()}}),
         lambda rows: sum(r['_source']['plays'] for r in rows)==3,timeout=120,interval=3,guard=stack.guard)
    assert stack.http('/api/health')['status']==200
    if app=='hdfs-datanode':
        fresh=json.loads(stack.exec('qa-agent',['python','-u','-c',FRESH_HDFS_CODE],timeout=120))
        assert_fresh_acks(before+inflight+after,fresh)
        stack.trace('fresh_storage_after_fault','PASS',fresh)


@case('CR-003','Real ES unavailable then restored with checkpoint retry recovery',220,kind='reliability',destructive=True,timeout=500)
def test_es_outage(stack,dataset):
    before = dataset.chart_rows([dataset.track('before')])
    stack.await_records(dataset.publish(before))
    try:
        stack.es_fault('unavailable')
        # Kubernetes may remove the API from its Service when dependency readiness
        # fails. A request from the pod to loopback distinguishes API behavior.
        script = (
            'import urllib.request,urllib.error; '
            'opener=urllib.request.build_opener(); '
            'req=urllib.request.Request("http://127.0.0.1:8000/api/insights/lifecycle?days=7"); '
            'exec("try:\n print(opener.open(req, timeout=15).status)\n'
            'except urllib.error.HTTPError as exc:\n print(exc.code)")'
        )
        status = int(stack.exec('music-api', ['python', '-c', script]).strip())
        stack.trace('outage_api', 'OBSERVED', {'status': status, 'transport': 'pod-loopback'})
        assert status == 503
        published_ms = int(time.time() * 1000)
        records = dataset.chart_rows([dataset.track('during')], chart_id=dataset.prefix + '-outage')
        pending = dataset.publish(records)

        def sink_attempts():
            lines = stack.kube('logs', '-n', stack.namespace, 'deployment/es-gate', '--tail=300')
            records = [json.loads(line.removeprefix('QA_ES_FAULT ')) for line in lines.splitlines()
                       if line.startswith('QA_ES_FAULT ')]
            # The connector can fail while discovering the cluster, before bulk writes.
            connector = ('elasticsearch-hadoop', 'es-hadoop', 'commons-httpclient', '(java/')
            return [record for record in records if record['time_ms'] >= published_ms
                    and (any(name in record.get('agent', '').lower() for name in connector)
                         or '/music-insight-raw/' in record['path'])]
        attempts = poll(sink_attempts, timeout=105, interval=4, guard=stack.guard)
        stack.trace('real_sink_outage_observed', 'PASS', attempts)
    finally:
        stack.es_fault('')
    proof = stack.await_records(pending, timeout=240)
    recovered = [document for document in proof['es']['body']['docs'] if document['found']]
    assert len(recovered) == 1 and recovered[0]['_id'] == pending[0]['doc_id']
    assert dataset.insights('lifecycle')['status'] == 200
    stack.trace('es_recovery', 'PASS', {'doc_id': pending[0]['doc_id'], 'injected_to_visible_seconds':
                                      (int(time.time() * 1000) - published_ms) / 1000})


@case('CR-004','Real ES latency still permits chart reads',230,kind='reliability',destructive=True,timeout=300)
def test_dependency_latency(stack,dataset):
    try:
        stack.es_fault('latency')
        result=dataset.insights('lifecycle')
        stack.trace('latency_fault_requests','MEASURED',result)
        assert result['status']==200
    finally:
        stack.es_fault('')

def _percentile(values, quantile):
    samples = sorted(values)
    return samples[math.ceil(quantile * len(samples)) - 1]


@case('D1-PERF-001', 'Three bounded producer rates reconciled with Kafka, Spark and HDFS', 20,
      kind='performance', timeout=900)
def test_bounded_ingestion_and_api_latency(stack, dataset):
    all_results = []
    for rate in (5, 10, 20):
        rows = [dataset.event(f'r{rate}-{number}') for number in range(60)]
        messages = dataset.messages(rows, 'music.events')
        started = time.monotonic()
        acks = stack.rpc('publish', {'messages': messages, 'rate': rate}, timeout=80)
        duration = time.monotonic() - started
        assert len(acks) == len(rows)
        positions = {(a['topic'], a['partition'], a['offset']) for a in acks}
        observed = stack.rpc('observe', {'positions': acks}, timeout=90)
        assert {(a['topic'], a['partition'], a['offset']) for a in observed} == positions
        after_send = stack.rpc('checkpoints')
        committed = {}
        for line in after_send.get('ingest', {}).get('offset_log', []):
            if isinstance(line, dict):
                committed.update(line.get('music.events', {}))
        ending = stack.rpc('end_offsets')['music.events']
        lag = (sum(max(0, offset - committed.get(partition, 0)) for partition, offset in ending.items())
               if committed else None)
        proof = stack.await_records(acks, timeout=130)
        durable_at = time.monotonic()
        stored = [row for row in proof['hdfs']['rows']
                  if (row['topic'], row['partition'], row['offset']) in positions]
        assert len(stored) == len(rows) and len(positions) == len(rows)
        assert {json.loads(row['value'])['event_id'] for row in stored} == {row['event_id'] for row in rows}
        api_samples = [dataset.insights('lifecycle') for _ in range(5)]
        assert all(result['status'] == 200 for result in api_samples)
        samples = [item['latency_ms'] for item in api_samples]
        metrics = stack.http('/music-metrics-history/_search', method='POST', body={
            'size': 10, 'sort': [{'ts_ms': 'desc'}], 'query': {'bool': {'filter': [
                {'match_phrase': {'query': 'ingest_raw'}},
                {'range': {'ts_ms': {'gte': acks[0]['ack_ms']}}},
                {'range': {'input_rows': {'gt': 0}}},
            ]}}}, service='elasticsearch')
        stat = {'target_events_s': rate, 'acked_events': len(acks), 'reconciled_events': len(stored),
                'send_wall_seconds': duration, 'producer_events_s': len(acks) / duration,
                'lag_snapshot': lag, 'api_sample_count': len(samples),
                'api_latency_ms': {name: _percentile(samples, p)
                                   for name, p in [('p50', .5), ('p95', .95), ('p99', .99)]},
                'hdfs_observed_batch_id': proof['checkpoints']['ingest']['batch_id'],
                'spark_progress': metrics['body'] if metrics['status'] == 200 else None,
                'after_send_to_hdfs_verified_seconds': durable_at - started - duration,
                'es_progress_search_took_ms': metrics['body'].get('took') if metrics['status'] == 200 else None}
        try:
            stat['pod_metrics'] = stack.request('GET', '/apis/metrics.k8s.io/v1beta1/namespaces/'
                                                 + stack.namespace + '/pods')['items']
        except (OSError, KeyError):
            stat['pod_metrics'] = None
        stack.trace('controlled_load', 'MEASURED', stat)
        all_results.append(stat)
    stack.save('direction1-load.json', all_results)
