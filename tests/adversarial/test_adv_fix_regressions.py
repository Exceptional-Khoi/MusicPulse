"""Hardening regressions added while fixing the campaign findings."""
import itertools
import json

import pytest

from .support import case, chart, full_chart
from .test_adv_api import archive, es_transport


@case('FX01','Rejected/unknown-size snapshot cannot prove chart departure',priority='P0',expected='No left_chart without a verified complete snapshot')
@pytest.mark.parametrize('fault',['invalid_rank','unknown_size','inconsistent_size'])
def test_invalid_snapshot_no_false_departure(model,fault):
    later=full_chart(['a','b'],day='2026-10-02')
    if fault=='invalid_rank':later[0]['rank']=0
    if fault=='unknown_size':
        for row in later:row['chart_size']=None
    if fault=='inconsistent_size':later[1]['chart_size']=3
    result=model.analyze_track_lifecycle([chart()]+later)
    assert next(row for row in result['items'] if row['track_id']=='x')['status']!='left_chart'


@case('FX02','Equal-time recrawl ties are deterministic under permutations',technique='metamorphic',expected='One source period, consistent result regardless of arrival order')
def test_snapshot_time_tie(model):
    rows=[chart(snapshot_id='a',rank=1),chart(snapshot_id='b',rank=2)]
    outputs=[model.analyze_track_lifecycle(list(p)) for p in itertools.permutations(rows)]
    assert outputs[0]==outputs[1] and outputs[0]['items'][0]['periods']==1


@case('FX03','Non-Latin title mixed with Latin cannot collide; Latin aliases stay compatible',technique='identity regression',expected='Distinct mixed-script keys; existing Latin key unchanged')
def test_unicode_identity_and_compatibility():
    from shared.textnorm import track_key
    assert track_key('夜 Song',['Artist'])!=track_key('青 Song',['Artist'])
    assert track_key('Đêm Mưa',['Đen'])=='dem-mua__den'


@case('FX05','Liveness survives dependency failure while readiness fails',technique='HTTP/deployment regression',priority='P0',expected='live 200, readiness503 for ES red/error, 200 yellow')
@pytest.mark.parametrize('status,body,ready',[(200,{'status':'red'},503),(503,{},503),(200,{'status':'yellow'},200)])
def test_separate_liveness_readiness(api_env,status,body,ready,source_root):
    import yaml
    api_env.monkeypatch.setenv('INSIGHT_BACKEND','elasticsearch')
    es_transport(api_env,lambda _:api_env.httpx.Response(status,json=body))
    assert api_env.client.get('/api/health').status_code==ready
    assert api_env.client.get('/api/live').status_code==200
    deployment=next(r for r in yaml.safe_load_all((source_root/'k8s/60-serving.yaml').read_text(encoding='utf-8')) if r and r['kind']=='Deployment')
    container=deployment['spec']['template']['spec']['containers'][0]
    assert container['livenessProbe']['httpGet']['path']=='/api/live'
    assert container['readinessProbe']['httpGet']['path']=='/api/health'


@case('FX06','chart_date has the same strict calendar contract as as_of',technique='HTTP/boundary',expected='400 invalid date format')
@pytest.mark.parametrize('date',['20261001','2026-W01-1','2026-02-30'])
def test_chart_date_strict(api_env,date):
    archive(api_env,[])
    assert api_env.client.get('/api/insights/countries',params={'chart_date':date}).status_code==400


@case('FX14','Dropping an invalid extra row must not silently promote snapshot completeness',technique='snapshot fault regression',priority='P0',expected='Invalid snapshot cannot prove departure; caller input unchanged')
def test_invalid_extra_row_not_promoted(model):
    later=full_chart(['a','b'],day='2026-10-02')+[chart('2026-10-02',0,'bad')]
    rows=[chart()]+later;before=json.dumps(rows,sort_keys=True)
    result=model.analyze_track_lifecycle(rows)
    assert next(r for r in result['items'] if r['track_id']=='x')['status']!='left_chart'
    assert json.dumps(rows,sort_keys=True)==before


@case('FX17','Lifecycle output identifies the platform separately from its provider',technique='schema/source regression',expected='Spotify and Apple visible as distinct sources with shared provider')
def test_lifecycle_platform_provenance(model):
    rows=[chart(source=source,data_provider='syndicator',chart_id='daily') for source in ['spotify','apple_music']]
    result=model.analyze_track_lifecycle(rows)['items']
    assert {r['source'] for r in result}=={'spotify','apple_music'}
    assert all(r['data_provider']=='syndicator' for r in result)
