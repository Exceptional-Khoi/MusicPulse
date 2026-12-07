import asyncio
import json
import sys
from pathlib import Path

import httpx
from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'serving'))
import api
import comment_topics as topics


def test_report_counts_evidence_and_reuses_sample(tmp_path, monkeypatch):
    monkeypatch.setenv('INSIGHT_BACKEND', 'archive')
    monkeypatch.setenv('INSIGHT_DATA_DIR', str(tmp_path))
    monkeypatch.setenv('OPENAI_API_KEY', 'test')
    monkeypatch.setenv('COMMENT_REPORT_DB', str(tmp_path/'reports.sqlite'))
    monkeypatch.setattr(topics, 'ROOT', tmp_path)
    start, end = topics.bounds(topics.date(2026,10,7), 7)
    base = dict(record_type='comment', track_key='song', title='Song', comment_sort='recent',
                published_ms=start, author_hash='private', text='Hay quá!')
    rows = [dict(base,comment_id='a'),dict(base,comment_id='a'),dict(base,comment_id='b'),
            dict(base,comment_id='outside',published_ms=end),dict(base,comment_id='blank',text=' ')]
    (tmp_path/'comments.jsonl').write_text('\n'.join(map(json.dumps,rows)),encoding='utf8')
    calls = []
    async def classify(client, model, batch, previous):
        calls.append(batch)
        assert all(set(row)=={'id','text'} for row in batch)
        return topics.Groups(keywords=[topics.Keyword(label='hay',variants=['Hay']),
                                       topics.Keyword(label='không có',variants=[])],
                             topics=[topics.Topic(label='Khen',description='Khán giả thích bài.',
                                                  ids=[0,1,1,100])])
    monkeypatch.setattr(topics,'classify',classify)
    client = TestClient(api.app)
    params = dict(as_of='2026-10-07', days=7, sort='recent')
    assert client.get('/api/comments/tracks',params=params).json()['items']==[{'key':'song','title':'Song'}]
    response = client.post('/api/comments/report',json=dict(params,track='song'))
    assert response.status_code==200
    report = response.json()
    assert report['sample_size']==report['keywords'][0]['count']==report['topics'][0]['count']==2
    assert len(report['keywords'])==1
    assert {entry['id'] for entry in report['topics'][0]['evidence']}=={'a','b'}
    assert client.post('/api/comments/report',json=dict(params,track='song')).json()==report
    assert len(calls)==1
    assert client.post('/api/comments/report',json=dict(params,track='missing')).status_code==404
    assert client.post('/api/comments/report',json=dict(params,track='song',limit=501)).status_code==422


def test_gateway_request_and_provider_specific_cache(tmp_path, monkeypatch):
    monkeypatch.setattr(topics, 'ROOT', tmp_path)
    monkeypatch.setenv('OPENAI_API_KEY', 'test-gateway-key')
    monkeypatch.setenv('OPENAI_BASE_URL', 'https://gateway.example/v1/')
    monkeypatch.setenv('OPENAI_MODEL', 'test-model')
    monkeypatch.setenv('COMMENT_DISABLE_THINKING', 'true')
    monkeypatch.setenv('COMMENT_REPORT_DB', str(tmp_path/'reports.sqlite'))
    monkeypatch.setenv('COMMENT_DAILY_LIMIT', '20')
    calls = []

    def respond(request):
        assert request.headers['Authorization'] == 'Bearer test-gateway-key'
        payload = json.loads(request.content)
        calls.append((str(request.url), payload))
        assert payload['model'] == 'test-model'
        assert payload['response_format']['json_schema']['strict'] is True
        assert payload['response_format']['json_schema']['schema']['additionalProperties'] is False
        return httpx.Response(200, json={'choices': [{'finish_reason': 'stop', 'message': {
            'content': json.dumps({'keywords': [{'label': 'nhớ nhà', 'variants': []}],
                                  'topics': [{'label': 'Câu hát gợi nỗi nhớ nhà',
                                              'description': 'Người viết liên hệ câu hát với nhà.',
                                              'ids': [0]}]})}}]})

    original = httpx.AsyncClient
    monkeypatch.setattr(topics.httpx, 'AsyncClient',
                        lambda **kwargs: original(transport=httpx.MockTransport(respond), **kwargs))
    rows = [dict(comment_id='c1', text='Câu hát này làm mình nhớ nhà.', title='Bài thật')]
    scope = dict(track='song', start_ms=0, end_ms=1, sort='all', sample_sorts=['recent'])

    async def run():
        first = await topics.build_report(rows, scope)
        assert first['sample_size'] == first['topics'][0]['count'] == 1
        assert first['keywords'][0]['count'] == 1
        assert await topics.build_report(rows, scope) == first
        assert len(calls) == 1
        assert calls[0][0] == 'https://gateway.example/v1/chat/completions'
        assert calls[0][1]['chat_template_kwargs'] == {'enable_thinking': False}
        monkeypatch.setenv('COMMENT_DISABLE_THINKING', 'false')
        await topics.build_report(rows, scope)
        assert len(calls) == 2
        assert 'chat_template_kwargs' not in calls[-1][1]
        monkeypatch.setenv('OPENAI_BASE_URL', 'https://other-gateway.example/v1')
        await topics.build_report(rows, scope)
        assert calls[-1][0] == 'https://other-gateway.example/v1/chat/completions'
        assert len(calls) == 3

    asyncio.run(run())


def test_default_ai_endpoint(tmp_path, monkeypatch):
    monkeypatch.setattr(topics, 'ROOT', tmp_path)
    monkeypatch.delenv('OPENAI_BASE_URL', raising=False)
    assert topics.ai_base_url() == 'https://api.openai.com/v1'
