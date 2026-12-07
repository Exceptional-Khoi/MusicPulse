import json
import os
from types import SimpleNamespace

import pytest

from .support import case, isolated_function


@case('H03','ES connector writes use deterministic IDs and propagate save failure',technique='mocked connector/contract',expected='es.mapping.id retained; failed save not swallowed',environment='no real Elasticsearch/Spark')
@pytest.mark.parametrize('fail',[False,True])
def test_es_write_contract(source_root,fail):
    class Writer:
        options={}
        def format(self,name):self.format_name=name;return self
        def option(self,name,value):self.options={**self.options,name:value};return self
        def mode(self,value):return self
        def save(self):
            if fail:raise RuntimeError('partial bulk failure')
    writer=Writer();df=SimpleNamespace(write=writer)
    fn=isolated_function(source_root/'spark/jobs_common.py','es_write',{'ES_NODES':'isolated','ES_PORT':'9200'})
    if fail:
        with pytest.raises(RuntimeError):fn(df,'test-index','doc_id')
    else:fn(df,'test-index','doc_id')
    assert writer.options['es.mapping.id']=='doc_id'


@case('J02','Local ES output IDs cannot write outside their index directory',technique='security/path-traversal',expected='No escaped file',environment='temporary filesystem only')
def test_local_es_put_path(source_root,tmp_path):
    fn=isolated_function(source_root/'spark/jobs_common.py','es_put',{'ES_NODES':'','LOCAL_ES_OUT':str(tmp_path/'out'),'os':os,'json':json})
    try:fn('safe','../../escaped',{'value':'qa'})
    except (ValueError,OSError):pass
    assert not (tmp_path/'escaped.json').exists()


@case('H07','Insight raw IDs include topic/partition/offset and have their own checkpoint',technique='static AST contract',expected='Stable Kafka-position ID and distinct insight checkpoint',environment='source inspection, no exactly-once claim')
def test_insight_stream_identity(source_root):
    text=(source_root/'spark/speed_layer.py').read_text(encoding='utf-8')
    assert "F.concat_ws(':', 'topic'" in text
    assert "F.col('partition')" in text and "F.col('offset')" in text
    assert "CKPT + '/insight-raw'" in text
