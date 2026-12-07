import pytest
from hypothesis import given, settings, strategies as st

from .support import case, full_chart


@case('P02','Duplicating a valid snapshot preserves map winners',technique='property/metamorphic',priority='P0',inputs='150 generated unique chart sets',expected='Same winners and scores after identical record duplication',risk='Duplicate-heavy ingestion invalidates complete charts')
@pytest.mark.qa_property
@settings(max_examples=150,deadline=None)
@given(st.lists(st.integers(0,9),min_size=1,max_size=5,unique=True))
def test_country_duplicate_invariance(model,ids):
    rows=full_chart(list(map(str,ids)))+full_chart(list(map(str,ids)),'TH')
    query = dict(feature='countries', days=1, as_of='2026-10-01', countries=['VN', 'TH'])
    base = model.analyze(rows, **query)
    duplicate = model.analyze(rows * 2, **query)
    assert {item['country'] for item in base['items']} == {'VN', 'TH'}
    assert duplicate['items'] == base['items']


@case('P05','Equivalent NFC/NFD/case forms keep normalization stable',technique='property/metamorphic',inputs='200 Unicode text samples',expected='Idempotent, canonical-normalization invariant')
@pytest.mark.qa_property
@settings(max_examples=200,deadline=None)
@given(st.text(alphabet='abc XYZàáảãạăâêđĐ🎵日',max_size=70))
def test_unicode_normalization(source_root,text):
    import unicodedata
    from shared import textnorm
    result=textnorm.norm_text(text)
    assert textnorm.norm_text(result)==result
    assert textnorm.norm_text(unicodedata.normalize('NFD',text))==result
