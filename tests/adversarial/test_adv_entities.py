import unicodedata

import pytest

from .support import case


@case('F01','Case, accents, NFC/NFD, punctuation and whitespace normalize equivalently',technique='metamorphic',expected='Same key for orthographic aliases')
@pytest.mark.parametrize('title',['Đêm Mưa','  ĐÊM   MƯA ','Đêm-Mưa',unicodedata.normalize('NFD','Đêm Mưa')])
def test_key_aliases(title):
    from shared import textnorm
    assert textnorm.track_key(title,['Đen'])==textnorm.track_key('Đêm Mưa',['Đen'])


@case('F02','Distinct non-Latin track IDs must not collapse to unknown',technique='entity-resolution/partition',priority='P1',expected='Different keys for distinct Japanese/Thai titles',risk='False cross-language merges')
@pytest.mark.parametrize('a,b',[('夜に駆ける','青と夏'),('เพลงรัก','ความฝัน')])
def test_nonlatin_key_collision(a,b):
    from shared import textnorm
    assert textnorm.track_key(a,['Artist'])!=textnorm.track_key(b,['Artist'])


@case('F03','Original/remix/live/acoustic/cover versions retain meaningful distinctions',technique='entity-resolution/partition',expected='Distinct keys when version title differs')
@pytest.mark.parametrize('version',['Remix','Live','Acoustic','Cover','Sped Up'])
def test_version_separation(version):
    from shared import textnorm
    assert textnorm.track_key('Song',['Artist'])!=textnorm.track_key('Song ('+version+')',['Artist'])


@case('F04','Different primary artists are not merged merely by title',technique='equivalence',expected='Different identities')
def test_artist_identity():
    from shared import textnorm
    assert textnorm.track_key('Song',['A'])!=textnorm.track_key('Song',['B'])


@case('F10','Count parser uses Vietnamese million suffix TR before trillion T',technique='boundary/differential',expected='1 TR = 1000000; 2.5K = 2500')
@pytest.mark.parametrize('text,expected',[('1 TR',1000000),('2,5K',2500),('1.234',1234),('12 N',12000)])
def test_count_units(text,expected):
    from shared import textnorm
    assert textnorm.parse_count(text)==expected
