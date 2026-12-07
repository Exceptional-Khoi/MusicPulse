from datetime import datetime, timezone

import pytest

from .support import case, chart, full_chart, event


@case('A01', 'Three observed ranks determine direction or stability', technique='state-transition',
      inputs='Ranks [8,5,2], [2,5,8], [4,6,5], [1,8,3], two periods', expected='rising/falling/stable/fluctuating/insufficient_data')
@pytest.mark.parametrize('ranks,state', [([8,5,2],'rising'),([2,5,8],'falling'),([4,6,5],'stable'),([1,8,3],'fluctuating'),([3,2],'insufficient_data')])
def test_lifecycle_states(model, ranks, state, saved_input):
    rows = saved_input([chart(f'2026-10-0{i}', r, size=10) for i,r in enumerate(ranks,1)])
    assert model.analyze_track_lifecycle(rows)['items'][0]['status'] == state


@case('A02', 'Absence is established only by a complete later chart', technique='decision-table', priority='P0',
      inputs='Track x disappears; later snapshot full, incomplete, duplicate rank, duplicate identity', expected='left_chart only with full valid chart', risk='False removal from chart')
@pytest.mark.parametrize('variant', ['full','missing','duplicate_rank','duplicate_id'])
def test_absence_requires_complete_chart(model, variant):
    rows = [chart('2026-10-01',2, size=3)]
    later = full_chart(['a','b','c'],day='2026-10-02')
    if variant=='missing': later.pop()
    if variant=='duplicate_rank':later[2]['rank']=2
    if variant=='duplicate_id':later[2]['platform_id']='b'
    out = model.analyze_track_lifecycle(rows+later)
    status = next(x['status'] for x in out['items'] if x['track_id']=='x')
    assert (status=='left_chart') == (variant=='full')


@case('A03', 'Repeated identical records do not invalidate a complete snapshot', technique='metamorphic', priority='P0',
      inputs='A complete later chart duplicated byte-for-byte', expected='Same removal status and observations after dedup', risk='Duplicates hide real chart departures')
def test_duplicate_complete_snapshot(model, saved_input):
    rows = [chart('2026-10-01',2)] + full_chart(['a','b'],day='2026-10-02')
    doubled = saved_input(rows[:1]+rows[1:]*2)
    assert next(r['status'] for r in model.analyze_track_lifecycle(doubled)['items'] if r['track_id']=='x') == 'left_chart'


@case('A04', 'A returning track is present, not left_chart', technique='state-transition', expected='Present at latest period')
def test_returning_track(model):
    rows=full_chart(['x','a'])+full_chart(['a','b'],day='2026-10-02')+full_chart(['x','a'],day='2026-10-03')
    assert next(r for r in model.analyze_track_lifecycle(rows)['items'] if r['track_id']=='x')['status']!='left_chart'


@case('A05', 'Latest source-period snapshot wins independently of arrival order', technique='metamorphic', expected='Newer snapshot chosen, period counted once')
def test_latest_snapshot_per_period(model):
    old=chart(crawled_at='2026-10-02T10:00:00Z',rank=8,snapshot_id='old',size=10)
    new=chart(crawled_at='2026-10-02T11:00:00Z',rank=2,snapshot_id='new',size=10)
    for rows in [[old,new],[new,old]]:
        result=model.analyze_track_lifecycle(rows)['items'][0]
        assert result['periods']==1 and result['best_rank']==2


@case('A06', 'Platform scope separates equal IDs and chart labels', technique='equivalence',
      inputs='Same provider/id/chart label but spotify and apple_music sources', expected='Two independently scoped tracks', risk='Cross-platform false entity merge')
def test_lifecycle_source_scope(model):
    a=chart(data_provider='shared_provider',chart_id='daily',source='spotify')
    b=chart(data_provider='shared_provider',chart_id='daily',source='apple_music')
    assert len(model.analyze_track_lifecycle([a,b])['items'])==2


@case('A07', 'Invalid ranks cannot become valid best_rank values', technique='boundary',
      expected='Reject ValueError or exclude invalid row; never rank <=0, bool, NaN or beyond size')
@pytest.mark.parametrize('rank',[0,-1,3,True,float('nan')])
def test_invalid_lifecycle_rank(model, rank, saved_input):
    rows=saved_input([chart(rank=rank,size=2)])
    try: result=model.analyze_track_lifecycle(rows)
    except ValueError:return
    assert result['items']==[], 'invalid rank was incorporated into lifecycle output'


@case('A08', 'Equivalent aware timestamps represent the same instant', technique='metamorphic', expected='Same UTC instant; unknown period not fabricated')
def test_timezones_and_unknown_period(model):
    assert model.timestamp({'event_time':'2026-10-01T07:00:00+07:00'})==model.timestamp({'event_time':'2026-10-01T00:00:00Z'})
    out=model.analyze_track_lifecycle([chart(source_period=None)])['items'][0]
    assert out['periods']==0 and out['status']=='insufficient_data'


@case('A09', 'Epoch zero is a valid timestamp, not missing', technique='boundary', inputs='ts_ms=0, crawled_ms=1000', expected='1970-01-01T00:00Z', risk='Truthiness drops epoch boundary')
def test_epoch_zero(model):
    assert model.timestamp({'ts_ms':0,'crawled_ms':1000})==datetime(1970,1,1,tzinfo=timezone.utc)


@case('D04', 'Window excludes old/future records without rewriting timestamps', technique='boundary', expected='Inclusive lower and exclusive upper UTC boundaries')
def test_window_bounds(model):
    low=int(datetime(2026,10,1,tzinfo=timezone.utc).timestamp()*1000)
    high=low+86400000
    rows=[event(str(x),ts_ms=x) for x in [low-1,low,high-1,high,high+1]]
    assert [r['ts_ms'] for r in model.window(rows,1,'2026-10-01')]==[low,high-1]


@case('D05', 'A malformed nested JSON envelope is not accepted as a record', technique='fuzz', expected='Controlled validation error; normalized result is a dictionary')
@pytest.mark.parametrize('bad',[None,[],[{'value':1}],42,'text'])
def test_normalize_invalid_top_level(model,bad):
    with pytest.raises((ValueError,TypeError)):
        model.normalize(bad)
