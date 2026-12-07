"""Phase-2 regressions exploring neighboring high-risk branches."""
import threading

import pytest

from .support import case, chart, full_chart


@case('X01','A late partial recrawl does not justify departure or union with old full snapshot',technique='regression/state-transition',priority='P0',expected='No false left_chart; one source period per recrawl')
def test_latest_partial_recrawl(model):
    old=full_chart(['a','b'],day='2026-10-02',snapshot_id='old',crawled_at='2026-10-02T10:00:00Z')
    new=[chart('2026-10-02',1,'a',snapshot_id='new',crawled_at='2026-10-02T11:00:00Z')]
    rows=[chart()]+old+new
    for data in (rows,rows[::-1]):
        x=next(r for r in model.analyze_track_lifecycle(data)['items'] if r['track_id']=='x')
        assert x['status']=='insufficient_data' and x['periods']==1


@case('X04','Real HTTP adapter retries selected status codes, not auth/not-found',technique='loopback HTTP/fault-injection',expected='3 attempts for 429/503, 1 for 401/403/404; no external calls',environment='stdlib loopback HTTP server; requests transport real')
@pytest.mark.parametrize('status,attempts',[(429,3),(503,3),(401,1),(403,1),(404,1)])
def test_real_local_retry(status,attempts,monkeypatch):
    from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
    import common
    import urllib3.util.retry
    calls=[]
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            calls.append(1);self.send_response(status if len(calls)<3 else 200)
            self.send_header('Content-Length','2');self.end_headers();self.wfile.write(b'{}')
        def log_message(self,*args):pass
    monkeypatch.setattr(urllib3.util.retry.Retry,'get_backoff_time',lambda self:0)
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
    thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    session=common.http_session()
    try:
        response=session.get('http://127.0.0.1:'+str(server.server_port),timeout=3)
        assert len(calls)==attempts
        assert response.status_code==(200 if attempts==3 else status)
    finally:
        session.close();server.shutdown();server.server_close();thread.join(3)
