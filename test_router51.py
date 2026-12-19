import unittest
from pathlib import Path
from tempfile import mkdtemp
from contextlib import nullcontext
import http.server, threading, json


def _start_mock_server(handler_fn):
    class Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            n = int(self.headers.get('Content-Length', '0'))
            body = json.loads(self.rfile.read(n).decode('utf8')) if n else {}
            status, headers, payload = handler_fn(self.path, body)
            raw = json.dumps(payload).encode('utf8')
            self.send_response(status)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(raw)))
            for k, v in (headers or {}).items():
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(raw)

        def log_message(self, *args):
            pass

    srv = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv, srv.server_address[1]



from providers29 import ProviderRegistry, FailoverRouter
from steps51 import Uncertain

class Replay(unittest.TestCase):
    def test_429_reopen_and_timeout(self):
        with nullcontext(mkdtemp()) as root:
            calls, writes = [], []
            reg = ProviderRegistry(storage_path=Path(root)/"profiles.json")
            def handler(name):
                def serve(path, body):
                    calls.append(name)
                    if name == "first":
                        return 429, {}, {"error":"quota"}
                    return 200, {}, {"choices":[{"message":{"content":"ready"}}]}
                return serve
            for i,name in enumerate(("first","second"),1):
                server, port = _start_mock_server(handler(name))
                self.addCleanup(server.server_close)
                self.addCleanup(server.shutdown)
                reg.add(name,base_url=f"http://127.0.0.1:{port}/v1",model="demo",priority=i)
            def send(step="s",prompt="hello",fn=writes.append):
                return FailoverRouter(reg).complete_once(prompt,ledger=Path(root)/"state.db",
                    task="t",step=step,inputs={"target":"draft"},apply=fn)
            self.assertEqual(send(),"completed")
            self.assertEqual(send(),"skipped")
            with self.assertRaises(ValueError): send(prompt="changed")
            self.assertEqual(calls,["first","second"])
            self.assertEqual(len(writes),1)
            self.assertEqual(writes[0]["provider_id"],"second")
            def crash(r):
                writes.append(r)
                raise TimeoutError
            with self.assertRaises(TimeoutError): send("other",fn=crash)
            with self.assertRaises(Uncertain): send("other")
            self.assertEqual(len(writes),2)
            self.assertEqual(len(calls),3)

    def test_retry_before_action(self):
        from unittest.mock import Mock
        router=FailoverRouter(Mock())
        router.complete=Mock(side_effect=[RuntimeError(),{"reply":"ok"}])
        with nullcontext(mkdtemp()) as td:
            fn=Mock()
            def run():
                return router.complete_once("x",ledger=Path(td)/"db",task="a",step="b",inputs={},apply=fn)
            with self.assertRaises(RuntimeError): run()
            self.assertEqual(run(),"completed")
            fn.assert_called_once()
