import unittest,json,threading
from http.server import HTTPServer, BaseHTTPRequestHandler
from core import Event
from local_linker import LocalLinker

def goal():return Event("task","g1","goal","P1","2026-12-28T09:00:00+07:00","2026-12-28T09:00:00+07:00",{"goal_id":"demo","deadline":"2026-12-28T09:30:00+07:00","artifacts":["A","B"],"note":"A dùng nộp, B diễn tập"})
class Handler(BaseHTTPRequestHandler):
    def log_message(self,*args):pass
    def do_POST(self):
        self.server.request_json=json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.server.request_path=self.path
        self.server.request_auth=self.headers.get("Authorization")
        body=json.dumps({"choices":[{"message":{"content":json.dumps({"artifact":"A","evidence":"task:g1"})}}]}).encode()
        self.send_response(200);self.send_header("Content-Type","application/json");self.end_headers();self.wfile.write(body)
class ClientTest(unittest.TestCase):
    def test_local_api(self):
        with HTTPServer(("127.0.0.1",0),Handler) as srv:
            thread=threading.Thread(target=srv.serve_forever,daemon=True);thread.start()
            try:
                l=LocalLinker("127.0.0.1",srv.server_port,"test-model","token")
                self.assertEqual(l(goal()),{"artifact":"A","evidence":"task:g1"})
                self.assertEqual(srv.request_path,"/v1/chat/completions")
                self.assertEqual(srv.request_auth,"Bearer token")
                self.assertEqual(srv.request_json["model"],"test-model")
                self.assertIn("json_schema",srv.request_json["response_format"])
            finally:srv.shutdown();thread.join(2)
    def test_external_endpoint_prevented(self):
        for host in ["google.com","192.168.1.20","localhost.evil","127.0.0.1.evil"]:
            with self.assertRaises(ValueError):LocalLinker(host,1234,"m")
    def test_bad_port(self):
        with self.assertRaises(ValueError):LocalLinker("127.0.0.1",0,"m")
if __name__=="__main__":unittest.main()

