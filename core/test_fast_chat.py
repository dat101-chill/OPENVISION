import unittest, json, io, threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from unittest.mock import patch
from fast_chat import Chat, parse_stream

def frames(*chunks, done=True):
    data = b"".join(("data: "+json.dumps({"choices":[{"delta":c}]},ensure_ascii=False)+"\n\n").encode("utf-8") for c in chunks)
    return io.BytesIO(data+(b"data: [DONE]\n\n" if done else b""))

class StreamTests(unittest.TestCase):
    def test_vietnamese_and_reasoning(self):
        result = list(parse_stream(frames({"reasoning_content":"internal"},{"content":"Ch\u00e0o "},{"content":"b\u1ea1n!"})))
        self.assertEqual(result, ["Ch\u00e0o ", "b\u1ea1n!"])
    def test_partial_stream_not_success(self):
        with self.assertRaises(RuntimeError):
            list(parse_stream(frames({"content":"partial"},done=False)))
    def test_empty_response(self):
        with self.assertRaises(RuntimeError):
            list(parse_stream(frames({"role":"assistant"})))
    def test_reject_remote(self):
        with self.assertRaises(ValueError): Chat("example.com", 8080, "model")
    def test_history_and_payload(self):
        chat=Chat("127.0.0.1",8080,"model")
        for i in range(5): chat.remember(str(i), "reply")
        payload = chat.payload("xin chao")
        self.assertEqual(len(payload["messages"]),6)
        self.assertEqual(payload["messages"][1]["content"],"3")
        self.assertEqual(payload["messages"][-1]["content"],"xin chao")
        self.assertTrue(payload["stream"])
        self.assertEqual(payload["max_tokens"],64)
    def test_reject_long_or_empty_input(self):
        chat=Chat("127.0.0.1",8080,"model")
        for prompt in ("", " "*8, "x"*401):
            with self.assertRaises(ValueError): chat.payload(prompt)
    def test_real_loopback_http(self):
        received=[]
        class Handler(BaseHTTPRequestHandler):
            def log_message(self,*args): pass
            def do_POST(self):
                received.append((self.path, self.headers.get("Authorization"),json.loads(self.rfile.read(int(self.headers["Content-Length"])))))
                self.send_response(200)
                self.send_header("Content-Type","text/event-stream")
                self.end_headers()
                self.wfile.write(frames({"content":"Ch\u00e0o "},{"content":"b\u1ea1n!"}).read())
                self.wfile.flush()
        with HTTPServer(("127.0.0.1",0),Handler) as server:
            th=threading.Thread(target=server.handle_request);th.start()
            try:
                chat=Chat("127.0.0.1",server.server_port,"test","test-key")
                chunks=[]
                result=chat.reply("Xin chao",chunks.append)
                self.assertEqual(result["answer"],"Ch\u00e0o b\u1ea1n!")
                self.assertEqual("".join(chunks),result["answer"])
                self.assertLessEqual(result["ttft_s"],result["total_s"])
                self.assertEqual(received[0][0],"/v1/chat/completions")
                self.assertEqual(received[0][1],"Bearer test-key")
                self.assertEqual(len(chat.history),1)
            finally: th.join(5)

    def test_no_tools(self):
        chat=Chat("127.0.0.1",8080,"model")
        self.assertNotIn("tools",chat.payload("hello"))

if __name__=="__main__": unittest.main()

