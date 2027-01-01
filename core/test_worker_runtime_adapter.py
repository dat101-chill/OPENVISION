import unittest,json
from worker_runtime_adapter import validate,payload,parse_answer
class WorkerAdapter(unittest.TestCase):
    def setUp(self):self.c={"goal_id":"G","note":"Final HTML demo","candidates":["web","video"],"draft":None}
    def test_allowed(self):
        self.assertEqual(validate({"op":"infer_context","context":self.c})["context"],self.c)
        schema=payload(self.c,"local")["response_format"]["json_schema"]["schema"]
        self.assertEqual(schema["properties"]["selected"]["items"]["enum"],["web","video"])
    def test_no_shell_or_path(self):
        for x in ({"op":"shell","command":"dir"},{"op":"load","model":"C:/test.gguf"},{"op":"infer","task":"semantic"},{"op":"stop","pid":1}):
            with self.assertRaises(ValueError):validate(x)
    def test_context_bounds(self):
        for key,value in (("note","x"*601),("candidates",["web","web"]),("candidates",["../web"]),("draft","other"),("goal_id","x/y")):
            with self.assertRaises(ValueError):validate({"op":"infer_context","context":self.c|{key:value}})
    def test_selected_contract(self):
        self.assertEqual(parse_answer('{"selected":["web"]}',self.c),"web")
        self.assertIsNone(parse_answer('{"selected":[]}',self.c))
        for d in ({"selected":["other"]},{"selected":["web","video"]},{"selected":"web"},{"selected":["web"],"action":"delete"}):
            with self.assertRaises(ValueError):parse_answer(json.dumps(d),self.c)

