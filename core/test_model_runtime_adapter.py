import unittest
from model_runtime_adapter import validate_request, build_prompt
class AdapterTest(unittest.TestCase):
    def test_reject_arbitrary_op_model_and_shape(self):
        for x in ({"op":"shell"},{"op":"load","model":"external"},{"op":"load","model":"4B","path":"C:evil"},{"op":"infer","task":"injected"},{"op":"stop","pid":1}):
            with self.assertRaises(ValueError): validate_request(x)
    def test_only_fixed_task_and_typed_draft(self):
        for x in ({"op":"infer","task":"review","draft":["X"]},{"op":"infer","task":"review","draft":["A1","A1"]},{"op":"infer","task":"review","draft":"A1"}):
            with self.assertRaises(ValueError):validate_request(x)
        self.assertEqual(validate_request({"op":"infer","task":"review","draft":["A1"]})["draft"],["A1"])
    def test_fixed_prompt_has_no_actual_tools(self):
        p=build_prompt("review", ["A1"], "local")
        self.assertNotIn("tools",p)
        self.assertIn("A1",p["messages"][-1]["content"])
        self.assertFalse(p["stream"])
if __name__=="__main__":unittest.main()
