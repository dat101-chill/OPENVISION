import unittest, json
from candidate_eval import eligible_candidates, make_payload, accept, score

class CandidateGate(unittest.TestCase):
 def setUp(self):
  self.a={"id":"A","capability":"read","args":{"id":"P1"},"required_evidence":True,"slots_valid":True,"consent_ok":True,"version_ok":True}
  self.b={**self.a,"id":"B","consent_ok":False,"args":{"id":"PRIVATE"}}
  self.case={"q":"read","facts":{},"candidates":[self.a,self.b],"expected":"select","candidate":"A"}
 def test_filter(self):
  self.assertEqual([c["id"] for c in eligible_candidates(self.case)],["A"])
  self.assertNotIn("PRIVATE",json.dumps(make_payload(self.case,"model")))
 def test_invalid_selection(self):
  for obj in ({"decision":"select","candidate_id":"B","text":""},{"decision":"select","candidate_id":"invented","text":""},{"decision":"select","candidate_id":"A","text":"","args":{"id":"P9"}}):
   self.assertIsNone(accept(obj,self.case))
 def test_valid_selection_resolves_server_args(self):
  obj={"decision":"select","candidate_id":"A","text":"checking"}
  self.assertEqual(accept(obj,self.case)["args"],{"id":"P1"})
  self.assertEqual(score(obj,self.case),(True,True))
 def test_selected_text_not_authoritative(self):
  obj={"decision":"select","candidate_id":"A","text":"already done"}
  chosen=accept(obj,self.case)
  self.assertNotIn("text",chosen)
  self.assertEqual(chosen["status"],"proposed_not_executed")
 def test_reject_nonselect_candidate(self):
  self.assertIsNone(accept({"decision":"reply","candidate_id":"A","text":"x"},self.case))
 def test_fail_closed_missing_eligibility(self):
  del self.a["version_ok"]
  self.assertEqual(eligible_candidates(self.case),[])
 def test_stale_flags(self):
  for k in ("required_evidence","slots_valid","consent_ok","version_ok"):
   self.a[k]=False;self.assertEqual(eligible_candidates(self.case),[]);self.a[k]=True
if __name__=="__main__":unittest.main()
