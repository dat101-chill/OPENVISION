import unittest
from cpu_ranker import *
class TestRanker(unittest.TestCase):
 def test_train_and_json(self):
  train=[({'note':'gui file final, khong gui ban cu','candidates':['final','cu'],'draft':None},['final']),
   ({'note':'chua chot loai file','candidates':['final','cu'],'draft':'final'},[])]
  w,l=fit(train,epochs=10)
  self.assertEqual(len(l),10)
  self.assertLess(l[-1],l[0])
  self.assertEqual(len(distribution(json.loads(json.dumps(w)),train[0][0])),3)
 def test_only_valid_candidate_or_abstain(self):
  c={'note':'none','candidates':['one','two'],'draft':None}
  v,_=select({},c)
  self.assertIn(v,[[],['one'],['two']])
 def test_invalid_label(self):
  with self.assertRaises(ValueError):fit([({'note':'x','candidates':['y']},['bad'])])
 def test_legacy_naive_tie(self):
  self.assertEqual(lexical_baseline({'note':'both A B','candidates':['A','B']}),[])
 def test_metrics(self):
  self.assertEqual(metrics([{'expected':[],'predicted':['x']}])['false_select_on_abstain'],1)
if __name__=='__main__':unittest.main()
