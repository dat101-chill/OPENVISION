import unittest,os,tempfile,pathlib,sys,json
from unittest.mock import patch
from astra_coach import coach,_read_corpus,CORPUS
from worker_runtime_adapter import payload,inference_payload,parse_answer
SAMPLE={'goal_id':'synthetic','note':'Nop ban cuoi, chua ro loai file.','candidates':['video','page'],'draft':'page'}
class TestAstraCoach(unittest.TestCase):
 def test_default_unchanged(self):
  with patch.dict(os.environ,{'VISION_ASTRA_WORKER_COACH':'0'}):
   self.assertEqual(inference_payload(SAMPLE,'model'),payload(SAMPLE,'model'))
 def test_optin_exact_payload_and_current_schema(self):
  base=payload(SAMPLE,'model')
  with patch.dict(os.environ,{'VISION_ASTRA_WORKER_COACH':'1'}):
   p=inference_payload(SAMPLE,'model')
  self.assertEqual(len(base['messages']),2)
  self.assertEqual(len(p['messages']),6)
  self.assertEqual(p['messages'][-1],base['messages'][-1])
  self.assertEqual(p['response_format'],base['response_format'])
  self.assertEqual(p['max_tokens'],base['max_tokens'])
  self.assertIsNone(parse_answer('{"selected":[]}',SAMPLE))
  with self.assertRaises(ValueError):parse_answer('{"selected":["train_id"]}',SAMPLE)
 def test_research_parity(self):
  sys.path.insert(0,str(pathlib.Path(__file__).parent.parent/'training'/'tuat-lab'))
  from eval_worker import coach_payload,read_jsonl,ASTRA
  p,_=coach_payload(SAMPLE,'model',read_jsonl(ASTRA/'worker_train.jsonl'))
  self.assertEqual(coach(payload(SAMPLE,'model'),SAMPLE),p)
 def test_changed_corpus_refused(self):
  with tempfile.TemporaryDirectory() as t:
   p=pathlib.Path(t)/'bad.jsonl';p.write_bytes(CORPUS.read_bytes()+b'\n')
   with self.assertRaises(ValueError):_read_corpus(p)
if __name__=='__main__':unittest.main()
