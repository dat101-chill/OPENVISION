import unittest
from core import Event, Store, Vision, normalize_webhook, normalize_review_row

def ev(src, eid, kind, occ, obs, data, project="P1"):
    return Event(src, eid, kind, project, f"2026-12-28T{occ}:00+07:00", f"2026-12-28T{obs}:00+07:00", data)
def goal(eid="g1", note="Bản hội đồng là A; B chỉ tập.", project="P1", deadline="09:30", required=None):
    data={"goal_id":"demo","deadline":f"2026-12-28T{deadline}:00+07:00","artifacts":["A","B"],"note":note}
    if required is not None:data["required_artifact"]=required
    return ev("task",eid,"goal","09:00","09:00",data,project)
def build(eid="b1", status="failed", occ="09:04", obs="09:04", project="P1", artifact="A"):
    return ev("ci",eid,"build",occ,obs,{"artifact":artifact,"status":status},project)
def now(t):return f"2026-12-28T{t}:00+07:00"
def mock(g):
    return {"artifact":"A","evidence":g.ref}
class TestCore(unittest.TestCase):
    def setUp(self):
        self.s=Store(":memory:")
        self.v=Vision(self.s,mock)
    def tearDown(self):self.s.close()
    def test_source_dedupe(self):
        e=goal();self.assertTrue(self.s.ingest(e));self.assertFalse(self.s.ingest(e))
        e2=ev("other","g1","goal","09:00","09:00",e.data)
        self.assertTrue(self.s.ingest(e2));self.assertEqual(len(self.s.visible(now("09:04"))),2)
    def test_conflicting_duplicate_rejected(self):
        self.s.ingest(build())
        with self.assertRaises(ValueError):self.s.ingest(build(status="passed"))
    def test_future_observation_not_visible(self):
        self.s.ingest(goal());self.s.ingest(build(obs="09:26"))
        self.assertEqual(self.v.evaluate(now("09:20"))[0]["decision"],"no_action")
        self.assertEqual(self.v.evaluate(now("09:26"))[0]["decision"],"alert")
    def test_wrong_project(self):
        self.s.ingest(goal());self.s.ingest(build(project="P2"))
        self.assertEqual(self.v.evaluate(now("09:20"))[0]["decision"],"no_action")
    def test_wrong_artifact(self):
        self.s.ingest(goal());self.s.ingest(build(artifact="B"))
        self.assertEqual(self.v.evaluate(now("09:20"))[0]["decision"],"no_action")
    def test_open_and_repeated_alert(self):
        self.s.ingest(goal());self.s.ingest(build())
        self.assertEqual(self.v.evaluate(now("09:05"))[0]["decision"],"digest")
        item=self.v.evaluate(now("09:12"))[0];self.assertEqual(item["decision"],"alert")
        self.assertEqual(item["evidence"],["task:g1","ci:b1"])
        self.assertEqual(self.v.evaluate(now("09:13"))[0]["decision"],"already_alerted")
        self.assertEqual(len(self.s.outbox()),1)
    def test_recovery_and_late_stale_event(self):
        self.s.ingest(goal());self.s.ingest(build());self.v.evaluate(now("09:15"))
        self.s.ingest(build("b2","passed","09:16","09:16"))
        self.assertEqual(self.v.evaluate(now("09:16"))[0]["decision"],"resolved")
        self.s.ingest(build("b0","failed","09:03","09:17"))
        self.assertEqual(self.v.evaluate(now("09:17"))[0]["decision"],"no_action")
        self.assertEqual([r["kind"] for r in self.s.outbox()],["alert","resolved"])
    def test_reopened_episode(self):
        self.s.ingest(goal());self.s.ingest(build());self.v.evaluate(now("09:15"))
        self.s.ingest(build("b2","passed","09:16","09:16"));self.v.evaluate(now("09:16"))
        self.s.ingest(build("b3","failed","09:17","09:17"))
        self.assertEqual(self.v.evaluate(now("09:17"))[0]["decision"],"alert")
    def test_new_failure_same_episode_not_duplicate(self):
        self.s.ingest(goal());self.s.ingest(build());self.v.evaluate(now("09:15"))
        self.s.ingest(build("b2","failed","09:16","09:16"))
        self.assertEqual(self.v.evaluate(now("09:16"))[0]["decision"],"already_alerted")
    def test_ambiguous(self):
        self.s.ingest(goal(note="Dùng bản demo nhé."));self.s.ingest(build())
        v=Vision(self.s,lambda g: {"artifact":None,"evidence":g.ref})
        self.assertEqual(v.evaluate(now("09:20"))[0]["decision"],"unresolved")
        self.assertEqual(self.s.outbox(),[])
    def test_invalid_model_id(self):
        self.s.ingest(goal());self.s.ingest(build())
        v=Vision(self.s,lambda g: {"artifact":"C","evidence":g.ref})
        self.assertEqual(v.evaluate(now("09:20"))[0]["decision"],"unresolved")
    def test_invalid_model_evidence(self):
        self.s.ingest(goal());self.s.ingest(build())
        v=Vision(self.s,lambda g: {"artifact":"A","evidence":"invented"})
        self.assertEqual(v.evaluate(now("09:20"))[0]["decision"],"unresolved")
    def test_model_error_safe(self):
        self.s.ingest(goal());self.s.ingest(build())
        def boom(g):raise TimeoutError()
        self.assertEqual(Vision(self.s,boom).evaluate(now("09:20"))[0]["decision"],"unresolved")
    def test_structured_link_does_not_call_model(self):
        self.s.ingest(goal(required="A"));self.s.ingest(build())
        def boom(g):raise AssertionError("should not call")
        self.assertEqual(Vision(self.s,boom).evaluate(now("09:20"))[0]["decision"],"alert")
    def test_adapter_parity(self):
        payload={"goal_id":"demo","deadline":now("09:30"),"artifacts":["A","B"],"note":"A"}
        w=normalize_webhook({"event_id":"x","project_id":"P1","occurred_at":now("09:00"),"observed_at":now("09:00"),"payload":payload},{"P1":"P1"})
        q=normalize_review_row({"change_id":"x","project_ref":"ref1","changed_at":now("09:00"),"observed_at":now("09:00"),"row":payload},{"ref1":"P1"})
        self.assertEqual((w.project,w.kind,w.data),(q.project,q.kind,q.data))
        self.assertNotEqual(w.ref,q.ref)
    def test_adapter_unknown_project(self):
        with self.assertRaises(ValueError):normalize_review_row({"change_id":"x","project_ref":"P1","changed_at":now("09:00"),"observed_at":now("09:00"),"row":{}},{})
    def test_untrusted_kind(self):
        with self.assertRaises(ValueError):self.s.ingest(ev("bad","1","run_shell","09:00","09:00",{}))
    def test_past_deadline_reports_overdue(self):
        self.s.ingest(goal());self.s.ingest(build())
        self.assertEqual(self.v.evaluate(now("09:40"))[0]["decision"],"alert")
    def test_naive_timestamp_rejected(self):
        with self.assertRaises(ValueError):self.s.visible("2026-12-28T09:00:00")
    def test_restart_dedupe_persistent(self):
        import tempfile,pathlib
        with tempfile.TemporaryDirectory() as d:
            path=str(pathlib.Path(d)/"test.sqlite")
            s=Store(path);s.ingest(goal());s.ingest(build());Vision(s,mock).evaluate(now("09:15"));s.close()
            s=Store(path);self.assertEqual(Vision(s,mock).evaluate(now("09:16"))[0]["decision"],"already_alerted");self.assertEqual(len(s.outbox()),1);s.close()

if __name__=="__main__":unittest.main(verbosity=2)

