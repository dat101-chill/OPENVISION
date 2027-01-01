"""Compare the draft and app v6 guard contracts on separate synthetic memory DBs.
This proves relational constraints, not authorization, broker, lifecycle implementation,
capacity promotion, cancellation semantics, or correctness of a future review service.
"""
import pathlib,sqlite3,unittest
ROOT=pathlib.Path(__file__).resolve().parents[2];LAB=pathlib.Path(__file__).resolve().parent
NOW='2026-12-30T00:00:00.000000Z';LATER='2026-12-30T00:15:00.000000Z';H='a'*64

def setup(migration):
    db=sqlite3.connect(':memory:');db.execute('PRAGMA foreign_keys=ON')
    # Pin the draft's original v5 baseline. App migration 005 has separate Rust tests.
    for p in sorted((ROOT/'backend/migrations').glob('00[1-4]*.sql')):
        db.executescript(p.read_text(encoding='utf-8-sig'))
    assert db.execute('PRAGMA user_version').fetchone() == (5,)
    for i in range(1,4):
        p=f'P{i}';src=f'ci{i}';db.execute('INSERT INTO sources VALUES(?,?)',(src,src));db.execute('INSERT INTO projects VALUES(?)',(p,));db.execute('INSERT INTO source_mappings VALUES(?,?,?,?)',(src,'ref',p,'build'));db.execute('INSERT INTO events VALUES(?,?,?,?,?,?,?,?,?,?)',(src,'b','ref',p,'build','A',1,NOW,NOW,'{"kind":"build","status":"failed"}'));db.execute('INSERT INTO evaluation_jobs(source_id,event_id,created_at) VALUES(?,?,?)',(src,'b',NOW))
    db.executescript(migration.read_text(encoding='utf-8-sig'));return db

def insert(db,p='P1',g='G',status='pending',generation=0,snapshot=H,subject='owner',origin=None):
    return db.execute('''INSERT INTO semantic_reviews(origin_job_id,trigger_kind,project_id,goal_id,goal_revision,subject_id,owner_epoch,service_id,grant_vector,generation,snapshot_hash,facts_hash,policy_version,pipeline_version,evidence_refs,status,retry_at,created_at,expires_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)''',(origin or int(p[1:]),'event',p,g,1,subject,1,'worker','[]',generation,snapshot,H,'p1','x1','[]',status,NOW if status in ('pending','waiting_capacity') else None,NOW,LATER)).lastrowid

class Draft(unittest.TestCase):
    migration=LAB/'005_semantic_review.draft.sql'
    def setUp(self):self.db=setup(self.migration)
    def tearDown(self):self.db.close()
    def bad(self,sql,args=()):
        with self.assertRaises(sqlite3.IntegrityError):self.db.execute(sql,args)
    def test_migration_isolated_and_fk(self):
        self.assertEqual(self.db.execute('PRAGMA user_version').fetchone(),(6,));self.assertEqual(self.db.execute('SELECT COUNT(*) FROM evaluation_jobs').fetchone(),(3,));self.assertEqual(self.db.execute('PRAGMA foreign_key_check').fetchall(),[])
    def test_owner_and_grant_epochs(self):
        db=self.db;db.execute('INSERT INTO owner_bindings VALUES(?,?,?,?,?,?)',('P1','','owner',1,1,NOW));self.bad("UPDATE owner_bindings SET subject_id='other'");db.execute("UPDATE owner_bindings SET subject_id='other',owner_epoch=2");self.bad('DELETE FROM owner_bindings')
        db.execute('INSERT INTO project_grants VALUES(?,?,?,?,?,?,?)',('P1','owner','review.read','project',1,1,NOW));self.bad('UPDATE project_grants SET enabled=0');db.execute('UPDATE project_grants SET enabled=0,epoch=2');db.execute('UPDATE project_grants SET enabled=1,epoch=3');self.bad('DELETE FROM project_grants');self.assertEqual(db.execute('SELECT enabled,epoch FROM project_grants').fetchone(),(1,3))
    def test_origin_project_and_live_key(self):
        db=self.db;insert(db);self.assertRaises(sqlite3.IntegrityError,insert,db);self.assertRaises(sqlite3.IntegrityError,insert,db,'P2','G','pending',0,H,'owner',1);self.assertRaises(sqlite3.IntegrityError,insert,db,'P1','G','pending',0,'b'*64);insert(db,'P1','G','pending',0,H,'other')
    def test_capacity_waiting_and_promotion(self):
        db=self.db
        for i in range(128):insert(db,'P1',f'G{i}')
        self.assertRaises(sqlite3.IntegrityError,insert,db,'P1','overflow');waiting=insert(db,'P1','waiting','waiting_capacity');self.bad("UPDATE semantic_reviews SET status='pending',version=version+1 WHERE id=?",(waiting,))
        for i in range(128):insert(db,'P2',f'G{i}')
        self.assertRaises(sqlite3.IntegrityError,insert,db,'P3','overflow');insert(db,'P3','waiting','waiting_capacity')
        db.execute("UPDATE semantic_reviews SET status='expired',retry_at=NULL,version=version+1,fence=fence+1 WHERE project_id='P1' AND goal_id='G0'");db.execute("UPDATE semantic_reviews SET status='pending',version=version+1 WHERE id=?",(waiting,));self.assertEqual(db.execute("SELECT COUNT(*) FROM semantic_reviews WHERE status IN ('pending','running')").fetchone(),(256,))
    def test_lease_fields_and_identity(self):
        db=self.db;j=insert(db);self.bad("UPDATE semantic_reviews SET status='running',version=version+1 WHERE id=?",(j,));self.bad("UPDATE semantic_reviews SET subject_id='other',version=version+1 WHERE id=?",(j,));self.bad("UPDATE semantic_reviews SET reason='changed' WHERE id=?",(j,));db.execute("UPDATE semantic_reviews SET status='running',version=version+1,fence=fence+1,lease_owner='instance1',request_id='req1',lease_until=?,retry_at=NULL WHERE id=?",(LATER,j));self.bad("UPDATE semantic_reviews SET status='completed',version=version+1 WHERE id=?",(j,))
    def test_terminal_cannot_revive_generation_new_explicit(self):
        db=self.db;j=insert(db);db.execute("UPDATE semantic_reviews SET status='cancelled',cancelled_at=?,retry_at=NULL,version=version+1,fence=fence+1 WHERE id=?",(NOW,j));self.bad("UPDATE semantic_reviews SET status='pending',retry_at=?,cancelled_at=NULL,version=version+1 WHERE id=?",(NOW,j));self.assertRaises(sqlite3.IntegrityError,insert,db);self.assertNotEqual(insert(db,generation=1),j)
    def test_request_result_identity_bound(self):
        db=self.db;j=insert(db);db.execute("INSERT INTO review_request_ledger VALUES(?,?,?,?,?)",(j,1,'fast','req1',NOW));self.bad('INSERT INTO review_request_ledger VALUES(?,?,?,?,?)',(j,2,'fast','req1',NOW));args=(j,'fast',1,'req1','4B','Q4','hash','A','[]','unknown','proposal',1,NOW);db.execute('INSERT INTO semantic_results VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)',args);self.bad('INSERT INTO semantic_results VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)',args);bad=(j,'review',2,'missing','8B','Q3','hash','A','[]','unknown','proposal',1,NOW);self.bad('INSERT INTO semantic_results VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)',bad)
    def test_idempotency_key_scoped_and_payload_not_whole_note(self):
        db=self.db;args=('P1','owner','cancel','key',H,1,200,NOW);db.execute('INSERT INTO request_receipts VALUES(?,?,?,?,?,?,?,?)',args);self.bad('INSERT INTO request_receipts VALUES(?,?,?,?,?,?,?,?)',args);db.execute('INSERT INTO request_receipts VALUES(?,?,?,?,?,?,?,?)',('P1','other','cancel','key',H,1,200,NOW));self.assertEqual(db.execute('SELECT COUNT(*) FROM request_receipts').fetchone(),(2,));self.assertNotIn('note',[r[1] for r in db.execute('PRAGMA table_info(semantic_reviews)')]);self.assertEqual(db.execute('PRAGMA integrity_check').fetchone(),('ok',))
class AppV6(Draft):
    migration=ROOT/'backend/migrations/005_semantic_review.sql'

    def test_cap_waiting_by_project_and_host_and_fence_on_expiry(self):
        for p in ('P1','P2'):
            for i in range(256):
                insert(self.db,p,f'W{i}','waiting_capacity')
            self.assertRaises(sqlite3.IntegrityError,insert,self.db,p,'overflow','waiting_capacity')
        self.assertRaises(sqlite3.IntegrityError,insert,self.db,'P3','overflow','waiting_capacity')
        self.bad("UPDATE semantic_reviews SET status='expired',retry_at=NULL,version=version+1 WHERE id=1")
        self.db.execute("UPDATE semantic_reviews SET status='expired',retry_at=NULL,version=version+1,fence=fence+1 WHERE id=1")
        insert(self.db,'P3','now-free','waiting_capacity')
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM semantic_reviews WHERE status='waiting_capacity'").fetchone(),(512,))

if __name__=='__main__':unittest.main(verbosity=2)
