"""Phase 0 positive acceptance via fresh local binaries and isolated SQLite databases.
Never modifies the old reproduction DB; no model, external sends, or real user data.
"""
import datetime as dt
import hashlib
import http.client
import json
import os
import pathlib
import queue
import secrets
import sqlite3
import subprocess
import threading
import time
from contextlib import closing

ROOT = pathlib.Path(__file__).resolve().parent
BIN = ROOT / 'target' / 'debug'
OUT = ROOT / 'data' / 'worker-recovery-smoke' / (time.strftime('%Y%m%d-%H%M%S')+'-'+secrets.token_hex(3))
OUT.mkdir(parents=True)
NOW = lambda: dt.datetime.now(dt.timezone.utc)
FLAGS = subprocess.CREATE_NO_WINDOW

def rows(db, q, args=()):
    with closing(sqlite3.connect(db)) as con:
        return con.execute(q,args).fetchall()

def case(name, test, legacy=None):
    path=OUT/name;path.mkdir();db=path/'vision.sqlite'
    if legacy:
        # SQLite's backup API includes any committed WAL contents and leaves source intact.
        with closing(sqlite3.connect(legacy.resolve().as_uri()+'?mode=ro',uri=True)) as src, closing(sqlite3.connect(db)) as dst:
            src.backup(dst)
    token=secrets.token_urlsafe(32); env=os.environ.copy();env.update(VISION_DEMO='1',VISION_API_TOKEN=token,VISION_DB_PATH=str(db),VISION_PORT='0');env.pop('VISION_ASTRA_WORKER_COACH',None)
    logs=[]; server=None; conn=None
    def start():
        nonlocal server,conn
        server=subprocess.Popen([str(BIN/'vision-backend.exe')],cwd=ROOT,env=env,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,creationflags=FLAGS)
        q=queue.Queue()
        def read():
            for line in server.stdout: q.put(line)
        threading.Thread(target=read,daemon=True).start();line=q.get(timeout=15);assert 'listening at http://127.0.0.1:' in line,line
        conn=http.client.HTTPConnection('127.0.0.1',int(line.strip().split(':')[-1]),timeout=15)
    def stop():
        nonlocal server,conn
        if conn:conn.close();conn=None
        if server:
            if server.poll() is None:server.terminate()
            try: server.wait(5)
            except subprocess.TimeoutExpired:server.kill();server.wait(5)
            server=None
    def request(method,route,body=None,code=200,auth=True):
        headers={'Content-Type':'application/json'}
        if auth:headers['Authorization']='Bearer '+token
        conn.request(method,route,json.dumps(body).encode() if body is not None else None,headers)
        response=conn.getresponse();data=json.loads(response.read());assert response.status==code,(route,response.status,data);return data
    def worker(binary='worker_drain',seconds=None):
        args=[str(BIN/(binary+'.exe'))]+(['--seconds',str(seconds)] if seconds else [])
        proc=subprocess.run(args,capture_output=True,text=True,env=env,cwd=ROOT,timeout=30,creationflags=FLAGS)
        logs.append({'binary':binary,'code':proc.returncode,'output':proc.stdout+proc.stderr});assert proc.returncode==0,(args,proc.stdout,proc.stderr);return proc.stdout+proc.stderr
    def restart():stop();start()
    try:
        start();request('GET','/v1/projects/P2/inbox',code=403);request('GET','/v1/projects/P1/inbox',code=401,auth=False)
        result=test(request,worker,restart,db)
        assert rows(db,'PRAGMA integrity_check')==[('ok',)];assert not rows(db,'PRAGMA foreign_key_check')
        result.update(name=name,db_version=rows(db,'PRAGMA user_version')[0][0],logs=logs,external_sends=False,models=False)
        (path/'result.json').write_text(json.dumps(result,indent=2),encoding='utf8');print(name,'PASS',flush=True);return result
    finally:stop()

def goal(gid,art):
    return {'source_id':'demo-tasks','project_ref':'demo-project','event_id':f'g-{gid}','entity_id':gid,'revision':1,'occurred_at':NOW().isoformat(),'payload':{'kind':'goal','deadline':(NOW()+dt.timedelta(minutes=10)).isoformat(),'note':'Synthetic phase 0', 'candidates':[art],'required_artifact':art}}

def build(art,rev,status):
    return {'source_id':'demo-ci','project_ref':'demo-project','event_id':f'{art}-{rev}','entity_id':art,'revision':rev,'occurred_at':NOW().isoformat(),'payload':{'kind':'build','status':status}}

def window(req):
    current=[];after=0
    while True:
        chunk=req('GET',f'/v1/projects/P1/inbox?after={after}&limit=100')['entries'];current+=chunk
        if len(chunk)<100:return current
        after=chunk[-1]['outbox_id']

def episode(order):
    def test(req,worker,restart,db):
        req('POST','/v1/events',goal('G','A'),201);worker()
        last=None
        for rev in order:
            last=build('A',rev,'passed' if rev==2 else 'failed');req('POST','/v1/events',last,201);worker();restart()
        worker('worker_loop',1);restart();req('POST','/v1/events',last);worker('worker_loop',1)
        episodes=rows(db,'SELECT state,start_revision,latest_revision FROM worker_incidents ORDER BY id');receipts=rows(db,'SELECT outcome FROM local_delivery_receipts ORDER BY outbox_id');cards=window(req)
        assert episodes==[('resolved',1,2),('active',3,3)],episodes
        assert receipts==[('suppressed',),('suppressed',),('published',)],receipts
        assert len(cards)==1 and cards[0]['live_state']=='active',cards
        return {'episodes':episodes,'receipts':receipts,'cards':cards,'order':order}
    return test

def fanout(req,worker,restart,db):
    for i in range(128):req('POST','/v1/events',goal(f'G{i:03}','A'),201)
    for _ in range(8):worker()
    req('POST','/v1/events',build('A',1,'failed'),201);req('POST','/v1/events',goal('Healthy','B'),201)
    worker() # ordinary Healthy and exactly first continuation page, no timers/publisher in drain
    assert rows(db,'SELECT after_goal_id,batch_no,status FROM worker_fanout')==[('G063',1,'pending')]
    assert rows(db,"SELECT j.status FROM evaluation_jobs j JOIN events e USING(source_id,event_id) WHERE e.entity_id='Healthy'")==[('succeeded',)]
    assert rows(db,'SELECT COUNT(*) FROM worker_fanout_items')==[(64,)]
    restart();worker();assert rows(db,'SELECT after_goal_id,batch_no,status FROM worker_fanout')==[('G127',2,'succeeded')]
    ids=rows(db,'SELECT goal_id FROM worker_fanout_items ORDER BY goal_id');assert ids==[(f'G{i:03}',) for i in range(128)],ids
    assert rows(db,"SELECT COUNT(*) FROM worker_incidents WHERE state='active'")==[(128,)]
    # All 128 incidents created BEFORE running the timer loop: not masked by deadline checks.
    assert rows(db,'SELECT COUNT(*) FROM worker_deadlines WHERE evaluated_at IS NOT NULL')==[(0,)]
    worker('worker_loop',2);restart();worker('worker_loop',2);cards=window(req);assert len(cards)==128,len(cards)
    assert rows(db,"SELECT COUNT(*) FROM local_delivery_receipts WHERE outcome='published'")==[(128,)]
    assert rows(db,"SELECT COUNT(*) FROM evaluation_jobs WHERE status!='succeeded'")==[(0,)]
    return {'member_count':len(ids),'card_count':len(cards),'batches':2,'fairness_healthy_already_succeeded':True,'restart_checkpoint':'G063','receipts':128,'all_incidents_pre_timer':True}

def legacy(req,worker,restart,db):
    before=rows(db,'SELECT COUNT(*) FROM events');assert rows(db,'PRAGMA user_version')==[(8,)]
    worker('worker_loop',1);restart();worker('worker_loop',1);cards=window(req)
    assert len(cards)==1 and cards[0]['live_state']=='active',cards
    assert rows(db,'SELECT state,start_revision,latest_revision FROM worker_incidents ORDER BY id')==[('resolved',1,2),('active',3,3)]
    assert rows(db,'SELECT COUNT(*) FROM events')==before
    return {'source':'Dec 29 reproduction copy','cards':cards,'no_new_events':True,'reconciliation_count':rows(db,'SELECT COUNT(*) FROM worker_episode_reconciliations')[0][0]}

def published_episode(publish_revision):
    def test(req,worker,restart,db):
        req('POST','/v1/events',goal('G','A'),201);worker()
        for rev in (1,3):
            req('POST','/v1/events',build('A',rev,'failed'),201);worker()
            if rev==publish_revision:
                worker('worker_loop',1);original=window(req)[0];req('POST',f"/v1/projects/P1/inbox/{original['incident_id']}/open",{'expected_outbox_id':original['outbox_id']})
        req('POST','/v1/events',build('A',2,'passed'),201);worker();restart();worker('worker_loop',1);restart();worker('worker_loop',1);cards=window(req)
        if publish_revision==3:
            assert len(cards)==1 and cards[0]['incident_id']==original['incident_id'] and cards[0]['outbox_id']==original['outbox_id'] and cards[0]['opened_at'] is not None,cards
            assert rows(db,'SELECT start_revision,latest_revision,state FROM worker_incidents')==[(3,3,'active')]
        else:
            assert [c['published_kind'] for c in cards]==['resolved','alert'],cards
            assert cards[0]['incident_id']==original['incident_id']
            req('POST',f"/v1/projects/P1/inbox/{original['incident_id']}/open",{'expected_outbox_id':original['outbox_id']},409)
        return {'published_revision':publish_revision,'cards':cards,'receipts':rows(db,'SELECT outcome FROM local_delivery_receipts ORDER BY outbox_id')}
    return test

def legacy_fanout(req,worker,restart,db):
    before=rows(db,'SELECT COUNT(*) FROM events');worker();assert rows(db,'SELECT batch_no,status FROM worker_fanout')==[(1,'pending')];restart();worker();worker('worker_loop',2);restart();worker('worker_loop',1)
    assert len(window(req))==65
    assert rows(db,'SELECT COUNT(*) FROM worker_fanout_items')==[(65,)]
    assert rows(db,"SELECT COUNT(*) FROM evaluation_jobs WHERE status!='succeeded'")==[(0,)]
    assert rows(db,'SELECT COUNT(*) FROM events')==before
    return {'source':'Dec 29 blocked fanout copy','member_count':65,'no_new_events':True,'cards':65}

def poison(req,worker,restart,db):
    req('POST','/v1/events',goal('Poison','A'),201);req('POST','/v1/events',goal('Healthy','B'),201)
    # Deliberate local corruption only in the synthetic fixture, after validated ingestion.
    with closing(sqlite3.connect(db)) as con:
        con.execute("UPDATE events SET payload=? WHERE entity_id='Poison'",(json.dumps({'kind':'goal','deadline':'malformed'}),));con.commit()
    log=worker('worker_loop',1);assert 'WORKER_LOOP_DEGRADED' in log,log;restart();worker('worker_loop',1)
    states=rows(db,"SELECT e.entity_id,j.status FROM evaluation_jobs j JOIN events e USING(source_id,event_id) ORDER BY e.entity_id")
    assert states==[('Healthy','succeeded'),('Poison','pending')],states
    assert rows(db,'SELECT COUNT(*) FROM worker_job_faults')==[(1,)] and rows(db,'SELECT COUNT(*) FROM worker_deadline_faults')==[(1,)]
    return {'job_states':states,'timer_fault_isolated':True,'worker_survived':True,'degraded_logged':True}

if __name__=='__main__':
    binaries={name:hashlib.sha256((BIN/(name+'.exe')).read_bytes()).hexdigest() for name in ['vision-backend','worker_loop','worker_drain']}
    original=ROOT.parent/'training'/'plan-review'/'runs'/'20261229-135738'/'late_recovery'/'vision.sqlite';original_hash=hashlib.sha256(original.read_bytes()).hexdigest()
    original_fanout=original.parent.parent/'fanout65'/'vision.sqlite';fanout_hash=hashlib.sha256(original_fanout.read_bytes()).hexdigest()
    results=[case('in_order',episode([1,2,3])),case('late_recovery',episode([1,3,2])),case('published_rev1',published_episode(1)),case('published_rev3',published_episode(3)),case('fanout128',fanout),case('legacy_v4_upgrade',legacy,original),case('legacy_fanout65',legacy_fanout,original_fanout),case('poison_and_healthy',poison)]
    assert hashlib.sha256(original_fanout.read_bytes()).hexdigest()==fanout_hash
    assert hashlib.sha256(original.read_bytes()).hexdigest()==original_hash
    (OUT/'comparison.json').write_text(json.dumps({'results':results,'binaries_sha256':binaries,'original_unchanged':True,'original_sha256':original_hash},indent=2),encoding='utf8');print('PHASE0_HTTP_PASS',OUT,flush=True)
