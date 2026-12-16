"""Check the release client against a separate taskboard producer checkout.

Run with the producer's Python test dependencies and Bun on PATH:
python scripts/check-release-review-producer.py /path/to/taskboard-checkout
All writes use a temporary test database and a loopback fixture server.
"""
import sys,os,json,tempfile,threading,subprocess
from pathlib import Path
from http.server import BaseHTTPRequestHandler,HTTPServer
repo=str(Path(sys.argv[1]).resolve())
source_root=Path(__file__).resolve().parent.parent
producer_commit=subprocess.check_output(['git','-C',repo,'rev-parse','HEAD'],text=True).strip()
sys.path.insert(0,repo)
import app,webhook_outbox
from fastapi.testclient import TestClient
from tests.v2_api_test_helpers import seed_v2_context_tree,v2_test_app
from tests.test_v2_reviews_gates import _workflow
os.environ[webhook_outbox.ENV_TASKBOARD_WEBHOOK_SECRET]='test-secret-value'
with tempfile.TemporaryDirectory(prefix='pr747-real-producer-') as scratch, v2_test_app(Path(scratch)/'test.db'):
 with TestClient(app.app) as client:
  ctx=seed_v2_context_tree(client,org_slug='pr747-test',token='pr747-fixture-token-123456',roles=('developer',))
  task=ctx['task_id'];_workflow(task,ctx['org_id'],('code-reviewer','security-auditor'))
  with app.get_db() as conn:
   webhook_outbox.insert_subscription(conn,name='pr747-test',target_url='http://a2a-bridge.test/api/webhooks/taskboard',event_types=[webhook_outbox.REVIEW_REQUESTED_EVENT_TYPE],secret_vault_path=webhook_outbox.DEFAULT_TASKBOARD_WEBHOOK_VAULT_PATH)
   conn.execute("UPDATE tasks SET status='Review', source_ref=?, latest_commit_sha=? WHERE id=?",('https://forgejo.fixture/fixture/project/pulls/7','a'*40,task));conn.commit()
  # Make two unused pending rows with the producer's exact schema and bound workflow.
  for role in ('code-reviewer','security-auditor'):
   response=client.post(f'/api/v2/tasks/{task}/review-requests',headers=ctx['headers'],json={'role_key':role})
   assert response.status_code==201,response.text
   rid=response.json()['id']
   with app.get_db() as conn:
    row=dict(conn.execute('SELECT * FROM review_requests WHERE id=?',(rid,)).fetchone())
    conn.execute("UPDATE review_requests SET status='superseded' WHERE id=?",(rid,))
    del row['id'];row.update(status='pending',sequence=row['sequence']+100,cycle=row['cycle']+100)
    cols=list(row);conn.execute('INSERT INTO review_requests('+','.join(cols)+') VALUES ('+','.join('?' for _ in cols)+')',[row[c] for c in cols]);conn.commit()
  def rows():
   with app.get_db() as conn:return [dict(r) for r in conn.execute('SELECT id,status,commit_sha FROM review_requests ORDER BY id')]
  pending=[r['id'] for r in rows() if r['status']=='pending']
  class Handler(BaseHTTPRequestHandler):
   def log_message(self,*args):pass
   def do_GET(self):self.handle_api()
   def do_POST(self):self.handle_api()
   def do_PATCH(self):raise AssertionError('Forced PATCH must not occur')
   def handle_api(self):
    if self.path=='/_events':
     with app.get_db() as conn:
      active={r['id'] for r in conn.execute("SELECT id FROM review_requests WHERE status='active'")}
      events=[json.loads(r['payload_json']) for r in conn.execute('SELECT payload_json FROM webhook_outbox WHERE event_type=?',(webhook_outbox.REVIEW_REQUESTED_EVENT_TYPE,))]
     status=200;data=json.dumps([e for e in events if e['review_request_id'] in active]).encode()
    elif self.path==f'/api/tasks/{task}':
     with app.get_db() as conn:data=dict(conn.execute('SELECT id,status,source_ref,latest_commit_sha FROM tasks WHERE id=?',(task,)).fetchone())
     status=200;data=json.dumps(data).encode()
    else:
     body=self.rfile.read(int(self.headers.get('Content-Length',0)))
     r=client.request(self.command,self.path,headers={**ctx['headers'],'Content-Type':'application/json'},content=body)
     status=r.status_code;data=r.content
    self.send_response(status);self.send_header('Content-Type','application/json');self.end_headers();self.wfile.write(data)
  server=HTTPServer(('127.0.0.1',0),Handler);threading.Thread(target=server.serve_forever,daemon=True).start()
  def run(head):
   subprocess.run([os.environ.get('BUN_BIN','bun'),str(source_root/'tests/fixtures/release-review-producer-client.ts'),f'http://127.0.0.1:{server.server_port}',str(task),head],check=True,env={**os.environ,'ALLOYIUM_SOURCE_ROOT':str(source_root)})
  run('a'*40)
  assert [r['id'] for r in rows() if r['status']=='active']==pending,rows()
  with app.get_db() as conn:
   events=[json.loads(r['payload_json']) for r in conn.execute('SELECT payload_json FROM webhook_outbox WHERE event_type=?',(webhook_outbox.REVIEW_REQUESTED_EVENT_TYPE,))]
   assert all(any(e['review_request_id']==rid for e in events) for rid in pending)
   before=len(events)
   conn.execute('UPDATE tasks SET latest_commit_sha=? WHERE id=?',('d'*40,task));conn.commit()
  assert all(r['status']=='superseded' for r in rows() if r['id'] in pending)
  # Discovery creates the current pair before old-target renewal.
  for role in ('code-reviewer','security-auditor'):
   r=client.post(f'/api/v2/tasks/{task}/review-requests',headers=ctx['headers'],json={'role_key':role});assert r.status_code==201,r.text
  current=[r['id'] for r in rows() if r['status']=='active']
  run('d'*40)
  assert [r['id'] for r in rows() if r['status']=='active']==current
  with app.get_db() as conn:
   after=conn.execute('SELECT COUNT(*) FROM webhook_outbox WHERE event_type=?',(webhook_outbox.REVIEW_REQUESTED_EVENT_TYPE,)).fetchone()[0]
   assert after==before+2,(before,after)
  print(json.dumps({'producer_commit':producer_commit,'pending_activated':pending,'current_preserved':current,'new_events':after-before,'forced_patch':0}))
  server.shutdown()
