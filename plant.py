import subprocess,re,time
F='src/avidrucker/statecharts_sql.clj'; S=open(F).read()
L=[("no lock",' FOR NO KEY UPDATE OF s SKIP LOCKED',''),
("waits for busy session",' SKIP LOCKED',''),
("trusts the first look",'(if-let [{:keys [id event] :as row} (next-event tx now session)]','(if-let [{:keys [id event] :as row} (one tx ["SELECT * FROM statechart_events WHERE target = ? ORDER BY id LIMIT 1" session])]'),
("reads others without lock",'(when (and (postgres? this) (current-tx this)) " FOR NO KEY UPDATE")','nil'),
("deferred sqlite tx",'BEGIN IMMEDIATE','BEGIN'),
("any thread uses the tx",'(identical? (Thread/currentThread) (:thread *tx*))','true'),
("no table lock",'["SELECT 1 FROM (SELECT pg_advisory_xact_lock(hashtext(\'statechart_sessions\'))) x"]','["SELECT 1"]'),
("WAL does not retry",'(when (or (not= 5 (bit-and 0xff (.getErrorCode e))) (pos? (- (System/nanoTime) deadline)))','(when true'),
("order by id",'ORDER BY e.due, e.id','ORDER BY e.id'),
("gate ignored",' AND s.retry_at <= ? ',' AND ? > s.retry_at - 999999999 '),
("gate not cleared",'(if dead? 0 (+ now (max 1 wait)))','(+ now (max 1 wait))'),
("no backoff growth",'(bit-shift-left 1 (min 20 (dec attempt)))','1'),
("one attempt more",'(>= attempt max-attempts)','(> attempt max-attempts)'),
("db error swallowed",'(when-let [e @(:error tx)] (throw e))\n                (execute','(execute'),
("db error counts as failure",'      :else :abort)))','      :else :failed)))'),
("interrupt counts as failure",'(or (instance? InterruptedException t) (instance? OutOfMemoryError t)) :abort','false :abort'),
("conflict counts as failure",'"40") :conflict','"40") :failed'),
("no savepoint rollback",'(execute {:conn (:conn tx)} ["ROLLBACK TO SAVEPOINT delivery"])','nil'),
("promise accepted",'(promise? (handler env (thaw event)))','(nil? (do (handler env (thaw event)) 1))'),
("orphans at once",'(def ^:private orphan-ms','(def ^:private orphan-ms 0)\n(def ^:private orphan-ms-unused'),
("orphans never",'(when (one tx [(str "SELECT id " condition " LIMIT 1") before])','(when false'),
("delete keeps events",'(execute tx ["DELETE FROM statechart_events WHERE target = ?" id])','nil'),
("cancel ignores sender",'WHERE sender = ? AND send_id = ?','WHERE sender <> ? || \'x\' AND send_id = ?'),
("discard drops due ones",'WHERE sender = ? AND due > ?','WHERE sender = ? AND due > ? - 999999'),
("discard by target",'"DELETE FROM statechart_events WHERE sender = ? AND due','"DELETE FROM statechart_events WHERE target = ? AND due'),
("start overwrites",'(when (zero? (changed tx','(when (= 7 (changed tx'),
("start without tx",'(transact working-memory-store\n       (fn [tx]','((fn [store f] (on-connection store f)) working-memory-store\n       (fn [tx]'),
("NUL not escaped",'(str/replace (pr-str x) "\\u0000" "\\\\u0000")','(pr-str x)'),
("change not noticed",'(when-not (or (= x y) (= (comparable x) (comparable y)))','(when false'),
("host print settings",'*print-length*         nil','*print-length*         *print-length*'),
("session filter ignored",'(when only "AND s.id = ? ")','(when only "AND s.id <> ? || \'x\' ")'),
("next-due ignores gate",'(e.due, s.retry_at)) AS due','(e.due, 0)) AS due'),
("invoke ids not checked",'(not (or explicit-id? idlocation))','false'),
("history ids not checked",'(:state :parallel :final :history)','(:state :parallel :final)'),
]
def run():
    t=time.time(); o=subprocess.run(['timeout','150','clojure','-M:test','--no-color'],capture_output=True,text=True); x=re.sub(r'\x1b\[[0-9;]*m','',o.stdout+o.stderr)
    bad=sorted(set(re.findall(r'^(?:FAIL|ERROR) in \S+/(\S+)',x,re.M))); m=re.search(r'\d+ tests,.*',x)
    return f"{'HANG' if o.returncode==124 else len(bad)} {bad[:3]} | {m[0] if m else x[-160:]!r} | {time.time()-t:.0f}s", bool(bad) or o.returncode==124
for i in range(8): print('REPEAT',i,run()[0],flush=True)
n=0
for name,a,b in L:
    if a not in S: print('NOTFOUND',name,flush=True); continue
    open(F,'w').write(S.replace(a,b)); r,bad=run(); n+=bad; print('caught  ' if bad else 'SURVIVES',name,'|',r,flush=True)
open(F,'w').write(S); print(n,'of',len(L))
