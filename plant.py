import subprocess,re,time
F='src/avidrucker/statecharts_sql.clj'; S=open(F).read()
L=[("conflict counts as failure",'"40") :conflict','"40") :failed'),
("delay from the start",'(let [now     (now-ms)','(let [now     (- (now-ms) 5000)')]
def run():
    t=time.time(); o=subprocess.run(['timeout','150','clojure','-M:test','--no-color'],capture_output=True,text=True); x=re.sub(r'\x1b\[[0-9;]*m','',o.stdout+o.stderr)
    bad=sorted(set(re.findall(r'^(?:FAIL|ERROR) in \S+/(\S+)',x,re.M))); m=re.search(r'\d+ tests,.*',x)
    return f"{'HANG' if o.returncode==124 else len(bad)} {bad[:3]} | {m[0] if m else x[-160:]!r} | {time.time()-t:.0f}s", bool(bad) or o.returncode==124
for i in range(4): print('REPEAT',i,run()[0],flush=True)
n=0
for name,a,b in L:
    if a not in S: print('NOTFOUND',name,flush=True); continue
    open(F,'w').write(S.replace(a,b)); r,bad=run(); n+=bad; print('caught  ' if bad else 'SURVIVES',name,'|',r,flush=True)
open(F,'w').write(S); print(n,'of',len(L))
