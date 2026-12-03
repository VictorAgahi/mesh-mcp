#!/usr/bin/env python3
"""Second, independent pass over the truth of tasks-multi2 (README.md, "Second pass").

Not site-based and not derived from the regex truth files: it scans every non-test source file of the SPLIT workspace
with its own regexes (class-centered: `new X(`, `Publish(new X`, `SubscribeToIntegrationEvent<X>`,
`INotificationHandler<X>`, `apply(X(`, `asEventMessage<..>(X(`, @EventHandler / @SagaEventHandler plus the first
parameter type) and compares the resulting answer sets with the frozen expected answers of tasks.py.

    python3 -I second_pass.py [WORKSPACE]      # default ~/bench-ws/multi2/ws; prints missing/extra per task
"""
import re,os,json,sys,collections
WS=(sys.argv[1] if len(sys.argv) > 1 else os.path.expanduser("~/bench-ws/multi2/ws")).rstrip("/") + "/"
def files(sysname,exts,skip):
    base=WS+sysname
    for repo in sorted(os.listdir(base)):
        for dp,dn,fn in os.walk(base+"/"+repo):
            dn[:]=[d for d in dn if d not in(".git","bin","obj")]
            for f in fn:
                p=dp+"/"+f
                if f.endswith(exts) and not re.search(skip,p): yield repo,p
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import tasks
exp={x["id"]: x["expected"] for x in tasks.TASKS}
def cmp(name,got):
    want=set(exp[name]); got=set(got)
    print(name,"expected",len(want),"pass2",len(got),"missing-in-pass2",sorted(want-got),"extra-in-pass2",sorted(got-want))
# ---- MM
SK=r"/Tests/|IntegrationTests|UnitTests"
raised=set(); handled=set(); pubs=[]; subs=[]; ihandlers=[]; classes={}
for repo,p in files("mmddd",(".cs",),SK):
    t=open(p,encoding="utf-8-sig").read()
    t_nocomment=re.sub(r"//[^\n]*","",t)
    if repo!="BuildingBlocks":
        for m in re.finditer(r"INotificationHandler\s*<\s*(\w+)\s*>",t_nocomment): handled.add(f"{m.group(1)} handle {repo}")
        if re.search(r"class\s+\w+Projector\b",t_nocomment):  # read-model updater: its When(XDomainEvent) methods react
            for m in re.finditer(r"Task\s+When\s*\(\s*(\w+DomainEvent)\b",t_nocomment): handled.add(f"{m.group(1)} handle {repo}")
        for m in re.finditer(r"new\s+(\w+DomainEvent)\s*\(",t_nocomment): raised.add((m.group(1),repo,p))
        for m in re.finditer(r"Publish\s*\(\s*new\s+(\w+)",t_nocomment): pubs.append((repo,m.group(1)))
        for m in re.finditer(r"SubscribeToIntegrationEvent<(\w+)>\(eventBus",t_nocomment): subs.append((repo,m.group(1)))
        for m in re.finditer(r"class\s+(\w+)\s*:\s*IntegrationEvent\b",t_nocomment): classes[m.group(1)]=repo
raise_lines={f"{e} raise {r}" for e,r,p in raised}
cmp("MM2",raise_lines|handled)
print("raise instantiations outside Domain dirs:",[ (e,p.split('/')[-1]) for e,r,p in raised if "/Domain/" not in p])
hand_int=collections.defaultdict(set)
for l in handled:
    c,_,m=l.split()
    if c.endswith("IntegrationEvent"): hand_int[c].add(m)
mm1=set()
for pr,ev in pubs:
    if not ev.endswith("IntegrationEvent"): continue
    for sm in {r for r,e in subs if e==ev}:
        if sm in hand_int[ev] and sm!=pr: mm1.add(f"{pr} {ev} {sm}")
cmp("MM1",mm1)
print("pubs",sorted(set(pubs)),"\nclasses",classes,"\nsubscribe-without-handler",[(r,e) for r,e in subs if r not in hand_int[e]])
# ---- DR
SK=r"/src/test/"
pub=collections.defaultdict(set); han=collections.defaultdict(set); other=collections.defaultdict(list)
lines_by_repo={}
for repo,p in files("drestaurant",(".kt",".java"),SK):
    L=open(p).read().split("\n"); lines_by_repo[p]=L
    for i,l in enumerate(L):
        for m in re.finditer(r"\bapply\s*\(\s*(\w+)\s*\(",l): pub[m.group(1)].add(repo)
        for m in re.finditer(r"asEventMessage<\w+>\(\s*(\w+)\s*\(",l): pub[m.group(1)].add(repo)
        if re.search(r"@(EventHandler|SagaEventHandler)\b",l):
            blk=" ".join(L[i:i+5]); m=re.search(r"\bfun\s+\w+\s*\(\s*(?:@\w+\s+)?\w+\s*:\s*(\w+)",blk); 
            if m: han[m.group(1)].add(repo)
            else: print("UNPARSED handler",p,i+1)
dr2=[]
for e in set(pub)|set(han):
    dr2+= [f"{e} publish {r}" for r in pub[e]]+[f"{e} handle {r}" for r in han[e]]
cmp("DR2",dr2)
dr1=[f"{p} {e} {h}" for e in set(pub)|set(han) for p in pub[e] for h in han[e] if p!=h]
cmp("DR1",dr1)
