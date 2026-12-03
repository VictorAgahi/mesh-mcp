"""Map NestJS controller routes to the usecase classes they execute (novu apps/api).
usage: python3 -I novu_routes.py <novu_root> <UsecaseClass> [...]
prints: ROUTE <METHOD> <controllerPrefix><path> <Controller>.<method> -> <UsecaseClass>  (file:line)"""
import os, re, sys
root, wanted = sys.argv[1], set(sys.argv[2:])
api = os.path.join(root, 'apps/api/src')
ctrl_re = re.compile(r"@Controller\(\s*(?:\{[^}]*path:\s*)?['\"`]?([^'\"`,)}]*)")
inj_re = re.compile(r"(?:private|protected|public)\s+(?:readonly\s+)?(\w+)\s*:\s*(\w+)")
route_re = re.compile(r"@(Get|Post|Put|Patch|Delete)\(\s*(?:['\"`]([^'\"`]*)['\"`])?")
meth_re = re.compile(r"^\s{2}(?:async\s+)?(\w+)\s*\(", re.M)
for d, _, fs in os.walk(api):
    for f in fs:
        if not f.endswith('.controller.ts'): continue
        p = os.path.join(d, f); t = open(p, encoding='utf-8').read()
        m = ctrl_re.search(t); prefix = (m.group(1) if m else '').strip('/')
        props = {a: b for a, b in inj_re.findall(t) if b in wanted}
        if not props: continue
        cname = (re.search(r'class\s+(\w+)', t) or [None, '?'])[1]
        routes = [(r.start(), r.group(1).upper(), (r.group(2) or '').strip('/')) for r in route_re.finditer(t)]
        for prop, uc in props.items():
            for c in re.finditer(r'this\.' + prop + r'\s*\.\s*execute\(', t):
                prev = [r for r in routes if r[0] < c.start()]
                mm = [x.group(1) for x in meth_re.finditer(t, 0, c.start())]
                if not prev: continue
                _, verb, path = prev[-1]
                print(f"ROUTE {verb} /{prefix}/{path} {cname}.{mm[-1] if mm else '?'} -> {uc}  ({os.path.relpath(p, root)}:{t.count(chr(10),0,c.start())+1})")
