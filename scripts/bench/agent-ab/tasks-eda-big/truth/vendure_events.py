"""Extract Vendure EventBus publish sites and ofType subscribers (non-test backend code).
usage: python3 -I vendure_events.py <vendure_root>
prints: PUB <EventClass> <file>:<line> <enclosingClass>.<method>
        SUB <EventClass> <file>:<line> <enclosingClass>
        PUBVAR <file>:<line> <text>   (publish of a variable: needs manual reading)"""
import os, re, sys
root = sys.argv[1]
skip = re.compile(r'(/node_modules/|/dist/|/admin-ui/|/dashboard/|/dev-server/|/e2e/|/test/|/mock|\.spec\.ts$|\.e2e-spec\.ts$|/cli/|/create/)')
pub = re.compile(r'eventBus\s*\??\.\s*publish\s*\(\s*(new\s+(\w+)|([^)]*))', re.S)
sub = re.compile(r'\.ofType\s*\(\s*(\w+)\s*\)')
blk = re.compile(r'registerBlockingEventHandler\s*\(\s*\{.*?event\s*:\s*(\[[^\]]*\]|\w+)', re.S)
email = re.compile(r"new EmailEventListener\(\s*['\"]([\w-]+)['\"]\s*\)\s*\.on\(\s*(\w+)\s*\)", re.S)
cls = re.compile(r'^\s*(?:export\s+)?(?:abstract\s+)?class\s+(\w+)', re.M)
meth = re.compile(r'^\s{4}(?:private\s+|protected\s+|public\s+)?(?:static\s+)?(?:async\s+)?(\w+)\s*(?:<[^>]*>)?\s*\(', re.M)
def ctx(text, pos):
    c = [m.group(1) for m in cls.finditer(text, 0, pos)]
    ms = [m.group(1) for m in meth.finditer(text, 0, pos) if m.group(1) not in ('if','for','while','switch','return','catch')]
    return (c[-1] if c else '-') + '.' + (ms[-1] if ms else '-')
for d, _, fs in os.walk(root):
    for f in fs:
        p = os.path.join(d, f)
        if not f.endswith('.ts') or f.endswith('.d.ts') or skip.search(p): continue
        t = open(p, encoding='utf-8', errors='ignore').read()
        rel = os.path.relpath(p, root)
        ln = lambda pos: t.count('\n', 0, pos) + 1
        for m in pub.finditer(t):
            if m.group(2): print(f"PUB {m.group(2)} {rel}:{ln(m.start())} {ctx(t, m.start())}")
            else: print(f"PUBVAR {rel}:{ln(m.start())} {ctx(t, m.start())} {m.group(3).strip()[:60]!r}")
        for m in sub.finditer(t):
            print(f"SUB {m.group(1)} {rel}:{ln(m.start())} {ctx(t, m.start())}")
        for m in blk.finditer(t):
            print(f"BLOCKING {m.group(1)} {rel}:{ln(m.start())} {ctx(t, m.start())}")
        for m in email.finditer(t):
            print(f"EMAIL {m.group(2)} {rel}:{ln(m.start())} handler={m.group(1)}")
