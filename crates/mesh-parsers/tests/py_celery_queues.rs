//! 9.0 T105b-1: a literal Celery `queue=` on a task decorator or on a send is recorded as a
//! `&<queue>=<task>` route (never an edge) on the node of the task or of the send. Hand-written
//! Python with invented names, through the real dispatch (`PolyglotIndexer`).
#![allow(clippy::unwrap_used, clippy::expect_used)]

use mesh_core::NodeKind;
use mesh_parsers::languages::PolyglotIndexer;
use mesh_parsers::FileIndex;
use std::path::Path;

fn extract(path: &str, code: &str) -> FileIndex {
    let fi = PolyglotIndexer::extract(Path::new(path), code, 0);
    assert!(!fi.parse_failed, "must parse");
    fi
}

/// `(record, line of its node)` of every queue route, sorted by line then record.
fn routes_of(fi: &FileIndex) -> Vec<(String, usize)> {
    let mut v: Vec<_> = fi
        .rpc_calls
        .iter()
        .filter(|(_, r)| r.starts_with('&'))
        .map(|(i, r)| (r.to_string(), fi.nodes[*i].line_start))
        .collect();
    v.sort_by(|a, b| (a.1, &a.0).cmp(&(b.1, &b.0)));
    v
}

fn routes(code: &str) -> Vec<(String, usize)> {
    routes_of(&extract("src/farm/views.py", code))
}

fn r(record: &str, line: usize) -> (String, usize) {
    (record.to_string(), line)
}

// lines: 1 import, 3-5 bake, 7-9 pack (name= override), 11-13 shared, 15-17 positional only
#[test]
fn a_decorator_queue_keyword_is_a_route_on_the_task() {
    let code = "from celery import Celery, shared_task
app = Celery('farm')
@app.task(queue='ovens')
def bake(n):
    pass

@app.task(name='farm.pack.v2', queue='boxes')
def pack(n):
    pass

@shared_task(bind=True, queue=\"crates\")
def stack(self):
    pass
";
    assert_eq!(
        routes(code),
        vec![
            r("&ovens=bake", 4),
            r("&boxes=farm.pack.v2", 8),
            r("&~farm.pack.v2", 8),
            r("&crates=stack", 12),
        ]
    );
}

#[test]
fn a_decorator_queue_that_is_not_a_plain_literal_is_no_route() {
    let code = "from celery import Celery
app = Celery('farm')
QUEUE = 'ovens'

@app.task(queue=QUEUE)
def a(): pass

@app.task(queue=f'oven_{1}')
def b(): pass

@app.task('ovens')
def c(): pass

@app.task(queue_name='ovens')
def d(): pass

@app.task(options={'queue': 'ovens'})
def e(): pass

@app.task(queue='')
def f(): pass

@app.task(queue='a=b')
def g(): pass

@app.task(queue='a~b')
def h(): pass
";
    assert_eq!(routes(code), Vec::new());
}

#[test]
fn a_queue_keyword_on_a_decorator_that_is_no_celery_task_is_no_route() {
    // invoke's `@task` has no Celery import: no consumer, so no route either
    let code = "from invoke import task

@task(queue='ovens')
def tidy(c):
    pass
";
    assert_eq!(routes(code), Vec::new());
}

// lines: 3 own apply_async queue, 4 set on a signature, 5 signature options, 6 queue of the send
// wins over the set, 7 outermost set wins
#[test]
fn a_send_with_a_literal_queue_is_a_route_on_its_own_site() {
    let code = "from farm.tasks import run, walk
def go():
    run.apply_async(args=[1], queue='ovens')
    walk.s(2).set(queue='crates').apply_async()
    walk.signature((3,), queue='boxes').apply_async()
    run.s(4).set(queue='boxes').apply_async(queue='ovens')
    walk.s(5).set(queue='boxes').set(queue='crates').delay()
";
    assert_eq!(
        routes(code),
        vec![
            r("&ovens=run", 3),
            r("&crates=walk", 4),
            r("&boxes=walk", 5),
            r("&ovens=run", 6),
            r("&crates=walk", 7),
        ]
    );
}

// A `queue=` that is no usable literal routes the send somewhere the decorator route must not
// claim: the text-free marker `&=<task>` (no queue key matches it), never the refused text.
// lines: 3, 4 and 9 pass `queue` to the task (`delay`, `s`) or name another keyword: nothing recorded
#[test]
fn a_queue_that_is_no_usable_literal_is_the_routed_elsewhere_marker() {
    let code = "from farm.tasks import run
def go(q):
    run.delay(queue='ovens')
    run.s(1, queue='ovens')
    run.s(2).set(queue='ovens')
    run.apply_async(queue=q)
    run.apply_async(queue=f'o_{q}')
    run.apply_async(queue='')
    run.apply_async(args=[1], queue_name='ovens')
    run.s(3).apply_async(link=run.s(queue='ovens'))
";
    let marker = |line| r("&=run", line);
    assert_eq!(
        routes(code),
        // lines 4 and 10: `run.s(.., queue=..)` is a task kwarg, no route and no marker
        vec![marker(5), marker(6), marker(7), marker(8)]
    );
}

// lines: 5 a variable on apply_async, 6 a variable on a set before apply_async, 7 a literal on a
// set of a signature in a canvas (no terminal send of its own), 8 a signature with none
#[test]
fn a_send_with_another_queue_is_marked_in_each_form() {
    let code = "from celery import chain
from farm.tasks import bake_loaf, glaze
QNAME = 'x'
def go():
    bake_loaf.apply_async(args=[1], queue=QNAME)
    bake_loaf.s(1).set(queue=QNAME).apply_async()
    chain(bake_loaf.s(1).set(queue='proofing'), glaze.s()).apply_async()
";
    assert_eq!(
        routes(code),
        vec![
            r("&=bake_loaf", 5),
            r("&=bake_loaf", 6),
            r("&=bake_loaf", 7)
        ]
    );
}

#[test]
fn a_set_in_the_chain_does_not_make_a_second_producer() {
    let code = "from farm.tasks import run
def go():
    run.s(1).set(queue='ovens').apply_async()
    run.s(2).set(countdown=3)
";
    let fi = extract("src/farm/views.py", code);
    let mut sites: Vec<_> = fi
        .producers
        .iter()
        .map(|(i, t)| (t.to_string(), fi.nodes[*i].kind, fi.nodes[*i].line_start))
        .collect();
    sites.sort_by_key(|s| s.2);
    // line 3 is the one site of the sent signature; line 4 is a signature of its own
    assert_eq!(
        sites,
        vec![
            ("run".to_string(), NodeKind::Queue, 3),
            ("run".to_string(), NodeKind::Queue, 4),
        ]
    );
    assert_eq!(routes_of(&fi), vec![r("&ovens=run", 3)]);
}

#[test]
fn a_credential_shaped_queue_is_no_route_and_reaches_no_cache_field() {
    let canary = ["amqp://svc", ":pw9@broker"].concat();
    let code = format!(
        "from celery import Celery
from farm.tasks import run
app = Celery('farm')

@app.task(queue='{canary}')
def a(): pass

def go():
    run.apply_async(queue='{canary}')
"
    );
    let fi = extract("src/farm/views.py", &code);
    // the send is marked as routed elsewhere; the refused text is stored nowhere
    assert_eq!(routes_of(&fi), vec![r("&=run", 9)]);
    let cached = serde_json::to_string(&fi).unwrap();
    assert!(!cached.contains("pw9"), "{cached}");
}

// ---- an app another file defines ----------------------------------------------------------

fn linked(files: &[(&str, &str)], at: &str) -> FileIndex {
    let mut table = mesh_core::CeleryTable::default();
    let indexes: Vec<(&str, FileIndex)> = files
        .iter()
        .map(|(path, code)| (*path, extract(path, code)))
        .collect();
    for (path, index) in &indexes {
        table.set_file(
            Path::new(path),
            mesh_core::CeleryFile::from_source(&index.celery),
        );
    }
    let (path, index) = indexes
        .into_iter()
        .find(|(path, _)| *path == at)
        .expect("file");
    let mut index = index;
    index.link_celery(&table, Path::new(path));
    index
}

const CONFIG: &str = "from celery import Celery\napp = Celery('farm')\n";

#[test]
fn a_route_waits_for_the_app_another_file_defines() {
    let tasks = "from farm.config import app

@app.task(queue='ovens')
def bake(n):
    pass

def go():
    bake.apply_async(queue='ovens')
";
    let files = [("w/farm/config.py", CONFIG), ("w/farm/tasks.py", tasks)];
    // not linked yet: nothing is a task, so nothing is recorded
    assert_eq!(routes_of(&extract("w/farm/tasks.py", tasks)), Vec::new());
    let linked = linked(&files, "w/farm/tasks.py");
    assert_eq!(
        routes_of(&linked),
        vec![r("&ovens=bake", 4), r("&ovens=bake", 8)]
    );
    // the route sits on the consumer and on the producer node it names
    for (i, rec) in linked.rpc_calls.iter().filter(|(_, r)| r.starts_with('&')) {
        let on = |pairs: &[(usize, compact_str::CompactString)]| {
            pairs.iter().any(|(n, t)| n == i && t == "bake")
        };
        assert!(on(&linked.consumers) || on(&linked.producers), "{rec}");
    }
}

#[test]
fn an_app_no_file_defines_leaves_no_route() {
    let tasks = "from farm.config import app

@app.task(queue='ovens')
def bake(n):
    pass
";
    let linked = linked(
        &[("w/farm/config.py", "x = 1\n"), ("w/farm/tasks.py", tasks)],
        "w/farm/tasks.py",
    );
    assert_eq!(routes_of(&linked), Vec::new());
}

// 9.0 T105b-2: a literal `task_routes` dict records one `&<queue>~<pattern>` per usable entry,
// in source order, on the first node of the settings file.
const SETTINGS: &str = "import re

CELERY_TASK_ROUTES = {
    'farm.pack.*': {'queue': 'boxes'},
    're': {'queue': 'x', 'exchange': 'y'},
    re.compile('farm.crates.*'): {'queue': 'crates'},
    'farm.plain.*': {'exchange': 'plain'},
    'farm.dyn.*': {'queue': QNAME},
    'farm.fq.*': {'queue': f'fq{n}'},
    'farm.call.*': make(),
    'farm.exact': {'queue': 'barn'},
    **OTHER,
}
";

fn task_routes(path: &str, code: &str) -> Vec<String> {
    let fi = extract(path, code);
    fi.rpc_calls
        .iter()
        .filter(|(_, r)| r.starts_with('&'))
        .map(|(i, r)| {
            assert_eq!(*i, 0, "the first node of the file");
            r.to_string()
        })
        .collect()
}

#[test]
fn a_literal_task_routes_dict_records_each_usable_entry_in_order() {
    assert_eq!(
        task_routes("farm/settings.py", SETTINGS),
        ["&boxes~farm.pack.*", "&x~re", "&barn~farm.exact"]
    );
}

#[test]
fn the_other_names_and_the_conf_form_are_read_a_wrong_name_is_not() {
    for (target, read) in [
        ("task_routes", true),
        ("CELERY_ROUTES", true),
        ("app.conf.task_routes", true),
        ("settings.conf.CELERY_TASK_ROUTES", true),
        ("ROUTES_TABLE", false),
        ("task_route", false),
        ("task_routes_extra", false),
    ] {
        let code = format!("{target} = {{'farm.pack.*': {{'queue': 'boxes'}}}}\n");
        let got = task_routes("farm/settings.py", &code);
        let want: &[&str] = if read { &["&boxes~farm.pack.*"] } else { &[] };
        assert_eq!(got, want, "{target}");
    }
}

#[test]
fn a_non_literal_dict_or_a_credential_shaped_queue_or_pattern_records_nothing() {
    let canary = ["amqp://svc", ":pw9@broker"].concat();
    // Made only of name characters, so only the credential check refuses it.
    let token = ["ghp", "_", "a1B2c3D4e5F6g7H8i9J0k1L2m3N4o5P6q7R8"].concat();
    for code in [
        format!("CELERY_TASK_ROUTES = {{'{token}': {{'queue': 'q'}}}}\n"),
        "CELERY_TASK_ROUTES = build()\n".to_string(),
        "CELERY_TASK_ROUTES = dict(a={'queue': 'q'})\n".to_string(),
        "CELERY_TASK_ROUTES = ROUTES\nROUTES = {'a.*': {'queue': 'q'}}\n".to_string(),
        format!("CELERY_TASK_ROUTES = {{'farm.*': {{'queue': '{canary}'}}}}\n"),
        format!("CELERY_TASK_ROUTES = {{'{canary}': {{'queue': 'q'}}}}\n"),
        "CELERY_TASK_ROUTES = {'farm.*?': {'queue': 'q'}, 'a=b': {'queue': 'q'}}\n".to_string(),
        "CELERY_TASK_ROUTES = {'farm.*': {'queue': 'a~b'}, 'farm.x': {'queue': 'a=b'}}\n"
            .to_string(),
    ] {
        let got = task_routes("farm/settings.py", &code);
        assert!(got.is_empty(), "{code}: {got:?}");
    }
}

#[test]
fn only_the_last_assignment_of_the_file_is_read_and_only_at_module_level() {
    let first = "CELERY_ROUTES = {'a.*': {'queue': 'old'}}\nCELERY_TASK_ROUTES = {'b.*': {'queue': 'new'}}\n";
    assert_eq!(task_routes("farm/settings.py", first), ["&new~b.*"]);
    let swapped = "CELERY_TASK_ROUTES = {'b.*': {'queue': 'new'}}\nCELERY_ROUTES = {'a.*': {'queue': 'old'}}\n";
    assert_eq!(task_routes("farm/settings.py", swapped), ["&old~a.*"]);
    // The last one is no dict literal: nothing is known, the earlier one is not a fallback.
    let dynamic = "CELERY_TASK_ROUTES = {'b.*': {'queue': 'new'}}\nCELERY_TASK_ROUTES = build()\n";
    assert!(task_routes("farm/settings.py", dynamic).is_empty());
    // A function body and a class body are no module-level setting.
    for code in [
        "def configure(app):\n    task_routes = {'b.*': {'queue': 'new'}}\n    return task_routes\n",
        "class Config:\n    CELERY_TASK_ROUTES = {'b.*': {'queue': 'new'}}\n",
    ] {
        assert!(task_routes("farm/settings.py", code).is_empty(), "{code}");
    }
}

#[test]
fn a_dotted_name_override_is_declared_on_its_task_and_no_other_name_is() {
    let code = "from celery import Celery, shared_task
app = Celery('farm')
@app.task(name='farm.pack.v2')
def pack(n):
    pass

@app.task(name='unpack')
def unpack(n):
    pass

@app.task(name='same')
def same(n):
    pass

@shared_task
def plain():
    pass
";
    let fi = extract("src/farm/views.py", code);
    let declared: Vec<(String, usize)> = fi
        .rpc_calls
        .iter()
        .filter(|(_, r)| r.starts_with("&~"))
        .map(|(i, r)| (r.to_string(), fi.nodes[*i].line_start))
        .collect();
    assert_eq!(declared, [("&~farm.pack.v2".to_string(), 4)]);
}
