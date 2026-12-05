//! 9.0 T105a: a Celery canvas signature (`x.s(..)`, `x.si(..)`, `x.signature(..)`) is a producer
//! of task `x` at the line of its method token, wherever it sits. Same gate as `x.delay`.
//! Hand-written Python with invented names, through the real dispatch (`PolyglotIndexer`).
#![allow(clippy::unwrap_used, clippy::expect_used)]

use mesh_core::NodeKind;
use mesh_parsers::languages::PolyglotIndexer;
use std::path::Path;

/// `(topic, node kind, node line)` of each producer, sorted by line.
fn producers(code: &str) -> Vec<(String, NodeKind, usize)> {
    let fi = PolyglotIndexer::extract(Path::new("src/farm/views.py"), code, 0);
    assert!(!fi.parse_failed, "must parse");
    let mut v: Vec<_> = fi
        .producers
        .iter()
        .map(|(i, t)| (t.to_string(), fi.nodes[*i].kind, fi.nodes[*i].line_start))
        .collect();
    v.sort_by_key(|p| p.2);
    v
}

fn q(topic: &str, line: usize) -> (String, NodeKind, usize) {
    (topic.to_string(), NodeKind::Queue, line)
}

// lines: 1 import, 3 def, 4 return chain, 5 si, 6 si (on_error)
#[test]
fn chain_arguments_and_on_error_are_one_site_each() {
    let code = "from farm.tasks import step_one, step_two, fail

def start(a, c):
    return chain(
        step_one.si(a),
    ).on_error(fail.si(c))
";
    assert_eq!(producers(code), vec![q("step_one", 5), q("fail", 6)]);
}

#[test]
fn group_generator_and_chord_body() {
    let code = "from farm.tasks import tick, total

def fan(xs):
    group(tick.s(i) for i in xs).apply_async()
    chord([tick.s(1)], total.s())
";
    assert_eq!(
        producers(code),
        vec![q("tick", 4), q("tick", 5), q("total", 5)]
    );
}

#[test]
fn pipe_operands() {
    let code = "from farm.tasks import handle, after

def go(x, y):
    return handle.si(x) | after.si(y)
";
    assert_eq!(producers(code), vec![q("handle", 4), q("after", 4)]);
}

#[test]
fn link_keyword_and_apply_async_count_separately() {
    let code = "from farm.tasks import run, done

def go(args):
    run.apply_async(args, link=done.s())
";
    assert_eq!(producers(code), vec![q("run", 4), q("done", 4)]);
}

#[test]
fn signature_assigned_then_delayed_is_one_site_at_the_signature() {
    let code = "from farm.tasks import run

def go():
    sig = run.signature((1,), queue='q')
    sig.delay()
";
    assert_eq!(producers(code), vec![q("run", 4)]);
}

#[test]
fn a_sent_signature_is_one_site_not_two() {
    let code = "from farm.tasks import run, other

def go():
    run.s(1).delay()
    other.si(2).apply_async()
    run.s(1).set(countdown=3).delay()
";
    assert_eq!(
        producers(code),
        vec![q("run", 4), q("other", 5), q("run", 6)]
    );
}

#[test]
fn a_task_of_the_same_file_and_a_pending_app_task() {
    let code = "from celery import shared_task

@shared_task
def local_job(n):
    pass

def go():
    return local_job.s(1) | local_job.si(2)
";
    assert_eq!(producers(code), vec![q("local_job", 8), q("local_job", 8)]);
}

#[test]
fn ungated_receivers_are_no_producer() {
    let code = "from farm.tasks import run
from invoke import task as itask
import inspect

class Handler:
    def go(self, t):
        self.t.si(1)
        t.s(2)
        itask.s(3)
        inspect.signature(run)
        local = make()
        local.si(4)
        run.s(1).s(2)
";
    // only the innermost of `run.s(1).s(2)` is a site
    assert_eq!(producers(code), vec![q("run", 13)]);
}

#[test]
fn a_signature_by_task_name_on_an_app_is_no_producer() {
    let code = "import celery
from celery import current_app
from proj.celery import app
from proj.config import conf_app
from farm.tasks import run

def go(name):
    celery.signature('farm.run')
    current_app.signature('farm.run')
    app.signature('farm.run', args=(1,)).delay()
    conf_app.signature('farm.run')
    app.signature(name)
    run.signature((1,), queue='q')
";
    // only the task's own signature (line 13) is a site
    assert_eq!(producers(code), vec![q("run", 13)]);
}

// lines: 1-2 imports, 4 def, 5 the sent signature, 6 a signature of its own
#[test]
fn a_task_defined_in_a_celery_named_module_keeps_its_signature() {
    let code = "from proj.celery import debug_task
from myapp.celery import tasks

def go():
    debug_task.signature((1,)).delay()
    tasks.run.signature((1,))
";
    assert_eq!(producers(code), vec![q("debug_task", 5), q("run", 6)]);
}

// lines: 1-3 imports, 5 def, 6 and 7 apps (no producer), 8 a task of a celery module, 9 a task
// of another module, 10 a task named `app`
#[test]
fn an_app_is_told_by_its_name_and_its_module_together() {
    let code = "from proj.celery import celery_app, app, job
from proj.tasks import cleanup_celery_results, app as tasks_app
from farm.tasks import run

def go(name):
    celery_app.signature(name)
    app.signature(name)
    job.signature((1,))
    cleanup_celery_results.signature((2,))
    tasks_app.signature((3,))
    run.signature((4,))
";
    assert_eq!(
        producers(code),
        vec![
            q("job", 8),
            q("cleanup_celery_results", 9),
            q("tasks_app", 10),
            q("run", 11)
        ]
    );
}

#[test]
fn a_task_named_app_or_with_a_celery_word_keeps_its_signature() {
    let code = "from proj.tasks import cleanup_celery_results, app

def go():
    cleanup_celery_results.signature((1,)).delay()
    app.signature((2,)).delay()
";
    assert_eq!(
        producers(code),
        vec![q("cleanup_celery_results", 4), q("app", 5)]
    );
}

#[test]
fn a_signature_on_a_task_of_an_unnamed_app_waits_for_the_cross_file_join() {
    // `app` comes from a module with neither `celery` nor `tasks`: decided across files, so the
    // site is parked (not a producer yet), once per signature and not for the sent shape.
    let code = "from proj.config import app

@app.task
def job(n):
    pass

def go():
    job.s(1) | job.si(2)
    job.s(3).delay()
";
    let fi = PolyglotIndexer::extract(Path::new("src/farm/views.py"), code, 0);
    let lines: Vec<u32> = fi
        .celery
        .sites
        .iter()
        .filter(|s| s.producer)
        .map(|s| s.line)
        .collect();
    assert_eq!(lines, vec![8, 8, 9]);
    assert!(fi.producers.is_empty());
}
