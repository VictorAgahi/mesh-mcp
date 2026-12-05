#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! 9.0 T105b-1 through the whole stack: a Celery queue named in `queue=` is a query target.
//! `analyze_impact` and `trace_flow` list the sites the queue carries (told by their task), no
//! edge or topic pair is added, and a name that is no topic nor queue says it matched by
//! substring. Invented names.

mod common;

use mesh_core::{AppState, AuditLogger, BackgroundRescanEngine, Config};
use mesh_server::tools::ToolRegistry;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Arc;

const CELERY: &str = "from celery import Celery

app = Celery(\"bakery\")
";

const TASKS: &str = "from bakery.celery import app

@app.task(queue=\"ovens\")
def bake_loaf(n):
    return n

@app.task
def glaze(n):
    return n

@app.task(queue=\"ovens_cleanup\")
def scrub():
    pass

@app.task(queue=\"send_mail\")
def send_mail(to):
    pass
";

const VIEWS: &str = "from bakery.tasks import bake_loaf, glaze, scrub, send_mail

def view_a():
    bake_loaf.delay(1)

def view_b():
    glaze.apply_async(args=[2], queue=\"ovens\")

def view_c():
    glaze.s(3).set(queue=\"ovens\").apply_async()

def view_d():
    glaze.delay(4)

def view_e():
    bake_loaf.apply_async(args=[5], queue=\"proofing\")

def view_f():
    glaze.delay(queue=\"ovens\")

def view_g():
    scrub.delay()

def view_h():
    send_mail.delay(\"a\")
";

const EVENTS: &str = "from kafka import KafkaConsumer, KafkaProducer

producer = KafkaProducer()

def announce():
    producer.send(\"ovens_created\", b\"x\")

def listen():
    consumer = KafkaConsumer(\"ovens_created\")
    return consumer
";

const CONFIG: &str = "from celery import Celery

app = Celery(\"jobs\")
";

const JOBS: &str = "from bakery.config import app

@app.task(queue=\"ovens\")
def slice_loaf():
    pass

def run_slice():
    slice_loaf.apply_async(queue=\"ovens\")
";

const OPS: &str = "from invoke import task

@task(queue=\"ovens\")
def tidy(c):
    pass
";

fn state_for(root: &Path) -> Arc<AppState> {
    let cfg =
        Config::load_from_str("[workspace]\nname = \"t\"\nversion = \"0\"\nroots = [\".\"]\n")
            .expect("config");
    let audit = Arc::new(AuditLogger::new_in_memory().expect("audit"));
    let rescan = Arc::new(BackgroundRescanEngine::new().expect("rescan"));
    let state = Arc::new(AppState::new(cfg, vec![root.to_path_buf()], audit, rescan));
    let snap = mesh_server::WorkspaceIndexer::build_snapshot(
        &state.config,
        &state.allowed_roots,
        None,
        None,
        None,
    );
    state.install_snapshot(snap);
    state
}

async fn text(state: &Arc<AppState>, tool: &str, args: Value) -> String {
    match ToolRegistry::call_tool(tool, args, state.clone()).await {
        Ok(v) => common::plain(v["content"][0]["text"].as_str().unwrap_or("")),
        Err(e) => format!("{e:?}"),
    }
}

/// A workspace of the fixture; `strip` removes every queue the fixture names (the same files
/// with no `queue=` text) so the task queries can be compared.
fn workspace(strip: bool, extra: &[(&str, &str)]) -> (tempfile::TempDir, std::path::PathBuf) {
    let tmp = tempfile::tempdir().unwrap();
    let root = dunce::canonicalize(tmp.path()).unwrap();
    std::fs::create_dir_all(root.join("bakery")).unwrap();
    let cut = |s: &str| {
        if !strip {
            return s.to_string();
        }
        s.replace("@app.task(queue=\"ovens\")", "@app.task")
            .replace("@app.task(queue=\"ovens_cleanup\")", "@app.task")
            .replace("@app.task(queue=\"send_mail\")", "@app.task")
            .replace(", queue=\"ovens\"", "")
            .replace(", queue=\"proofing\"", "")
            .replace("queue=\"ovens\"", "")
    };
    for (name, body) in [
        ("celery.py", CELERY),
        ("tasks.py", TASKS),
        ("views.py", VIEWS),
        ("events.py", EVENTS),
        ("config.py", CONFIG),
        ("jobs.py", JOBS),
        ("ops.py", OPS),
    ]
    .iter()
    .chain(extra.iter())
    {
        std::fs::write(root.join("bakery").join(name), cut(body)).unwrap();
    }
    (tmp, root)
}

fn root_name(root: &Path) -> String {
    root.file_name().unwrap().to_string_lossy().to_string()
}

fn unroot(out: &str, name: &str) -> String {
    out.replace(name, "ROOT")
}

fn rows<'a>(out: &'a str, role: &str) -> Vec<&'a str> {
    let tag = format!("| {role} |");
    out.lines().filter(|l| l.contains(&tag)).collect()
}

#[tokio::test]
async fn the_queue_lists_the_sites_it_carries_and_no_other() {
    let (_tmp, root) = workspace(false, &[]);
    let state = state_for(&root);
    let out = text(&state, "analyze_impact", json!({"target": "ovens"})).await;
    let producers = rows(&out, "producer");
    // L_a (decorator route), L_b and L_c (per-send), the jobs.py send; not L_d (default queue),
    // L_e (its own queue= wins), L_f (`delay(queue=)` is a task argument).
    let wanted = [
        "`bakery/views.py:4`",
        "`bakery/views.py:7`",
        "`bakery/views.py:10`",
        "`bakery/jobs.py:8`",
    ];
    assert_eq!(producers.len(), wanted.len(), "{out}");
    for w in wanted {
        assert!(producers.iter().any(|p| p.contains(w)), "{w}\n{out}");
    }
    for decoy in ["views.py:13", "views.py:16", "views.py:19", "views.py:22"] {
        assert!(
            !producers.iter().any(|p| p.contains(decoy)),
            "{decoy}\n{out}"
        );
    }
    // The consumers: the two decorator routes, and the task the per-send routes name.
    let consumers = rows(&out, "consumer");
    assert_eq!(consumers.len(), 3, "{out}");
    for (name, tag) in [
        ("bake_loaf", "task bake_loaf"),
        ("glaze", "task glaze"),
        ("slice_loaf", "task slice_loaf"),
    ] {
        let row = consumers.iter().find(|c| c.contains(&format!("`{name}`")));
        assert!(row.is_some_and(|r| r.contains(tag)), "{name}\n{out}");
    }
    // No row of the topic or of the other queues.
    assert!(!out.contains("ovens_created"), "{out}");
    assert!(!out.contains("ovens_cleanup"), "{out}");
    assert!(!out.contains("scrub"), "{out}");
    assert!(!out.contains("tidy"), "{out}");
    assert!(!out.contains("No topic or Celery queue is named"), "{out}");
    assert_eq!(rows(&out, "topic").len(), 0, "{out}");
    assert!(out.contains("Celery queue `ovens`"), "{out}");
}

#[tokio::test]
async fn the_rows_say_which_task_and_the_decorator_route_is_exact() {
    let (_tmp, root) = workspace(false, &[]);
    let state = state_for(&root);
    let out = text(&state, "analyze_impact", json!({"target": "ovens"})).await;
    let producers = rows(&out, "producer");
    let at = |needle: &str| *producers.iter().find(|p| p.contains(needle)).unwrap();
    assert!(
        at("views.py:4`").contains("`task bake_loaf`, in `view_a`"),
        "{out}"
    );
    assert!(at("views.py:7`").contains("task glaze"), "{out}");
    assert!(at("views.py:10`").contains("task glaze"), "{out}");
    assert!(at("jobs.py:8`").contains("task slice_loaf"), "{out}");
    let bake = rows(&out, "consumer")
        .into_iter()
        .find(|c| c.contains("`bake_loaf`"))
        .unwrap();
    assert!(bake.contains("| exact |"), "{out}");
}

#[tokio::test]
async fn a_reverse_trace_of_the_queue_starts_at_its_sites() {
    let (_tmp, root) = workspace(false, &[]);
    let state = state_for(&root);
    let out = text(
        &state,
        "trace_flow",
        json!({"target": "ovens", "direction": "reverse"}),
    )
    .await;
    assert!(out.contains("bake_loaf (queue ovens)"), "{out}");
    assert!(out.contains("glaze (queue ovens)"), "{out}");
    assert!(out.contains("slice_loaf (queue ovens)"), "{out}");
    for line in ["views.py:4", "views.py:7", "views.py:10", "jobs.py:8"] {
        assert!(out.contains(line), "{line}\n{out}");
    }
    assert!(!out.contains("ovens_created"), "{out}");
    assert!(!out.contains("No topic or Celery queue is named"), "{out}");
}

#[tokio::test]
async fn a_task_query_is_the_same_with_and_without_the_queue_text() {
    let (_a, with) = workspace(false, &[]);
    let (_b, without) = workspace(true, &[]);
    let (r1, r2) = (root_name(&with), root_name(&without));
    let (with, without) = (state_for(&with), state_for(&without));
    for target in ["glaze", "bake_loaf", "slice_loaf"] {
        for tool in ["analyze_impact", "trace_flow"] {
            // The tempdir names the root: same text, different spelling.
            let a = text(&with, tool, json!({"target": target})).await;
            let b = text(&without, tool, json!({"target": target})).await;
            let (a, b) = (unroot(&a, &r1), unroot(&b, &r2));
            assert!(!a.contains("queue"), "{target} {tool}\n{a}");
            assert_eq!(a, b, "{target} {tool}");
        }
    }
}

#[tokio::test]
async fn a_name_that_is_no_topic_nor_queue_says_it_matched_by_substring() {
    let (_tmp, root) = workspace(false, &[]);
    let state = state_for(&root);
    for tool in ["analyze_impact", "trace_flow"] {
        let out = text(&state, tool, json!({"target": "oven"})).await;
        assert!(
            out.contains("**No topic or Celery queue is named `oven`**"),
            "{tool}\n{out}"
        );
        assert!(out.contains("`ovens_created`"), "{tool}\n{out}");
        assert!(out.contains("Query one by its full name"), "{tool}\n{out}");
    }
    // The topic itself is exact: no note.
    let out = text(&state, "analyze_impact", json!({"target": "ovens_created"})).await;
    assert!(!out.contains("No topic or Celery queue is named"), "{out}");
    assert_eq!(rows(&out, "producer").len(), 1, "{out}");
}

#[tokio::test]
async fn a_queue_named_like_its_task_lists_each_site_once() {
    let (_tmp, root) = workspace(false, &[]);
    let state = state_for(&root);
    let out = text(&state, "analyze_impact", json!({"target": "send_mail"})).await;
    assert_eq!(rows(&out, "consumer").len(), 1, "{out}");
    assert_eq!(rows(&out, "producer").len(), 1, "{out}");
    assert!(!out.contains("task send_mail"), "{out}");
}

#[tokio::test]
async fn a_credential_shaped_queue_reaches_no_graph_node_nor_answer() {
    let canary = ["amqp://svc", ":pw9@broker"].concat();
    let extra = format!(
        "from bakery.tasks import glaze
from bakery.celery import app

@app.task(queue=\"{canary}\")
def vault():
    pass

def go():
    glaze.apply_async(queue=\"{canary}\")
"
    );
    let (_tmp, root) = workspace(false, &[("vault.py", extra.as_str())]);
    let state = state_for(&root);
    let snap = state.snapshot();
    let graph = format!(
        "{:?}\n{:?}",
        snap.contract_graph.all_nodes().collect::<Vec<_>>(),
        snap.contract_graph.all_edges()
    );
    drop(snap);
    let mut everything = graph;
    for target in ["svc", "broker", "ovens", "vault", "glaze"] {
        for tool in ["analyze_impact", "trace_flow"] {
            everything += &text(&state, tool, json!({"target": target})).await;
        }
    }
    everything += &text(&state, "visualize_mesh", json!({})).await;
    assert!(!everything.contains("pw9"), "{everything}");
    // The ordinary route of the same files is unaffected.
    let out = text(&state, "analyze_impact", json!({"target": "ovens"})).await;
    assert_eq!(rows(&out, "producer").len(), 4, "{out}");
}

#[tokio::test]
async fn a_send_routed_to_another_queue_is_not_listed_on_the_decorator_queue() {
    let canary = ["amqp://svc", ":pw9@broker"].concat();
    let odd = format!(
        "from celery import chain
from bakery.tasks import bake_loaf, glaze

QNAME = \"proofing\"

def odd_a():
    bake_loaf.apply_async(args=[1], queue=QNAME)

def odd_b():
    bake_loaf.s(1).set(queue=QNAME).apply_async()

def odd_c():
    bake_loaf.apply_async(queue=\"{canary}\")

def odd_d():
    chain(bake_loaf.s(1).set(queue=\"proofing\"), glaze.s()).apply_async()

def kept_e():
    chain(bake_loaf.s(1, queue=\"x\"), glaze.s()).apply_async()
"
    );
    let (_tmp, root) = workspace(false, &[("odd.py", odd.as_str())]);
    let state = state_for(&root);
    let out = text(&state, "analyze_impact", json!({"target": "ovens"})).await;
    for line in ["odd.py:7", "odd.py:10", "odd.py:13", "odd.py:16"] {
        assert!(!out.contains(line), "{line}\n{out}");
    }
    // `s(1, queue=..)` is a task kwarg: that canvas send stays on the decorator queue.
    assert_eq!(rows(&out, "producer").len(), 5, "{out}");
    assert!(out.contains("odd.py:19"), "{out}");
    // They are still producers of the task itself.
    let task = text(&state, "analyze_impact", json!({"target": "bake_loaf"})).await;
    for line in ["odd.py:7", "odd.py:10", "odd.py:13", "odd.py:16"] {
        assert!(task.contains(line), "{line}\n{task}");
    }
    assert!(!out.contains("pw9") && !task.contains("pw9"), "{out}{task}");
}

#[tokio::test]
async fn a_queue_named_like_its_task_keeps_the_task_name_on_its_trace() {
    let (_tmp, root) = workspace(false, &[]);
    let state = state_for(&root);
    for direction in ["reverse", "forward"] {
        let out = text(
            &state,
            "trace_flow",
            json!({"target": "send_mail", "direction": direction}),
        )
        .await;
        assert!(out.contains("send_mail"), "{direction}\n{out}");
        assert!(!out.contains("(queue send_mail)"), "{direction}\n{out}");
    }
}
