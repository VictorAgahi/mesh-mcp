#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! 9.0 T104c through the whole stack: a Python producer is a node at the call line, and the
//! tools still name the function that publishes. Invented names.

mod common;

use mesh_core::{AppState, AuditLogger, BackgroundRescanEngine, Config};
use mesh_server::tools::ToolRegistry;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Arc;

const TASKS: &str = "from celery import shared_task

@shared_task
def ripen(n):
    pass

def queue_harvest(a):
    a = 1
    a = 2
    a = 3
    a = 4
    a = 5
    ripen.apply_async(args=[1])

    ripen.delay(2)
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

#[tokio::test]
async fn analyze_impact_names_the_publishing_function_for_each_call() {
    let tmp = tempfile::tempdir().unwrap();
    let root = dunce::canonicalize(tmp.path()).unwrap();
    std::fs::write(root.join("tasks.py"), TASKS).unwrap();
    let state = state_for(&root);
    let out = text(&state, "analyze_impact", json!({"target": "ripen"})).await;
    let rows: Vec<&str> = out.lines().filter(|l| l.contains("| producer |")).collect();
    assert_eq!(rows.len(), 2, "{out}");
    assert!(
        rows[0].contains("`tasks.py:13` | exact | `queue_harvest` |"),
        "{out}"
    );
    assert!(
        rows[1].contains("`tasks.py:15` | exact | `queue_harvest` |"),
        "{out}"
    );
    // A producer call-site node is no topic declaration: only the task's own node is a topic row.
    let topics: Vec<&str> = out.lines().filter(|l| l.contains("| topic |")).collect();
    assert!(topics.iter().any(|l| l.contains("`tasks.py:4`")), "{out}");
    assert!(
        topics
            .iter()
            .all(|l| !l.contains("`tasks.py:13`") && !l.contains("`tasks.py:15`")),
        "{out}"
    );
    // The consumer stays on the task function.
    assert!(
        out.lines()
            .any(|l| l.contains("| consumer |") && l.contains("`tasks.py:4`")),
        "{out}"
    );
}

fn producer_rows(out: &str) -> Vec<String> {
    out.lines()
        .filter(|l| l.contains("| producer |"))
        .map(str::to_string)
        .collect()
}

/// A producer written inside a Celery task (a `Queue` node itself) is still published by that
/// task: `via` names it, as it names any other enclosing function.
#[tokio::test]
async fn a_publish_inside_a_celery_task_names_the_task_in_via() {
    let tmp = tempfile::tempdir().unwrap();
    let root = dunce::canonicalize(tmp.path()).unwrap();
    // same-file app
    std::fs::write(
        root.join("tasks.py"),
        "from celery import shared_task

@shared_task
def ripen(n):
    pass

@shared_task
def pick(n):
    n = 1
    ripen.delay(n)
",
    )
    .unwrap();
    // an app another file defines, and a Kafka-shaped produce inside a task
    std::fs::create_dir_all(root.join("farm")).unwrap();
    std::fs::write(
        root.join("farm/conf.py"),
        "from celery import Celery\napp = Celery(\"farm\")\n",
    )
    .unwrap();
    std::fs::write(
        root.join("farm/jobs.py"),
        "from kafka import KafkaProducer
from .conf import app

producer = KafkaProducer()

@app.task
def weigh(n):
    n = 1
    producer.send('crate.weighed', b'x')

@app.task
def sort_crates(n):
    n = 1
    weigh.delay(n)
",
    )
    .unwrap();
    let state = state_for(&root);
    let ripen = producer_rows(&text(&state, "analyze_impact", json!({"target": "ripen"})).await);
    assert_eq!(ripen.len(), 1, "{ripen:?}");
    assert!(
        ripen[0].contains("`tasks.py:10`") && ripen[0].ends_with("| `pick` |"),
        "{ripen:?}"
    );
    let weighed =
        producer_rows(&text(&state, "analyze_impact", json!({"target": "crate.weighed"})).await);
    assert_eq!(weighed.len(), 1, "{weighed:?}");
    assert!(
        weighed[0].contains("`farm/jobs.py:9`") && weighed[0].ends_with("| `weigh` |"),
        "{weighed:?}"
    );
    let weigh = producer_rows(&text(&state, "analyze_impact", json!({"target": "weigh"})).await);
    assert_eq!(weigh.len(), 1, "{weigh:?}");
    assert!(
        weigh[0].contains("`farm/jobs.py:14`") && weigh[0].ends_with("| `sort_crates` |"),
        "{weigh:?}"
    );
}
