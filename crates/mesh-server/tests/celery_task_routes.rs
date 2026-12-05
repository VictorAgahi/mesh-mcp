#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! 9.0 T105b-2 through the whole stack: a literal Celery `task_routes` dict makes its queues
//! query targets, the tasks found by dotted name at query time (exact keys before globs, first
//! matching key wins), heuristic rows. Invented names.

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

@app.task
def glaze(n):
    return n

@app.task
def glaze_icing(n):
    return n

@app.task
def scrub():
    pass
";

const PASTRY: &str = "from celery import shared_task

@shared_task
def fold_dough():
    pass
";

const CAKES: &str = "from bakery.celery import app

@app.task
def whisk():
    pass
";

// Same module tail as bakery/pastry.py, another package: `bakery.pastry.*` must not take it.
const MYPASTRY: &str = "from celery import shared_task

@shared_task
def knead():
    pass
";

const ANNEX: &str = "from bakery.celery import app

@app.task
def glaze(n):
    return n
";

const LEGACY: &str = "from bakery.celery import app

app.conf.task_routes = {\"bakery.legacy.*\": {\"queue\": \"oldq\"}}

@app.task
def reheat():
    pass
";

const VIEWS: &str = "from bakery.tasks import glaze, glaze_icing, scrub
from bakery.pastry import fold_dough
from bakery.cakes import whisk

def view_a():
    glaze.delay(1)

def view_b():
    fold_dough.delay()

def view_c():
    glaze.apply_async(args=[2], queue=\"proofing\")

def view_d():
    scrub.delay()

def view_e():
    whisk.delay()
";

// Exact key after a glob that also names it, a glob before a broader glob, a regex key, and a
// value with no queue.
const SETTINGS: &str = "import re

CELERY_TASK_ROUTES = {
    \"bakery.tasks.*\": {\"queue\": \"baking\"},
    \"bakery.tasks.glaze\": {\"queue\": \"frosting\"},
    \"bakery.pastry.*\": {\"queue\": \"frosting\"},
    \"bakery.*\": {\"queue\": \"late\"},
    re.compile(r\"bakery\\.cakes\\..*\"): {\"queue\": \"sugar\"},
    \"bakery.plain.*\": {\"exchange\": \"plain\"},
}
";

// Not a routes setting by name, and a routes setting that is no literal.
const OTHER: &str = "ROUTES_TABLE = {\"bakery.tasks.glaze\": {\"queue\": \"decoyq\"}}
";
const DYN: &str = "QUEUE_CFG = {\"queue\": \"dynq\"}
CELERY_ROUTES = {\"bakery.tasks.glaze\": QUEUE_CFG}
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

fn workspace(extra: &[(&str, &str)]) -> (tempfile::TempDir, std::path::PathBuf) {
    let tmp = tempfile::tempdir().unwrap();
    let root = dunce::canonicalize(tmp.path()).unwrap();
    for dir in ["bakery", "mybakery", "annex"] {
        std::fs::create_dir_all(root.join(dir)).unwrap();
    }
    for (name, body) in [
        ("bakery/celery.py", CELERY),
        ("bakery/tasks.py", TASKS),
        ("bakery/pastry.py", PASTRY),
        ("bakery/cakes.py", CAKES),
        ("bakery/legacy.py", LEGACY),
        ("bakery/views.py", VIEWS),
        ("bakery/settings.py", SETTINGS),
        ("bakery/other.py", OTHER),
        ("bakery/dyn.py", DYN),
        ("mybakery/pastry.py", MYPASTRY),
        ("annex/tasks.py", ANNEX),
    ]
    .iter()
    .chain(extra.iter())
    {
        std::fs::write(root.join(name), body).unwrap();
    }
    (tmp, root)
}

fn rows<'a>(out: &'a str, role: &str) -> Vec<&'a str> {
    let tag = format!("| {role} |");
    out.lines().filter(|l| l.contains(&tag)).collect()
}

/// The consumer rows of `out`, each as the `path` of its row.
fn consumer_files(out: &str) -> Vec<String> {
    let mut v: Vec<String> = rows(out, "consumer")
        .iter()
        .map(|r| {
            let name = r.split('`').nth(1).unwrap_or_default();
            let file = r.split('`').nth(5).unwrap_or_default();
            format!("{name}@{}", file.split(':').next().unwrap_or_default())
        })
        .collect();
    v.sort();
    v
}

#[tokio::test]
async fn an_exact_key_beats_a_glob_that_names_the_task_too() {
    let (_tmp, root) = workspace(&[]);
    let state = state_for(&root);
    let out = text(&state, "analyze_impact", json!({"target": "frosting"})).await;
    // glaze (exact key, though `bakery.tasks.*` comes first) and fold_dough (the first glob that
    // names it); not annex/tasks.py::glaze, not glaze_icing (the exact key is the full name).
    assert_eq!(
        consumer_files(&out),
        ["fold_dough@bakery/pastry.py", "glaze@bakery/tasks.py"],
        "{out}"
    );
    // The sends of glaze and fold_dough; not the send routed to `proofing` by its own queue=.
    let producers = rows(&out, "producer");
    assert_eq!(producers.len(), 2, "{out}");
    assert!(
        producers.iter().any(|p| p.contains("`bakery/views.py:6`")),
        "{out}"
    );
    assert!(
        producers.iter().any(|p| p.contains("`bakery/views.py:9`")),
        "{out}"
    );
    assert!(!out.contains("views.py:12"), "{out}");
    for decoy in ["annex", "glaze_icing", "knead", "whisk", "scrub"] {
        assert!(!out.contains(decoy), "{decoy}\n{out}");
    }
    assert!(!out.contains("No topic or Celery queue is named"), "{out}");
}

#[tokio::test]
async fn the_rows_say_which_task_and_are_heuristic_with_a_note() {
    let (_tmp, root) = workspace(&[]);
    let state = state_for(&root);
    let out = text(&state, "analyze_impact", json!({"target": "frosting"})).await;
    for row in rows(&out, "producer")
        .into_iter()
        .chain(rows(&out, "consumer"))
    {
        assert!(row.contains("| heuristic |"), "{row}\n{out}");
        assert!(row.contains("`task "), "{row}\n{out}");
    }
    assert!(
        rows(&out, "producer")
            .iter()
            .any(|p| p.contains("`task glaze`")),
        "{out}"
    );
    assert!(out.contains("literal `task_routes` pattern"), "{out}");
    assert!(
        out.contains("a task with both is listed under both queues"),
        "{out}"
    );
}

#[tokio::test]
async fn the_first_matching_glob_wins_and_a_prefix_of_the_name_is_no_match() {
    let (_tmp, root) = workspace(&[]);
    let state = state_for(&root);
    // `bakery.tasks.*` before `bakery.*`: scrub and glaze_icing; the exact key took glaze.
    let baking = text(&state, "analyze_impact", json!({"target": "baking"})).await;
    assert_eq!(
        consumer_files(&baking),
        ["glaze_icing@bakery/tasks.py", "scrub@bakery/tasks.py"],
        "{baking}"
    );
    let producers = rows(&baking, "producer");
    assert_eq!(producers.len(), 1, "{baking}");
    assert!(producers[0].contains("`bakery/views.py:15`"), "{baking}");
    // `bakery.*` last: only what no earlier key took (whisk, and reheat, which the settings dict names too
    // although its own file routes it to `oldq`), not mybakery.pastry.knead.
    let late = text(&state, "analyze_impact", json!({"target": "late"})).await;
    assert_eq!(
        consumer_files(&late),
        ["reheat@bakery/legacy.py", "whisk@bakery/cakes.py"],
        "{late}"
    );
    assert_eq!(rows(&late, "producer").len(), 1, "{late}");
    assert!(!late.contains("knead"), "{late}");
}

#[tokio::test]
async fn a_conf_attribute_assignment_is_read() {
    let (_tmp, root) = workspace(&[]);
    let state = state_for(&root);
    let out = text(&state, "analyze_impact", json!({"target": "oldq"})).await;
    assert_eq!(consumer_files(&out), ["reheat@bakery/legacy.py"], "{out}");
}

#[tokio::test]
async fn a_regex_key_a_value_without_queue_a_wrong_name_and_a_non_literal_route_nothing() {
    let (_tmp, root) = workspace(&[]);
    let state = state_for(&root);
    for queue in ["sugar", "plain", "decoyq", "dynq"] {
        for tool in ["analyze_impact", "trace_flow"] {
            let out = text(&state, tool, json!({"target": queue})).await;
            assert!(!out.contains("Celery queue `"), "{queue} {tool}\n{out}");
            assert!(!out.contains("`task "), "{queue} {tool}\n{out}");
            assert!(rows(&out, "consumer").is_empty(), "{queue} {tool}\n{out}");
            assert!(rows(&out, "producer").is_empty(), "{queue} {tool}\n{out}");
        }
    }
}

#[tokio::test]
async fn a_reverse_trace_of_the_queue_starts_at_its_sends() {
    let (_tmp, root) = workspace(&[]);
    let state = state_for(&root);
    let out = text(
        &state,
        "trace_flow",
        json!({"target": "frosting", "direction": "reverse"}),
    )
    .await;
    assert!(out.contains("glaze (queue frosting)"), "{out}");
    assert!(out.contains("fold_dough (queue frosting)"), "{out}");
    assert!(
        out.contains("views.py:6") && out.contains("views.py:9"),
        "{out}"
    );
    assert!(!out.contains("views.py:12"), "{out}");
}

#[tokio::test]
async fn a_task_query_does_not_mention_the_route() {
    let (_tmp, root) = workspace(&[]);
    let state = state_for(&root);
    for tool in ["analyze_impact", "trace_flow"] {
        let out = text(&state, tool, json!({"target": "glaze"})).await;
        assert!(!out.contains("frosting"), "{tool}\n{out}");
        assert!(!out.contains("queue"), "{tool}\n{out}");
    }
}

#[tokio::test]
async fn a_credential_shaped_queue_is_no_route_and_reaches_no_answer() {
    let canary = ["amqp://svc", ":pw9@broker"].concat();
    let vault =
        format!("CELERY_ROUTES = {{\"bakery.tasks.scrub\": {{\"queue\": \"{canary}\"}}}}\n");
    let (_tmp, root) = workspace(&[("bakery/vault.py", vault.as_str())]);
    let state = state_for(&root);
    let snap = state.snapshot();
    let graph = format!(
        "{:?}\n{:?}",
        snap.contract_graph.all_nodes().collect::<Vec<_>>(),
        snap.contract_graph.all_edges()
    );
    drop(snap);
    let mut everything = graph;
    for target in ["svc", "broker", "baking", "scrub"] {
        for tool in ["analyze_impact", "trace_flow"] {
            everything += &text(&state, tool, json!({"target": target})).await;
        }
    }
    everything += &text(&state, "visualize_mesh", json!({})).await;
    assert!(!everything.contains("pw9"), "{everything}");
    // The ordinary route of the other file is unaffected.
    let out = text(&state, "analyze_impact", json!({"target": "baking"})).await;
    assert_eq!(rows(&out, "consumer").len(), 2, "{out}");
}

#[tokio::test]
async fn an_empty_or_blank_target_is_refused_not_answered_with_every_topic() {
    let (_tmp, root) = workspace(&[]);
    let state = state_for(&root);
    for target in ["", "   "] {
        for tool in ["analyze_impact", "trace_flow"] {
            let out = text(&state, tool, json!({"target": target})).await;
            assert!(out.contains("`target` must not be empty"), "{tool}\n{out}");
            assert!(!out.contains("No topic or Celery queue"), "{tool}\n{out}");
        }
    }
}
