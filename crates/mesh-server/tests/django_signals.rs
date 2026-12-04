#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! 9.0 T104d through the whole stack: a Django signal handler is named by `analyze_impact` as the
//! function the `connect` call registers, never the function that registers it. Invented names.

mod common;

use mesh_core::{AppState, AuditLogger, BackgroundRescanEngine, Config};
use mesh_server::tools::ToolRegistry;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Arc;

const SIGNALS: &str = "from django.dispatch import Signal

seedling_moved = Signal()
tray_washed = Signal()
";

const HANDLERS: &str = "from celery import shared_task

@shared_task
def label_ready():
    pass

def tag_bed(sender, **kw):
    label_ready.delay()
";

const APPS: &str = "from celery import shared_task
from django.apps import AppConfig

@shared_task
def warm_up():
    pass

class NurseryConfig(AppConfig):
    def ready(self):
        from nursery.handlers import tag_bed
        from nursery.signals import seedling_moved, tray_washed
        warm_up.delay()
        seedling_moved.connect(tag_bed)
        tray_washed.connect(unknown_fn)

@shared_task
def boot():
    NurseryConfig().ready()
";

const MOVES: &str = "from django.utils import timezone
from nursery.signals import seedling_moved

def move_bed(b):
    seedling_moved.send(sender=b.__class__, bed=b)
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

fn workspace() -> (tempfile::TempDir, std::path::PathBuf) {
    let tmp = tempfile::tempdir().unwrap();
    let root = dunce::canonicalize(tmp.path()).unwrap();
    std::fs::create_dir_all(root.join("nursery")).unwrap();
    for (name, body) in [
        ("signals.py", SIGNALS),
        ("handlers.py", HANDLERS),
        ("apps.py", APPS),
        ("moves.py", MOVES),
    ] {
        std::fs::write(root.join("nursery").join(name), body).unwrap();
    }
    (tmp, root)
}

#[tokio::test]
async fn analyze_impact_names_the_connected_handler_not_the_registering_function() {
    let (_tmp, root) = workspace();
    let state = state_for(&root);
    let out = text(
        &state,
        "analyze_impact",
        json!({"target": "seedling_moved"}),
    )
    .await;
    let consumers: Vec<&str> = out.lines().filter(|l| l.contains("| consumer |")).collect();
    assert_eq!(consumers.len(), 1, "{out}");
    assert!(consumers[0].contains("`nursery/apps.py:13`"), "{out}");
    assert!(consumers[0].ends_with("| `tag_bed` |"), "{out}");
    assert!(!out.contains("NurseryConfig.ready"), "{out}");
    // The send names the function that sends.
    let producers: Vec<&str> = out.lines().filter(|l| l.contains("| producer |")).collect();
    assert_eq!(producers.len(), 1, "{out}");
    assert!(producers[0].contains("`nursery/moves.py:5`"), "{out}");
    assert!(producers[0].ends_with("| `move_bed` |"), "{out}");
}

#[tokio::test]
async fn an_unresolved_handler_names_no_function() {
    let (_tmp, root) = workspace();
    let state = state_for(&root);
    let out = text(&state, "analyze_impact", json!({"target": "tray_washed"})).await;
    let consumers: Vec<&str> = out.lines().filter(|l| l.contains("| consumer |")).collect();
    assert_eq!(consumers.len(), 1, "{out}");
    assert!(consumers[0].contains("`nursery/apps.py:14`"), "{out}");
    assert!(consumers[0].ends_with("| — |"), "{out}");
    assert!(
        !out.contains("`ready`") && !out.contains("NurseryConfig"),
        "{out}"
    );
}
