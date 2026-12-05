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

app.conf.task_routes = {\"legacy.jobs.*\": {\"queue\": \"oldq\"}}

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
    \"bakery.*\": {\"queue\": \"afterglow\"},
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
    for (name, body) in [
        ("bakery/celery.py", CELERY),
        ("bakery/tasks.py", TASKS),
        ("bakery/pastry.py", PASTRY),
        ("bakery/cakes.py", CAKES),
        ("legacy/jobs.py", LEGACY),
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
        std::fs::create_dir_all(root.join(name).parent().unwrap()).unwrap();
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
    assert!(
        out.contains("A literal `task_routes` dict names this queue"),
        "{out}"
    );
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
    // `bakery.*` last: only what no earlier key took (whisk), not mybakery.pastry.knead (another
    // package) nor reheat (`legacy/` is another top-level directory than the settings file's).
    let late = text(&state, "analyze_impact", json!({"target": "afterglow"})).await;
    assert_eq!(consumer_files(&late), ["whisk@bakery/cakes.py"], "{late}");
    assert_eq!(rows(&late, "producer").len(), 1, "{late}");
    assert!(
        !late.contains("knead") && !late.contains("reheat"),
        "{late}"
    );
}

#[tokio::test]
async fn a_conf_attribute_assignment_is_read() {
    let (_tmp, root) = workspace(&[]);
    let state = state_for(&root);
    let out = text(&state, "analyze_impact", json!({"target": "oldq"})).await;
    assert_eq!(consumer_files(&out), ["reheat@legacy/jobs.py"], "{out}");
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
    assert!(out.contains("glaze (queue frosting, task_routes)"), "{out}");
    assert!(
        out.contains("fold_dough (queue frosting, task_routes)"),
        "{out}"
    );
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
async fn a_target_that_names_nothing_is_refused_with_invalid_params() {
    let (_tmp, root) = workspace(&[]);
    let state = state_for(&root);
    // Blank, and quotes or backticks around nothing (the registry strips them to the empty key).
    let targets = ["", "   ", "''", "``", "\"\"", " '' "];
    for target in targets {
        for tool in ["analyze_impact", "trace_flow"] {
            let v = ToolRegistry::call_tool(tool, json!({"target": target}), state.clone())
                .await
                .unwrap();
            assert_eq!(v["isError"], json!(true), "{tool} {target:?}: {v}");
            let text = v["content"][0]["text"].as_str().unwrap_or_default();
            assert!(text.contains("`target` must not be empty"), "{text}");
        }
    }
    // Each refusal is audited as `invalid_params` -32602 (the MCP error code of the call).
    let dest = tempfile::NamedTempFile::new().unwrap();
    state.audit.export_to_jsonl(dest.path()).unwrap();
    let details: Vec<mesh_core::ErrorDetail> = std::fs::read_to_string(dest.path())
        .unwrap()
        .lines()
        .map(|line| {
            let v: Value = serde_json::from_str(line).unwrap();
            mesh_core::ErrorDetail::from_stored(v["error_detail"].as_str().unwrap_or("")).unwrap()
        })
        .collect();
    assert_eq!(details.len(), targets.len() * 2, "{details:?}");
    for d in details {
        assert_eq!(
            (d.class.as_str(), d.code),
            ("invalid_params", -32602),
            "{d:?}"
        );
    }
}

#[tokio::test]
async fn a_kafka_topic_a_task_consumes_is_no_name_of_the_task() {
    let settings = "CELERY_TASK_ROUTES = {\"orders.*\": {\"queue\": \"ordq\"}}\n";
    let tasks = "from celery import Celery
from kafka import KafkaConsumer

app = Celery(\"o\")

@app.task
def drain():
    consumer = KafkaConsumer(group_id=\"g\")
    consumer.subscribe([\"orders.created\"])

@app.task(name=\"orders.billing.charge\")
def charge():
    pass
";
    let publisher = "from kafka import KafkaProducer

def publish():
    KafkaProducer().send(\"orders.created\", b\"x\")
";
    // An app another file defines: the task waits for it, and its declared name is kept too.
    let more = "from ordersapp.tasks import app

@app.task(name=\"orders.billing.refund\")
def refund():
    pass
";
    let (_tmp, root) = workspace(&[
        ("ordersapp/more.py", more),
        ("ordersapp/settings.py", settings),
        ("ordersapp/tasks.py", tasks),
        ("ordersapp/pub.py", publisher),
    ]);
    let state = state_for(&root);
    let out = text(&state, "analyze_impact", json!({"target": "ordq"})).await;
    // Only the task its own `name=` declares; no Kafka row (brokers never join).
    assert_eq!(
        consumer_files(&out),
        ["charge@ordersapp/tasks.py", "refund@ordersapp/more.py"],
        "{out}"
    );
    assert!(rows(&out, "producer").is_empty(), "{out}");
    assert!(
        !out.contains("orders.created") && !out.contains("drain"),
        "{out}"
    );
    // The topic itself is untouched by the queue.
    let topic = text(
        &state,
        "analyze_impact",
        json!({"target": "orders.created"}),
    )
    .await;
    assert!(
        !topic.contains("ordq") && !topic.contains("`task "),
        "{topic}"
    );
}

#[tokio::test]
async fn a_settings_file_routes_only_its_own_top_level_directory() {
    let app = |name: &str| {
        format!(
            "from celery import Celery

app = Celery(\"{name}\")

@app.task
def charge_{name}():
    pass
"
        )
    };
    let views = |name: &str| {
        format!(
            "from {name}.billing.tasks import charge_{name}

def go():
    charge_{name}.delay()
"
        )
    };
    let routes = |queue: &str| {
        format!("CELERY_TASK_ROUTES = {{\"billing.tasks.*\": {{\"queue\": \"{queue}\"}}}}\n")
    };
    let (shop_app, crm_app) = (app("shop"), app("crm"));
    let (shop_views, crm_views) = (views("shop"), views("crm"));
    let (shop_routes, crm_routes) = (routes("shop_billing"), routes("crm_billing"));
    let (_tmp, root) = workspace(&[
        ("shop/proj/settings.py", shop_routes.as_str()),
        ("shop/billing/tasks.py", shop_app.as_str()),
        ("shop/billing/views.py", shop_views.as_str()),
        ("crm/proj/settings.py", crm_routes.as_str()),
        ("crm/billing/tasks.py", crm_app.as_str()),
        ("crm/billing/views.py", crm_views.as_str()),
    ]);
    let state = state_for(&root);
    for (queue, app) in [("shop_billing", "shop"), ("crm_billing", "crm")] {
        let out = text(&state, "analyze_impact", json!({"target": queue})).await;
        assert_eq!(
            consumer_files(&out),
            [format!("charge_{app}@{app}/billing/tasks.py")],
            "{out}"
        );
        let producers = rows(&out, "producer");
        assert_eq!(producers.len(), 1, "{out}");
        assert!(
            producers[0].contains(&format!("`{app}/billing/views.py:")),
            "{out}"
        );
    }
}

#[tokio::test]
async fn the_module_name_is_built_below_the_root_never_from_the_checkout_path() {
    let (_tmp, root) = workspace(&[]);
    let dir = root.file_name().unwrap().to_string_lossy().to_lowercase();
    // The checkout's own directory name, written as the first module segment: no task is named so.
    let settings =
        format!("CELERY_TASK_ROUTES = {{\"{dir}.abs.tasks.*\": {{\"queue\": \"glaze_ic\"}}}}\n");
    let tasks = "from celery import shared_task

@shared_task
def carry():
    pass
";
    std::fs::create_dir_all(root.join("abs")).unwrap();
    std::fs::write(root.join("abs/settings.py"), settings).unwrap();
    std::fs::write(root.join("abs/tasks.py"), tasks).unwrap();
    let state = state_for(&root);
    let out = text(&state, "analyze_impact", json!({"target": "glaze_ic"})).await;
    assert!(rows(&out, "consumer").is_empty(), "{out}");
    // A queue a `task_routes` entry names is a known queue: no substring note, an empty answer.
    assert!(!out.contains("No topic or Celery queue is named"), "{out}");
    assert!(out.contains("Celery queue `glaze_ic`"), "{out}");
}

#[tokio::test]
async fn settings_beside_the_apps_route_them_when_no_settings_file_shares_their_directory() {
    let task = |name: &str| {
        format!(
            "from celery import shared_task

@shared_task
def {name}():
    pass
"
        )
    };
    let routes = |pattern: &str, queue: &str| {
        format!("CELERY_TASK_ROUTES = {{\"{pattern}\": {{\"queue\": \"{queue}\"}}}}\n")
    };
    let send = |module: &str, name: &str| {
        format!(
            "from {module} import {name}

def go():
    {name}.delay()
"
        )
    };
    let (vote, sync_user, ping) = (task("vote"), task("sync_user"), task("ping"));
    let (r_poll, r_user, r_root) = (
        routes("polls.tasks.*", "pollq"),
        routes("myapp.users.tasks.*", "userq"),
        routes("tasks.ping", "rootq"),
    );
    let (s_poll, s_user, s_root) = (
        send("polls.tasks", "vote"),
        send("myapp.users.tasks", "sync_user"),
        send("tasks", "ping"),
    );
    let (_tmp, root) = workspace(&[
        // django-admin startproject: settings and apps are siblings under the root.
        ("mysite/settings.py", r_poll.as_str()),
        ("polls/tasks.py", vote.as_str()),
        ("polls/views.py", s_poll.as_str()),
        // cookiecutter-django: `config/settings/base.py` beside `myapp/users/tasks.py`.
        ("config/settings/base.py", r_user.as_str()),
        ("myapp/users/tasks.py", sync_user.as_str()),
        ("myapp/users/views.py", s_user.as_str()),
        // A task at the top level of the root, settings in a directory.
        ("confdir/settings.py", r_root.as_str()),
        ("tasks.py", ping.as_str()),
        ("caller.py", s_root.as_str()),
    ]);
    let state = state_for(&root);
    for (queue, task, file, view) in [
        ("pollq", "vote", "polls/tasks.py", "polls/views.py"),
        (
            "userq",
            "sync_user",
            "myapp/users/tasks.py",
            "myapp/users/views.py",
        ),
        ("rootq", "ping", "tasks.py", "caller.py"),
    ] {
        let out = text(&state, "analyze_impact", json!({"target": queue})).await;
        assert_eq!(consumer_files(&out), [format!("{task}@{file}")], "{out}");
        let producers = rows(&out, "producer");
        assert_eq!(producers.len(), 1, "{out}");
        assert!(producers[0].contains(&format!("`{view}:")), "{out}");
    }
    // A task of `bakery/` (which has settings of its own) is not routed by the other settings.
    let out = text(&state, "analyze_impact", json!({"target": "frosting"})).await;
    assert_eq!(
        consumer_files(&out),
        ["fold_dough@bakery/pastry.py", "glaze@bakery/tasks.py"],
        "{out}"
    );
}

#[tokio::test]
async fn a_queue_only_task_routes_names_says_so_when_no_task_matches() {
    let settings = "CELERY_TASK_ROUTES = {\"nothing.here.*\": {\"queue\": \"glaze_ic\"}}\n";
    let (_tmp, root) = workspace(&[("confdir/settings.py", settings)]);
    let state = state_for(&root);
    for tool in ["analyze_impact", "trace_flow"] {
        let out = text(&state, tool, json!({"target": "glaze_ic"})).await;
        assert!(
            !out.contains("No topic or Celery queue is named"),
            "{tool}\n{out}"
        );
    }
    let out = text(&state, "analyze_impact", json!({"target": "glaze_ic"})).await;
    assert!(rows(&out, "consumer").is_empty(), "{out}");
    assert!(out.contains("an empty list here is not proof"), "{out}");
    assert!(
        out.contains("relative to each ancestor directory of the settings file"),
        "{out}"
    );
}

#[tokio::test]
async fn a_key_names_a_task_by_its_path_below_the_settings_ancestors_in_either_order() {
    let task = |name: &str| {
        format!(
            "from celery import shared_task

@shared_task
def {name}():
    pass
"
        )
    };
    let (vote, ship, rootjob) = (task("vote"), task("ship"), task("rootjob"));
    // `tasks.*` is no suffix of `polls/tasks.py` or `shop2/tasks.py`: only the root's own
    // `tasks.py` is `tasks.rootjob`, whichever key comes first; `tasks.ship` is no `shop2/tasks.py`.
    for settings in [
        "CELERY_TASK_ROUTES = {
    \"polls.tasks.*\": {\"queue\": \"pollq\"},
    \"tasks.*\": {\"queue\": \"topq\"},
    \"tasks.ship\": {\"queue\": \"shipq\"},
}
",
        "CELERY_TASK_ROUTES = {
    \"tasks.*\": {\"queue\": \"topq\"},
    \"tasks.ship\": {\"queue\": \"shipq\"},
    \"polls.tasks.*\": {\"queue\": \"pollq\"},
}
",
    ] {
        let (_tmp, root) = workspace(&[
            ("mysite/settings.py", settings),
            ("polls/tasks.py", vote.as_str()),
            ("shop2/tasks.py", ship.as_str()),
            ("tasks.py", rootjob.as_str()),
        ]);
        let state = state_for(&root);
        for (queue, want) in [
            ("pollq", vec!["vote@polls/tasks.py"]),
            ("topq", vec!["rootjob@tasks.py"]),
            ("shipq", vec![]),
        ] {
            let out = text(&state, "analyze_impact", json!({"target": queue})).await;
            assert_eq!(consumer_files(&out), want, "{queue}\n{settings}\n{out}");
        }
    }
}

#[tokio::test]
async fn a_service_below_the_root_and_a_src_layout_are_named_from_the_settings_ancestors() {
    let task = |name: &str| {
        format!(
            "from celery import shared_task

@shared_task
def {name}():
    pass
"
        )
    };
    let routes = |pattern: &str, queue: &str| {
        format!("CELERY_TASK_ROUTES = {{\"{pattern}\": {{\"queue\": \"{queue}\"}}}}\n")
    };
    let (mono, src, near) = (task("invoice"), task("render"), task("tick"));
    let (r_mono, r_src) = (
        routes("billing.tasks.*", "monoq"),
        "CELERY_TASK_ROUTES = {\"app.tasks.*\": {\"queue\": \"srcq\"}, \"jobs.*\": {\"queue\": \"nearq\"}}\n"
            .to_string(),
    );
    let (_tmp, root) = workspace(&[
        ("services/shop/proj/settings.py", r_mono.as_str()),
        ("services/shop/billing/tasks.py", mono.as_str()),
        ("src/proj/settings.py", r_src.as_str()),
        ("src/app/tasks.py", src.as_str()),
        // Beside the settings file: named from the settings file's own directory.
        ("src/proj/jobs.py", near.as_str()),
    ]);
    let state = state_for(&root);
    for (queue, want) in [
        ("monoq", "invoice@services/shop/billing/tasks.py"),
        ("srcq", "render@src/app/tasks.py"),
        ("nearq", "tick@src/proj/jobs.py"),
    ] {
        let out = text(&state, "analyze_impact", json!({"target": queue})).await;
        assert_eq!(consumer_files(&out), [want], "{queue}\n{out}");
    }
}
