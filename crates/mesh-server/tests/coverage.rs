#![allow(clippy::unwrap_used, clippy::expect_used)]

//! `mesh-mcp coverage` end to end: a workspace with three publish calls of which a declared
//! pattern binds two, run out-of-process with an isolated `HOME`.

use serde_json::Value;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

fn mesh_mcp_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_mesh-mcp"))
}

/// Publishes at lines 5, 10 and 15 (more than 3 lines apart); the pattern binds a literal
/// `topic:` only, so line 15 (a variable) stays unbound. The comment and the string are decoys.
const ORDERS_TS: &str = "import { bus } from './bus';
// bus.publish(
export function run(name: string) {
  const note = \"bus.emit(\";
  bus.publish({ topic: 'orders.created' });


  const pad = 1;
  const pad2 = 2;
  bus.publish({ topic: 'orders.paid' });


  const pad3 = 3;
  const pad4 = 4;
  bus.publish(name);
}
";

const CONFIG: &str = "[workspace]
name = \"coverage-test\"
version = \"0\"
roots = [\".\"]

[engines.contracts]
enabled = true

[[engines.contracts.patterns]]
name = \"literal-topic\"
kind = \"topic_producer\"
confidence = \"exact\"
file_pattern = \"*.ts\"
regex = \"topic:\\\\s*'([^']+)'\"
target_group = 1
";

fn workspace(extra_config: &str) -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::write(dir.path().join("orders.ts"), ORDERS_TS).expect("write source");
    let config = dir.path().join("mesh-mcp.toml");
    std::fs::write(&config, format!("{CONFIG}{extra_config}")).expect("write config");
    (dir, config)
}

fn run(home: &Path, config: &Path, args: &[&str]) -> Output {
    Command::new(mesh_mcp_bin())
        .arg("coverage")
        .args(args)
        .arg("--config")
        .arg(config)
        .env("HOME", home)
        .env("USERPROFILE", home)
        .env("MESH_AUDIT_DB", home.join("audit.db"))
        .output()
        .expect("run coverage")
}

#[test]
fn two_of_three_bound_is_66_7_percent_exit_2_and_the_third_is_listed() {
    let (dir, config) = workspace("");
    let home = tempfile::tempdir().expect("home");
    let out = run(home.path(), &config, &[]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(2), "{stderr}");
    assert!(stderr.contains("coverage 66.7 %"), "{stderr}");
    assert!(
        stderr.contains("bound     2 (2 exact, 0 heuristic)"),
        "{stderr}"
    );
    assert!(
        stderr.contains("orders.ts:15  bus.publish(name);"),
        "{stderr}"
    );
    assert!(
        stderr.contains("below 0.90: answers about events in this workspace are partial"),
        "{stderr}"
    );
    // The two bound lines and the decoys are not listed as unbound.
    assert!(!stderr.contains("orders.ts:5 "), "{stderr}");
    assert!(!stderr.contains("orders.ts:2 "), "{stderr}");
    assert!(!stderr.contains("orders.ts:4 "), "{stderr}");
    drop(dir);
}

#[test]
fn json_report_has_the_numbers_and_stdout_only_the_json() {
    let (_dir, config) = workspace("");
    let home = tempfile::tempdir().expect("home");
    let out = run(home.path(), &config, &["--json"]);
    assert_eq!(out.status.code(), Some(2));
    let report: Value = serde_json::from_slice(&out.stdout).expect("stdout is the json");
    assert_eq!(report["candidates"], 3);
    assert_eq!(report["bound"], 2);
    assert_eq!(report["status"], "below_min");
    assert_eq!(report["raw_candidates"], 3);
    assert_eq!(report["bound_exact"], 2);
    assert_eq!(report["unbound_total"], 1);
    assert_eq!(report["unbound"][0]["path"], "orders.ts");
    assert_eq!(report["unbound"][0]["line"], 15);
}

#[test]
fn an_ignore_entry_leaves_the_denominator_and_is_printed_with_its_reason() {
    let (_dir, config) = workspace(
        "\n[[coverage.ignore]]\npath = \"orders.ts\"\nline = 15\nreason = \"test double, not a message\"\n",
    );
    let home = tempfile::tempdir().expect("home");
    let out = run(home.path(), &config, &[]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(0), "{stderr}");
    assert!(stderr.contains("coverage 100.0 %"), "{stderr}");
    assert!(
        stderr.contains("orders.ts:15  reason: test double, not a message"),
        "{stderr}"
    );
}

#[test]
fn min_below_the_coverage_exits_zero() {
    let (_dir, config) = workspace("");
    let home = tempfile::tempdir().expect("home");
    let out = run(home.path(), &config, &["--min", "0.5"]);
    assert_eq!(out.status.code(), Some(0));
}

#[test]
fn agent_guide_ends_with_the_event_extraction_section() {
    let out = Command::new(mesh_mcp_bin())
        .arg("agent-guide")
        .output()
        .expect("run agent-guide");
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(text.contains("## Configure event extraction"));
    assert!(text.contains("mesh-mcp coverage"));
}

/// `init` writes `.agents/mesh-mcp.toml` with `workspace_root = ".."` and roots beside it:
/// paths print relative to the workspace root, and the ignore entry is read in that form.
fn agents_layout(extra_config: &str) -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::create_dir_all(dir.path().join(".agents")).expect("mkdir");
    std::fs::create_dir_all(dir.path().join("svc")).expect("mkdir");
    std::fs::write(dir.path().join("svc/orders.ts"), ORDERS_TS).expect("write source");
    // A generated file (counted, not scanned) and a BOM file (must not panic the run).
    std::fs::write(dir.path().join("svc/types.d.ts"), "bus.publish(x);\n").expect("write");
    std::fs::write(
        dir.path().join("svc/bom.ts"),
        "\u{feff}sock.on(\"x\", f);\n",
    )
    .expect("write");
    let config = dir.path().join(".agents/mesh-mcp.toml");
    let text = CONFIG.replace(
        "roots = [\".\"]",
        "workspace_root = \"..\"\nroots = [\"../svc\"]",
    );
    std::fs::write(&config, format!("{text}{extra_config}")).expect("write config");
    (dir, config)
}

#[test]
fn the_agents_layout_prints_paths_relative_to_the_workspace_root() {
    let (_dir, config) = agents_layout("");
    let home = tempfile::tempdir().expect("home");
    let out = run(home.path(), &config, &[]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("svc/orders.ts:15  bus.publish(name);"),
        "{stderr}"
    );
    assert!(stderr.contains("svc/bom.ts:1"), "{stderr}");
    assert!(stderr.contains("1 generated files"), "{stderr}");
    assert!(!stderr.contains(home.path().to_str().unwrap()), "{stderr}");
    assert!(!stderr.contains("/private/"), "{stderr}");
    assert!(!stderr.contains("panicked"), "{stderr}");
}

#[test]
fn an_ignore_entry_in_the_agents_layout_uses_the_printed_path() {
    let (_dir, config) = agents_layout(
        "\n[[coverage.ignore]]\npath = \"svc/orders.ts\"\nline = 15\ntext = \"bus.publish(name);\"\nreason = \"r1\"\n\n[[coverage.ignore]]\npath = \"svc/bom.ts\"\nline = 1\ntext = \"a different line\"\nreason = \"r2\"\n",
    );
    let home = tempfile::tempdir().expect("home");
    let out = run(home.path(), &config, &[]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("svc/orders.ts:15  reason: r1\n"),
        "{stderr}"
    );
    // The BOM entry names another text: stale, the call is still counted (and still unbound).
    assert!(
        stderr.contains("svc/bom.ts:1  reason: r2  [stale, still counted"),
        "{stderr}"
    );
    assert!(
        stderr.contains("coverage 66.7 % (raw 50.0 % before 1 ignored of 4)"),
        "{stderr}"
    );
}

#[test]
fn no_candidate_exits_3_and_says_nothing_was_measured() {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::write(dir.path().join("notes.md"), "no code here\n").expect("write");
    let config = dir.path().join("mesh-mcp.toml");
    std::fs::write(&config, CONFIG).expect("write config");
    let home = tempfile::tempdir().expect("home");
    let out = run(home.path(), &config, &[]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(3), "{stderr}");
    assert!(
        stderr.contains(
            "nothing measured: 0 candidates in the scanned roots; check `roots` in mesh-mcp.toml"
        ),
        "{stderr}"
    );
}

#[test]
fn four_consecutive_publishes_with_one_bound_site_are_one_of_four() {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::write(
        dir.path().join("x.ts"),
        "export function run(a: string, b: string, c: string) {\n  bus.publish({ topic: 'orders.created' });\n  bus.publish(a);\n  bus.publish(b);\n  bus.publish(c);\n}\n",
    )
    .expect("write");
    let config = dir.path().join("mesh-mcp.toml");
    std::fs::write(&config, CONFIG).expect("write config");
    let home = tempfile::tempdir().expect("home");
    let out = run(home.path(), &config, &["--json"]);
    let report: Value = serde_json::from_slice(&out.stdout).expect("json");
    assert_eq!(report["candidates"], 4);
    assert_eq!(report["bound"], 1);
    assert_eq!(report["status"], "below_min");
    assert_eq!(out.status.code(), Some(2));
}

/// A codebase with its own event API: `emitDomain(` has no receiver and no message verb in its
/// name, so the built-in table does not see it.
fn own_api_workspace(extra_config: &str) -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::write(
        dir.path().join("domain.ts"),
        "export function run() {\n  emitDomain('x.created', { id: 1 });\n\n\n\n  emitDomain('x.paid', { id: 2 });\n  // emitDomain('x.commented', {});\n}\n",
    )
    .expect("write source");
    let config = dir.path().join("mesh-mcp.toml");
    std::fs::write(&config, format!("{CONFIG}{extra_config}")).expect("write config");
    (dir, config)
}

#[test]
fn a_declared_candidate_row_adds_the_codebases_own_api_and_is_listed_with_its_count() {
    let home = tempfile::tempdir().expect("home");
    let (_dir, config) = own_api_workspace("");
    let out = run(home.path(), &config, &["--json"]);
    let report: Value = serde_json::from_slice(&out.stdout).expect("json");
    assert_eq!(report["raw_candidates"], 0);
    assert_eq!(out.status.code(), Some(3));

    let (_dir, config) = own_api_workspace(
        "\n[[coverage.candidates]]\nregex = 'emitDomain\\s*\\('\nfile_pattern = \"*.{ts,tsx}\"\nreason = \"in-house domain event API\"\n",
    );
    let out = run(home.path(), &config, &["--json"]);
    let report: Value = serde_json::from_slice(&out.stdout).expect("json");
    assert_eq!(report["raw_candidates"], 2);
    assert_eq!(report["declared_candidates"][0]["added"], 2);
    assert_eq!(report["pattern_warnings"].as_array().map(Vec::len), Some(0));
    let out = run(home.path(), &config, &[]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("+2 candidates (0 bound)  reason: in-house domain event API"),
        "{stderr}"
    );
    assert!(
        stderr.contains("domain.ts:2  emitDomain('x.created'"),
        "{stderr}"
    );
}

#[test]
fn an_ignore_rule_prints_its_count_and_above_30_percent_the_loud_line_comes_first() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut src = String::new();
    for i in 0..5 {
        let receiver = if i < 3 { "audit" } else { "bus" };
        src.push_str(&format!("{receiver}.publish(m{i});\n\n\n\n\n"));
    }
    std::fs::write(dir.path().join("x.ts"), src).expect("write");
    let config = dir.path().join("mesh-mcp.toml");
    std::fs::write(
        &config,
        format!("{CONFIG}\n[[coverage.ignore_rule]]\nregex = '^audit\\.'\nfile_pattern = \"x.ts\"\nreason = \"audit log, not a message\"\n"),
    )
    .expect("write config");
    let home = tempfile::tempdir().expect("home");
    let out = run(home.path(), &config, &[]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("3 removed by rule: audit log, not a message"),
        "{stderr}"
    );
    assert!(
        stderr.contains("WARNING: 3 of 5 candidates ignored: the number below rests on them; raw coverage 0.0 %"),
        "{stderr}"
    );
    let warning = stderr.find("WARNING").expect("warning");
    assert!(warning < stderr.find("TOTAL").expect("total"), "{stderr}");
    let out = run(home.path(), &config, &["--json"]);
    let report: Value = serde_json::from_slice(&out.stdout).expect("json");
    assert_eq!(report["ignore_rules"][0]["removed"], 3);
    assert_eq!(report["raw_coverage"], 0.0);
    assert_eq!(report["roots"][0]["raw_candidates"], 5);
    assert_eq!(report["roots"][0]["ignored"], 3);
}

#[test]
fn a_brace_list_selects_both_extensions_and_a_pattern_matching_no_file_is_warned() {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::write(dir.path().join("a.ts"), "emitDomain('a');\n").expect("write");
    std::fs::write(dir.path().join("b.tsx"), "emitDomain('b');\n").expect("write");
    let config = dir.path().join("mesh-mcp.toml");
    std::fs::write(
        &config,
        format!("{CONFIG}\n[[coverage.candidates]]\nregex = 'emitDomain\\('\nfile_pattern = \"*.{{ts,tsx}}\"\nreason = \"r\"\n\n[[coverage.candidates]]\nregex = 'emitDomain\\('\nfile_pattern = \"*.{{go,rs}}\"\nreason = \"r\"\n"),
    )
    .expect("write config");
    let home = tempfile::tempdir().expect("home");
    let out = run(home.path(), &config, &["--json"]);
    let report: Value = serde_json::from_slice(&out.stdout).expect("json");
    assert_eq!(report["raw_candidates"], 2);
    assert_eq!(report["declared_candidates"][0]["added"], 2);
    assert_eq!(report["declared_candidates"][1]["added"], 0);
    let warnings = report["pattern_warnings"].as_array().expect("warnings");
    assert_eq!(warnings.len(), 1);
    assert_eq!(
        warnings[0],
        "[[coverage.candidates]] `emitDomain\\(`: file_pattern `*.{go,rs}` matches no indexed file"
    );
}

#[test]
fn lifecycle_noise_is_dropped_counted_and_said_and_the_exclude_list_is_checked() {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::write(
        dir.path().join("w.ts"),
        "export function wire(stream: S, consumer: C) {\n  stream.on('data', f);\n\n\n\n  worker.on('completed', f);\n\n\n\n  consumer.on('data', g);\n}\n",
    )
    .expect("write");
    let config = dir.path().join("mesh-mcp.toml");
    std::fs::write(&config, CONFIG).expect("write config");
    let home = tempfile::tempdir().expect("home");
    let out = run(home.path(), &config, &["--json"]);
    let report: Value = serde_json::from_slice(&out.stdout).expect("json");
    // `consumer.on('data', ...)` stays; the stream and worker lifecycle lines are dropped.
    assert_eq!(report["raw_candidates"], 1);
    assert_eq!(report["noise_dropped"], 2);
    assert_eq!(report["roots"][0]["noise_dropped"], 2);
    assert_eq!(report["ignores_dominate"], false);
    let out = run(home.path(), &config, &[]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("2 dropped as noise (stream/process/worker lifecycle, rxjs)."),
        "{stderr}"
    );
    // An explicit exclude list that drops the secret defaults is warned about, naming them.
    let text = std::fs::read_to_string(&config).expect("read");
    std::fs::write(
        &config,
        text.replacen(
            "roots = [\".\"]",
            "roots = [\".\"]\nexclude_patterns = [\"**/dist/**\"]",
            1,
        ),
    )
    .expect("rewrite");
    let out = run(home.path(), &config, &[]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("warning: [workspace] exclude_patterns replaces the default list and no longer excludes .env*, *.pem, *.key, id_rsa*, secrets/"),
        "{stderr}"
    );
}

/// A Celery task and two publishes of it more than 3 lines under their function's def: with no
/// configured pattern the built-in reader's producers sit on the call lines (9.0 T104c), so both
/// candidates bind. At the def line they were out of the 3-line window and read as unbound.
#[test]
fn celery_producers_far_below_their_def_bind_with_no_config() {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::write(
        dir.path().join("tasks.py"),
        "from celery import shared_task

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
",
    )
    .expect("write");
    let config = dir.path().join("mesh-mcp.toml");
    std::fs::write(
        &config,
        "[workspace]\nname = \"coverage-test\"\nversion = \"0\"\nroots = [\".\"]\n",
    )
    .expect("write config");
    let home = tempfile::tempdir().expect("home");
    let out = run(home.path(), &config, &["--json"]);
    let report: Value = serde_json::from_slice(&out.stdout).expect("json");
    assert_eq!(report["candidates"], 2, "{report}");
    assert_eq!(report["bound"], 2, "{report}");
    assert_eq!(report["bound_exact"], 2, "{report}");
    assert_eq!(report["unbound_total"], 0, "{report}");
}
