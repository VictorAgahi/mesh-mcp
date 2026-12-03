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
    assert_eq!(report["pass"], false);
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
