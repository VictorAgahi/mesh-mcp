#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! 9.0 T29: the C# project gate of the MediatR reader through the indexer, cold and on reload.
//! Fixtures are hand-written; every expected row is a literal.

use mesh_core::index_cache::PersistentIndexCache;
use mesh_core::{AppState, AuditLogger, BackgroundRescanEngine, Config};
use mesh_server::WorkspaceIndexer;
use std::path::{Path, PathBuf};
use std::sync::Arc;

fn write(root: &Path, rel: &str, text: &str) {
    let p = root.join(rel);
    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
    std::fs::write(p, text).unwrap();
}

fn config() -> Config {
    Config::load_from_str("[workspace]\nname = \"t\"\nversion = \"0\"\nroots = [\".\"]\n")
        .expect("config")
}

fn state_for(root: &Path, cache: Option<&Path>) -> Arc<AppState> {
    let audit = Arc::new(AuditLogger::new_in_memory().expect("audit"));
    let rescan = Arc::new(BackgroundRescanEngine::new().expect("rescan"));
    let state = Arc::new(AppState::new(
        config(),
        vec![root.to_path_buf()],
        audit,
        rescan,
    ));
    let cache = cache
        .map(|p| PersistentIndexCache::open(p.to_path_buf(), 64 * 1024 * 1024).expect("cache"));
    let snap = WorkspaceIndexer::build_snapshot(
        &state.config,
        &state.allowed_roots,
        None,
        None,
        cache.as_ref(),
    );
    state.install_snapshot(snap);
    state
}

/// `"project/file pub|sub event"` of every in-process site (the graph folds the case).|sub event"` of every in-process site.
fn rows(state: &AppState) -> Vec<String> {
    let snap = state.snapshot();
    let graph = &snap.contract_graph;
    let nodes: std::collections::HashMap<_, _> = graph.all_nodes().map(|n| (n.id, n)).collect();
    let mut out = Vec::new();
    for edge in graph.all_edges() {
        let (site, role) = match format!("{:?}", edge.kind).as_str() {
            "Produces" => (edge.from, "pub"),
            "Consumes" => (edge.to, "sub"),
            _ => continue,
        };
        let Some(node) = nodes.get(&site) else {
            continue;
        };
        let path: PathBuf = node.file_path.to_path_buf();
        let Ok(rel) = path.strip_prefix(&snap.roots[0]) else {
            continue;
        };
        let project = rel.components().next().unwrap().as_os_str();
        out.push(format!(
            "{}/{} {role} {}",
            project.to_string_lossy(),
            path.file_name().unwrap().to_string_lossy(),
            edge.metadata.as_deref().unwrap_or("")
        ));
    }
    out.sort();
    out.dedup();
    out
}

const PLAIN: &str = "<Project Sdk=\"Microsoft.NET.Sdk\" />\n";
const REFERENCE: &str =
    "<Project><ItemGroup><PackageReference Include=\"MediatR\" /></ItemGroup></Project>\n";
/// Central versions: declaring a version references nothing.
const VERSIONS: &str =
    "<Project><ItemGroup><PackageVersion Include=\"MediatR\" Version=\"13.1.0\" /></ItemGroup></Project>\n";
const ORDER: &str = "namespace Svc;\npublic class Order\n{\n    public void Place() { AddDomainEvent(new OrderPlaced()); }\n}\n";
const HANDLER: &str = "namespace Svc;\npublic class Handler : INotificationHandler<OrderPlaced>\n{\n    public Task Handle(OrderPlaced n, CancellationToken ct) => Task.CompletedTask;\n}\n";
const GLOBALS: &str = "global using MediatR;\n";

fn two_projects(root: &Path) {
    write(root, "Directory.Packages.props", VERSIONS);
    for (project, csproj) in [("Uses", REFERENCE), ("Plain", PLAIN)] {
        write(root, &format!("{project}/{project}.csproj"), csproj);
        write(root, &format!("{project}/Models/Order.cs"), ORDER);
        write(root, &format!("{project}/Handler.cs"), HANDLER);
    }
}

#[test]
fn only_the_project_that_uses_mediatr_is_read_and_a_reload_follows_it() {
    let tmp = tempfile::tempdir().unwrap();
    let root = dunce::canonicalize(tmp.path()).unwrap();
    two_projects(&root);
    let state = state_for(&root, None);
    // The reference binds the convention only: no file puts `INotificationHandler` in scope.
    assert_eq!(rows(&state), ["Uses/Order.cs pub orderplaced"]);

    write(&root, "Uses/GlobalUsings.cs", GLOBALS);
    WorkspaceIndexer::reload_paths(&state, &[root.join("Uses/GlobalUsings.cs")]);
    assert_eq!(
        rows(&state),
        [
            "Uses/Handler.cs sub orderplaced",
            "Uses/Order.cs pub orderplaced",
        ]
    );

    // The other project starts using MediatR: its unchanged files are folded again.
    write(
        &root,
        "Plain/Plain.csproj",
        "<Project><ItemGroup><Using Include=\"MediatR\" /></ItemGroup></Project>\n",
    );
    WorkspaceIndexer::reload_paths(&state, &[root.join("Plain/Plain.csproj")]);
    assert_eq!(
        rows(&state),
        [
            "Plain/Handler.cs sub orderplaced",
            "Plain/Order.cs pub orderplaced",
            "Uses/Handler.cs sub orderplaced",
            "Uses/Order.cs pub orderplaced",
        ]
    );

    std::fs::remove_file(root.join("Uses/GlobalUsings.cs")).unwrap();
    write(&root, "Plain/Plain.csproj", PLAIN);
    WorkspaceIndexer::reload_paths(
        &state,
        &[
            root.join("Uses/GlobalUsings.cs"),
            root.join("Plain/Plain.csproj"),
        ],
    );
    assert_eq!(rows(&state), ["Uses/Order.cs pub orderplaced"]);
}

#[test]
fn the_props_above_the_projects_apply_and_a_cached_rebuild_agrees() {
    let tmp = tempfile::tempdir().unwrap();
    let root = dunce::canonicalize(tmp.path()).unwrap();
    two_projects(&root);
    write(
        &root,
        "Directory.Build.props",
        "<Project><ItemGroup><PackageReference Include=\"MediatR\" /><Using Include=\"MediatR\" /></ItemGroup></Project>\n",
    );
    let cache_dir = tempfile::tempdir().unwrap();
    let cache = cache_dir.path().join("index.db");
    let expected = [
        "Plain/Handler.cs sub orderplaced",
        "Plain/Order.cs pub orderplaced",
        "Uses/Handler.cs sub orderplaced",
        "Uses/Order.cs pub orderplaced",
    ];
    let cold = state_for(&root, Some(&cache));
    assert_eq!(rows(&cold), expected);
    let cached = state_for(&root, Some(&cache));
    assert_eq!(rows(&cached), expected);
    assert_eq!(
        cold.snapshot().fingerprint().combined,
        cached.snapshot().fingerprint().combined
    );

    // A cached record keeps its waiting sites: with the props gone they bind nothing.
    write(&root, "Directory.Build.props", "<Project />\n");
    let without = state_for(&root, Some(&cache));
    assert_eq!(rows(&without), ["Uses/Order.cs pub orderplaced"]);
}

#[test]
fn project_files_are_watched() {
    for name in [
        "A.csproj",
        "Directory.Build.props",
        "Directory.Packages.props",
    ] {
        assert!(mesh_core::watcher::FileWatcherService::is_relevant_path(
            &Path::new("/w/a").join(name)
        ));
    }
    assert!(!mesh_core::watcher::FileWatcherService::is_relevant_path(
        Path::new("/w/a/Custom.props")
    ));
}

const BOUND_HANDLER: &str = "using MediatR;\nnamespace Svc;\npublic class Handler : INotificationHandler<OrderPaid>\n{\n    public Task Handle(OrderPaid n, CancellationToken ct) => Task.CompletedTask;\n}\n";

#[test]
fn a_handler_in_another_project_of_the_repository_binds_the_convention_and_a_reload_follows_it() {
    // No props file and no package reference anywhere: the manifest lives outside the repository.
    let tmp = tempfile::tempdir().unwrap();
    let root = dunce::canonicalize(tmp.path()).unwrap();
    write(&root, "Domain/Domain.csproj", PLAIN);
    write(&root, "Domain/Models/Order.cs", ORDER);
    write(&root, "App/App.csproj", PLAIN);
    write(
        &root,
        "App/Requests.cs",
        "using MediatR;\npublic class R : IRequestHandler<Get, Order> { }\n",
    );
    let state = state_for(&root, None);
    assert!(rows(&state).is_empty(), "request handlers are no evidence");

    write(&root, "App/Handler.cs", BOUND_HANDLER);
    WorkspaceIndexer::reload_paths(&state, &[root.join("App/Handler.cs")]);
    assert_eq!(
        rows(&state),
        [
            "App/Handler.cs sub orderpaid",
            "Domain/Order.cs pub orderplaced"
        ]
    );

    std::fs::remove_file(root.join("App/Handler.cs")).unwrap();
    WorkspaceIndexer::reload_paths(&state, &[root.join("App/Handler.cs")]);
    assert!(rows(&state).is_empty());
}

#[test]
fn a_manifest_naming_mediatr_in_the_repository_keeps_the_per_project_rule() {
    // Notif uses MediatR and handles a notification; Shipping uses another bus and has its own
    // home-made `AddDomainEvent`: the handler elsewhere in the repository is no evidence for it.
    let tmp = tempfile::tempdir().unwrap();
    let root = dunce::canonicalize(tmp.path()).unwrap();
    write(&root, "Notif/Notif.csproj", REFERENCE);
    write(&root, "Notif/H.cs", BOUND_HANDLER);
    write(
        &root,
        "Shipping/Shipping.csproj",
        "<Project><ItemGroup><PackageReference Include=\"Rebus\" /></ItemGroup></Project>\n",
    );
    write(
        &root,
        "Shipping/Parcel.cs",
        "namespace Shipping;\npublic class Parcel\n{\n    public void Send() { AddDomainEvent(new ParcelSent(Id)); }\n}\n",
    );
    let state = state_for(&root, None);
    assert_eq!(rows(&state), ["Notif/H.cs sub orderpaid"]);

    // The manifest drops MediatR: the handler is now the repository's only evidence.
    write(&root, "Notif/Notif.csproj", PLAIN);
    WorkspaceIndexer::reload_paths(&state, &[root.join("Notif/Notif.csproj")]);
    assert_eq!(
        rows(&state),
        [
            "Notif/H.cs sub orderpaid",
            "Shipping/Parcel.cs pub parcelsent"
        ]
    );
}

#[test]
fn a_handler_in_a_test_project_is_no_evidence() {
    let tmp = tempfile::tempdir().unwrap();
    let root = dunce::canonicalize(tmp.path()).unwrap();
    write(&root, "Domain/Domain.csproj", PLAIN);
    write(&root, "Domain/Order.cs", ORDER);
    write(&root, "tests/Unit/Unit.csproj", PLAIN);
    write(&root, "tests/Unit/FakeHandler.cs", BOUND_HANDLER);
    let state = state_for(&root, None);
    assert_eq!(rows(&state), ["tests/FakeHandler.cs sub orderpaid"]);
}
