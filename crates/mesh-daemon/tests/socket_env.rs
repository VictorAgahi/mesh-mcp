#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! `MESH_SOCKET_PATH` overrides `socket_path_for`. Its own test binary: the override is a
//! process-wide environment variable, and in the `meshd` unit-test binary it leaked into the
//! tests that resolve a socket path in parallel (backlog 11, `never_cross_talk`).

#[test]
fn socket_path_for_honours_the_env_override() {
    std::env::set_var("MESH_SOCKET_PATH", "/tmp/test-mesh.sock");
    assert_eq!(
        mesh_core::socket_path_for("deadbeef"),
        std::path::PathBuf::from("/tmp/test-mesh.sock")
    );
    std::env::remove_var("MESH_SOCKET_PATH");
}
