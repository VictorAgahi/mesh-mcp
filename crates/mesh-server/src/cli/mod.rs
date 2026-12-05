pub mod coverage;
pub mod doctor;
pub mod graph;
pub mod hooks;
pub mod init;
pub mod stats;

pub use coverage::CoverageCommand;
pub use doctor::DoctorCommand;
pub use graph::GraphCommand;
pub use hooks::HooksCommand;
pub use init::InitCommand;
pub use stats::StatsCommand;

/// `docs/agent-setup.md`, embedded so `mesh-mcp agent-guide` always prints the
/// guide matching this binary, offline, whatever way it was installed.
pub const AGENT_SETUP_GUIDE: &str = include_str!("../../../../docs/agent-setup.md");

/// `docs/agent-configure-events.md`: the "Configure event extraction" steps. One source for
/// `mesh-mcp agent-guide` and the `mesh-mcp-setup` skill file, so the two never drift.
pub const AGENT_CONFIGURE_EVENTS: &str = include_str!("../../../../docs/agent-configure-events.md");

/// What `mesh-mcp agent-guide` prints: the setup guide, then the event extraction steps.
pub fn agent_guide() -> String {
    format!("{AGENT_SETUP_GUIDE}\n---\n\n{AGENT_CONFIGURE_EVENTS}")
}

/// `.claude/skills/mesh-mcp-setup/SKILL.md`, written by `init --write-ide-config`.
pub fn setup_skill() -> String {
    format!(
        "---\nname: mesh-mcp-setup\ndescription: Configure MeshMCP event extraction for this workspace: run `mesh-mcp coverage`, read the unbound publish/consume sites, write patterns into mesh-mcp.toml, repeat until coverage reaches 0.90. Use when setting up MeshMCP, when its event answers look incomplete, or when asked to improve event coverage.\n---\n\n# Configure MeshMCP event extraction\n\n{AGENT_CONFIGURE_EVENTS}"
    )
}

#[cfg(test)]
mod tests {
    /// The guide is what a blind init agent reads on the benchmark systems (saleor, novu, vendure,
    /// immich: docs/quality.md, tasks-eda-big): an example naming one of their identifiers hands it
    /// the answer. Entries are lowercase: the guide is lowercased before the search.
    #[test]
    fn the_agent_guide_names_none_of_the_benchmark_systems() {
        let guide = super::agent_guide().to_lowercase();
        for leak in [
            "saleor",
            "novu",
            "vendure",
            "order_updated",
            "order_fully_paid",
            "pluginsmanager",
            "webhookeventasynctype",
            "updateindexqueue",
            "update-search-index",
            "trigger-handler",
            "jobtopicnameenum",
            "workflowqueueservice",
            "eventbus.publish",
            "immich",
            "onjob",
            "jobname.",
            "queuename.",
            "assetextractmetadata",
        ] {
            assert!(!guide.contains(leak), "the agent guide names `{leak}`");
        }
    }
}
