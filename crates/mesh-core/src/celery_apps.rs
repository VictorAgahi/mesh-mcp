//! Which Python modules define a Celery app, for the tasks another file declares on it.
//!
//! `from proj.config import app` then `@app.task` is a Celery task only if `proj/config.py` really
//! binds `app = Celery(..)`: the module's name proves nothing (`celeryconf`, `config`), and a huey
//! or invoke object has the same shape. Such sites wait in [`CelerySource`] until [`CeleryTable`]
//! knows the workspace's apps.
//!
//! A relative module resolves from the importing file's directory. An absolute one (`a.b`) matches
//! a defining file `<base>/a/b.py` or `<base>/a/b/__init__.py` only when the importer is below
//! `<base>`.
// shortcut: an app re-exported by another module (`proj/__init__.py` importing it from
// `.setup`) is not followed, and a nearer non-Celery module of the same name does not hide a
// farther Celery one; follow imports across files if a corpus shows either.

use crate::{CompactStr, RepoId};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};
use std::path::{Component, Path, PathBuf};

/// A task decorator, or a `.delay()` on such a task, whose app another file defines.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CelerySite {
    pub producer: bool,
    /// The module of `from <module> import <app>`, as written.
    pub module: CompactStr,
    /// The imported name, before any `as` alias.
    pub app: CompactStr,
    /// The task function's node (consumer) or the publishing node (producer).
    pub node: u32,
    pub topic: CompactStr,
}

/// What a Python file tells about Celery apps before the other files are known.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CelerySource {
    /// Module-level names bound to a Celery app.
    pub apps: Vec<CompactStr>,
    pub sites: Vec<CelerySite>,
    pub repo_id: RepoId,
}

impl CelerySource {
    pub fn is_empty(&self) -> bool {
        self.apps.is_empty() && self.sites.is_empty()
    }
}

/// What one file contributes to the table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CeleryFile {
    pub apps: Vec<CompactStr>,
    /// Sites wait on another file: this one is folded again when the apps move.
    pub waiting: bool,
}

impl CeleryFile {
    pub fn from_source(source: &CelerySource) -> Option<Self> {
        (!source.is_empty()).then(|| Self {
            apps: source.apps.clone(),
            waiting: !source.sites.is_empty(),
        })
    }
}

#[derive(Debug, Clone, Default)]
pub struct CeleryTable {
    files: BTreeMap<PathBuf, CeleryFile>,
}

fn names(path: &Path) -> Vec<&str> {
    path.components()
        .filter_map(|c| match c {
            Component::Normal(s) => s.to_str(),
            _ => None,
        })
        .collect()
}

/// `a/b.py` and `a/b/__init__.py` are both the module path `a/b`.
fn module_path(file: &Path) -> PathBuf {
    let stem = file.with_extension("");
    match (stem.file_name().and_then(|n| n.to_str()), stem.parent()) {
        (Some("__init__"), Some(dir)) => dir.to_path_buf(),
        _ => stem,
    }
}

fn resolves_to(importer: &Path, module: &str, file: &Path) -> bool {
    let target = module_path(file);
    let rest = module.trim_start_matches('.');
    let dots = module.len() - rest.len();
    let segments: Vec<&str> = rest.split('.').filter(|s| !s.is_empty()).collect();
    if dots > 0 {
        let mut dir = importer.parent();
        for _ in 1..dots {
            dir = dir.and_then(Path::parent);
        }
        let Some(dir) = dir else {
            return false;
        };
        return segments.iter().fold(dir.to_path_buf(), |p, s| p.join(s)) == target;
    }
    if segments.is_empty() || !names(&target).ends_with(&segments) {
        return false;
    }
    target
        .ancestors()
        .nth(segments.len())
        .is_some_and(|base| importer.starts_with(base))
}

impl CeleryTable {
    pub fn set_file(&mut self, path: &Path, file: Option<CeleryFile>) {
        match file {
            Some(file) => {
                self.files.insert(path.to_path_buf(), file);
            }
            None => {
                self.files.remove(path);
            }
        }
    }

    pub fn remove_files(&mut self, paths: &HashSet<&Path>) {
        self.files.retain(|p, _| !paths.contains(p.as_path()));
    }

    /// Does `from <module> import <app>`, written in `importer`, name a Celery app?
    pub fn defines(&self, importer: &Path, module: &str, app: &str) -> bool {
        self.files.iter().any(|(path, file)| {
            file.apps.iter().any(|a| a == app) && resolves_to(importer, module, path)
        })
    }

    pub fn source_files(&self) -> impl Iterator<Item = &Path> {
        self.files
            .iter()
            .filter(|(_, f)| f.waiting)
            .map(|(p, _)| p.as_path())
    }

    /// Canonical text of the apps: equal text, equal links.
    pub fn digest(&self) -> String {
        let apps: Vec<_> = self
            .files
            .iter()
            .filter(|(_, f)| !f.apps.is_empty())
            .map(|(p, f)| (p, &f.apps))
            .collect();
        format!("{apps:?}")
    }

    /// Canonical lines for the snapshot fingerprint.
    pub fn canonical_lines_rooted(&self, roots: &[PathBuf]) -> Vec<String> {
        let mut lines: Vec<String> = self
            .files
            .iter()
            .map(|(path, file)| {
                format!(
                    "celery\t{}\t{file:?}",
                    crate::state::root_relative_path(path, roots, None)
                )
            })
            .collect();
        lines.sort_unstable();
        lines
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(app_file: &str) -> CeleryTable {
        let mut t = CeleryTable::default();
        t.set_file(
            Path::new(app_file),
            Some(CeleryFile {
                apps: vec![CompactStr::new("app")],
                waiting: false,
            }),
        );
        t
    }

    #[test]
    fn relative_modules_resolve_from_the_importer() {
        let t = table("/w/saleor/celeryconf.py");
        let importer = Path::new("/w/saleor/account/tasks.py");
        assert!(t.defines(importer, "..celeryconf", "app"));
        assert!(!t.defines(importer, ".celeryconf", "app"));
        assert!(!t.defines(importer, "...celeryconf", "app"));
        assert!(!t.defines(importer, "..celeryconf", "queue"));
        let package = table("/w/proj/__init__.py");
        assert!(package.defines(Path::new("/w/proj/a.py"), ".", "app"));
    }

    #[test]
    fn absolute_modules_need_the_importer_below_their_base() {
        let t = table("/w/examples/stamping/config.py");
        let sibling = Path::new("/w/examples/stamping/tasks.py");
        assert!(t.defines(sibling, "config", "app"));
        assert!(!t.defines(Path::new("/w/examples/other/tasks.py"), "config", "app"));
        assert!(!t.defines(sibling, "onfig", "app"));
        assert!(!t.defines(sibling, "other.config", "app"));
        let dotted = table("/w/saleor/celeryconf.py");
        assert!(dotted.defines(Path::new("/w/saleor/a/b.py"), "saleor.celeryconf", "app"));
        assert!(!dotted.defines(Path::new("/elsewhere/b.py"), "saleor.celeryconf", "app"));
    }
}
