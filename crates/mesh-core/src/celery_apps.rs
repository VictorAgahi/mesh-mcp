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
use std::path::{Path, PathBuf};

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
    /// A producer call's line (9.0 T104c): `FileIndex::link_celery` gives it a node of its
    /// own there. 0: the site is on `node` (a consumer, or a file cached before the field).
    #[serde(default)]
    pub line: u32,
    pub topic: CompactStr,
    /// The queue a literal `queue=` routes this task (decorator) or this send to (9.0 T105b):
    /// `FileIndex::link_celery` records it once the site is a consumer / producer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue: Option<CompactStr>,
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

/// The files a module path may be: `<base>/a/b.py` or `<base>/a/b/__init__.py`. `from . import x`
/// (`package` only) names the package's own `__init__.py`, never a `<dir>.py` beside it.
fn module_files(module: &Path, package: bool) -> [Option<PathBuf>; 2] {
    let file = module.file_name().and_then(|name| name.to_str());
    [
        file.filter(|_| !package)
            .map(|name| module.with_file_name(format!("{name}.py"))),
        Some(module.join("__init__.py")),
    ]
}

/// The module paths `module`, written in `importer`, may name: one for a relative module, one
/// per directory above the importer for an absolute one.
fn candidates<'a>(importer: &'a Path, module: &'a str) -> impl Iterator<Item = PathBuf> + 'a {
    let rest = module.trim_start_matches('.');
    let dots = module.len() - rest.len();
    let below: PathBuf = rest.split('.').filter(|s| !s.is_empty()).collect();
    let (skip, take) = match dots {
        0 if below.as_os_str().is_empty() => (1, 0),
        0 => (1, usize::MAX),
        _ => (dots, 1),
    };
    importer.ancestors().skip(skip).take(take).map(move |base| {
        if below.as_os_str().is_empty() {
            base.to_path_buf()
        } else {
            base.join(&below)
        }
    })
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
        // Looked up by path, never by walking the table: a monorepo has many apps and many tasks.
        let package = module.chars().all(|c| c == '.');
        candidates(importer, module)
            .flat_map(|candidate| module_files(&candidate, package).into_iter().flatten())
            .any(|file| {
                self.files
                    .get(&file)
                    .is_some_and(|f| f.apps.iter().any(|a| a == app))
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
    fn both_module_layouts_and_dotted_directory_names_resolve() {
        for file in ["/w/my.proj/conf.py", "/w/my.proj/conf/__init__.py"] {
            let t = table(file);
            let importer = Path::new("/w/my.proj/tasks.py");
            assert!(t.defines(importer, ".conf", "app"), "{file}");
            assert!(t.defines(importer, "conf", "app"), "{file}");
        }
        let sibling = table("/w/my.proj.py");
        assert!(!sibling.defines(Path::new("/w/my.proj/tasks.py"), ".", "app"));
        assert!(table("/w/conf.py").defines(Path::new("/w/a/b/c.py"), "conf", "app"));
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
