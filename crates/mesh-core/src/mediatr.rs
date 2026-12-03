//! Which C# projects use MediatR (9.0 ticket T29).
//!
//! A source file that does not write `using MediatR;` still binds `INotificationHandler<T>` or
//! `IPublisher` to MediatR when its project has a `global using MediatR;` (any of its source
//! files, or an MSBuild `<Using Include="MediatR" />`). Such sites wait in [`MediatrSource`] until
//! [`MediatrTable`] knows the projects. The `AddDomainEvent(..)` convention is no MediatR name, so
//! it only asks that the project use MediatR: a package reference or a global using.
//!
//! A file belongs to the project of the nearest directory above it that holds a `.csproj`. A
//! project takes its own `.csproj` and the nearest `Directory.Build.props` and
//! `Directory.Packages.props` at or above it (a `PackageVersion` entry declares a version, not a
//! reference).
// shortcut: `ProjectReference` is not followed, MSBuild conditions are ignored and a props file
// above every indexed root is never read; follow them if a corpus loses sites to it.

use crate::{CompactStr, RepoId};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::{Path, PathBuf};

/// NuGet ids (compared without case) that bring MediatR itself.
const PACKAGES: [&str; 3] = [
    "MediatR",
    "MediatR.Contracts",
    "MediatR.Extensions.Microsoft.DependencyInjection",
];

const BUILD_PROPS: [&str; 2] = ["Directory.Build.props", "Directory.Packages.props"];

/// A MediatR site of one file whose binding its project decides.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MediatrSite {
    pub producer: bool,
    /// The event class, by its simple name.
    pub event: CompactStr,
    pub line: u32,
    pub line_end: u32,
    /// A consumer's own node (its `Handle` method); a producer gets a node at the call.
    pub owner: Option<u32>,
    /// `AddDomainEvent(..)`: a project convention, not a MediatR API.
    pub convention: bool,
}

/// What a source file tells about MediatR before its project is known.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MediatrSource {
    pub sites: Vec<MediatrSite>,
    /// The file holds `global using MediatR;`.
    pub global_using: bool,
    /// The file declares a class that handles a MediatR notification: `using MediatR;` (or the
    /// qualified name) binds it, so it is evidence that its repository uses MediatR events.
    pub handler: bool,
    pub repo_id: RepoId,
}

impl MediatrSource {
    pub fn is_empty(&self) -> bool {
        self.sites.is_empty() && !self.global_using && !self.handler
    }
}

/// What one file contributes to its project.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediatrFile {
    /// A `.csproj`: its directory is a project.
    Project { reference: bool, global_using: bool },
    /// `Directory.Build.props` / `Directory.Packages.props`: applies to the projects below.
    Props { reference: bool, global_using: bool },
    Source {
        global_using: bool,
        /// Sites wait on the project: the file is folded again when the projects move.
        waiting: bool,
        /// See [`MediatrSource::handler`].
        handler: bool,
        repo: RepoId,
    },
}

impl MediatrFile {
    pub fn from_source(source: &MediatrSource) -> Option<Self> {
        (!source.is_empty()).then_some(Self::Source {
            global_using: source.global_using,
            waiting: !source.sites.is_empty(),
            handler: source.handler,
            repo: source.repo_id,
        })
    }
}

pub fn is_project_file(name: &str) -> bool {
    name.ends_with(".csproj") || BUILD_PROPS.contains(&name)
}

/// The `Include` attribute of one XML start tag (the text between `<Name` and `>`).
fn include_of(tag: &str) -> Option<&str> {
    let mut rest = tag;
    loop {
        let at = rest.find("Include")?;
        let own_attribute = rest[..at].ends_with(|c: char| c.is_whitespace());
        rest = &rest[at + "Include".len()..];
        if !own_attribute {
            continue;
        }
        let Some(value) = rest.trim_start().strip_prefix('=') else {
            continue;
        };
        let value = value.trim_start();
        let quote = value.chars().next().filter(|c| matches!(c, '"' | '\''))?;
        return value[1..].split(quote).next();
    }
}

/// Whether a start tag `<element ...>` of `xml` has an `Include` that `wanted` accepts.
fn has_tag(xml: &str, element: &str, wanted: impl Fn(&str) -> bool) -> bool {
    let open = format!("<{element}");
    xml.match_indices(&open).any(|(at, _)| {
        let rest = &xml[at + open.len()..];
        rest.starts_with(|c: char| c.is_whitespace())
            && include_of(rest.split('>').next().unwrap_or("")).is_some_and(&wanted)
    })
}

/// Reads a project or props file, `None` for any other name.
pub fn read_project(name: &str, content: &str) -> Option<MediatrFile> {
    if !is_project_file(name) {
        return None;
    }
    let xml = crate::scs::without_regions(content, "<!--", "-->");
    let package = |id: &str| PACKAGES.iter().any(|p| id.eq_ignore_ascii_case(p));
    let reference = has_tag(&xml, "PackageReference", package)
        || has_tag(&xml, "GlobalPackageReference", package);
    let global_using = has_tag(&xml, "Using", |ns| ns == "MediatR");
    Some(if name.ends_with(".csproj") {
        MediatrFile::Project {
            reference,
            global_using,
        }
    } else {
        MediatrFile::Props {
            reference,
            global_using,
        }
    })
}

/// What a project's files and sources say.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MediatrProject {
    /// A package reference or a global using.
    pub uses: bool,
    /// `MediatR` is in scope in every source file.
    pub global_using: bool,
}

#[derive(Debug, Clone, Default)]
pub struct MediatrTable {
    files: BTreeMap<PathBuf, MediatrFile>,
    /// By project directory, rebuilt from `files`.
    projects: BTreeMap<PathBuf, MediatrProject>,
    /// Repositories with a MediatR notification handler in one of their files.
    handler_repos: BTreeSet<RepoId>,
}

impl MediatrTable {
    pub fn set_file(&mut self, path: &Path, file: Option<MediatrFile>) {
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

    pub fn rebuild(&mut self) {
        let mut projects: BTreeMap<PathBuf, MediatrProject> = BTreeMap::new();
        let mut props: BTreeMap<&Path, (bool, bool)> = BTreeMap::new();
        for (path, file) in &self.files {
            match file {
                MediatrFile::Project {
                    reference,
                    global_using,
                } => {
                    if let Some(dir) = path.parent() {
                        let project = projects.entry(dir.to_path_buf()).or_default();
                        project.uses |= *reference || *global_using;
                        project.global_using |= *global_using;
                    }
                }
                MediatrFile::Props {
                    reference,
                    global_using,
                } => {
                    props.insert(path.as_path(), (*reference, *global_using));
                }
                MediatrFile::Source { .. } => {}
            }
        }
        for (dir, project) in &mut projects {
            for name in BUILD_PROPS {
                // MSBuild imports the nearest file of each name only.
                if let Some((reference, global_using)) = dir
                    .ancestors()
                    .find_map(|d| props.get(d.join(name).as_path()))
                {
                    project.uses |= *reference || *global_using;
                    project.global_using |= *global_using;
                }
            }
        }
        for (path, file) in &self.files {
            if matches!(
                file,
                MediatrFile::Source {
                    global_using: true,
                    ..
                }
            ) {
                if let Some(dir) = path.ancestors().skip(1).find(|d| projects.contains_key(*d)) {
                    if let Some(project) = projects.get_mut(dir) {
                        project.uses = true;
                        project.global_using = true;
                    }
                }
            }
        }
        self.projects = projects;
        self.handler_repos = self
            .files
            .values()
            .filter_map(|f| match f {
                MediatrFile::Source {
                    handler: true,
                    repo,
                    ..
                } => Some(*repo),
                _ => None,
            })
            .collect();
    }

    /// Whether a file of repository `repo` handles a MediatR notification. A repository whose
    /// manifest sits outside it (a split polyrepo, a props file above its root) shows MediatR
    /// only through its sources.
    pub fn repo_has_handler(&self, repo: RepoId) -> bool {
        self.handler_repos.contains(&repo)
    }

    /// The project of the source file at `path`; a file under no `.csproj` has none.
    pub fn project_of(&self, path: &Path) -> MediatrProject {
        path.ancestors()
            .skip(1)
            .find_map(|d| self.projects.get(d))
            .copied()
            .unwrap_or_default()
    }

    /// Source files with a waiting site: folded again when the projects move.
    pub fn source_files(&self) -> impl Iterator<Item = &Path> {
        self.files
            .iter()
            .filter(|(_, f)| matches!(f, MediatrFile::Source { waiting: true, .. }))
            .map(|(p, _)| p.as_path())
    }

    /// Canonical text of everything resolution depends on: equal text, equal links.
    pub fn digest(&self) -> String {
        format!("{:?}{:?}", self.projects, self.handler_repos)
    }

    /// Canonical lines for the snapshot fingerprint.
    pub fn canonical_lines_rooted(&self, roots: &[PathBuf]) -> Vec<String> {
        let mut lines: Vec<String> = self
            .files
            .iter()
            .map(|(path, file)| {
                format!(
                    "mediatr\t{}\t{file:?}",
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

    fn csproj(body: &str) -> Option<MediatrFile> {
        read_project("A.csproj", &format!("<Project>{body}</Project>"))
    }

    fn project(reference: bool, global_using: bool) -> Option<MediatrFile> {
        Some(MediatrFile::Project {
            reference,
            global_using,
        })
    }

    #[test]
    fn project_files_are_read_by_tag_and_package_id() {
        assert_eq!(
            csproj("<PackageReference Include=\"MediatR\" />"),
            project(true, false)
        );
        assert_eq!(
            csproj("<PackageReference Version='1' Include = 'mediatr.contracts'/>"),
            project(true, false)
        );
        assert_eq!(
            csproj("<Using Include=\"MediatR\" />"),
            project(false, true)
        );
        for decoy in [
            "<!-- <PackageReference Include=\"MediatR\" /> -->",
            "<PackageReference Include=\"Mediator.SourceGenerator\" />",
            "<PackageReference Include=\"MediatR.Fork\" />",
            "<PackageReference Update=\"MediatR\" />",
            "<PackageVersion Include=\"MediatR\" Version=\"1\" />",
            "<Using Include=\"Mediator\" />",
            "<ProjectReference Include=\"MediatR\" />",
        ] {
            assert_eq!(csproj(decoy), project(false, false), "{decoy}");
        }
        assert_eq!(
            read_project("pom.xml", "<Using Include=\"MediatR\" />"),
            None
        );
    }

    #[test]
    fn a_project_takes_the_nearest_props_and_its_own_global_usings() {
        let mut table = MediatrTable::default();
        let mut set = |path: &str, file: Option<MediatrFile>| {
            table.set_file(Path::new(path), file);
        };
        set(
            "/r/Directory.Packages.props",
            read_project(
                "Directory.Packages.props",
                "<GlobalPackageReference Include=\"MediatR\" />",
            ),
        );
        set("/r/a/A.csproj", csproj(""));
        // The nearer file of the same name replaces the outer one.
        set(
            "/r/b/Directory.Packages.props",
            read_project("Directory.Packages.props", "<Project/>"),
        );
        set("/r/b/B/B.csproj", csproj(""));
        set("/r/b/C/C.csproj", csproj(""));
        set(
            "/r/b/C/Global/Usings.cs",
            Some(MediatrFile::Source {
                global_using: true,
                waiting: false,
                handler: false,
                repo: 0,
            }),
        );
        table.rebuild();

        let of = |path: &str| {
            let p = table.project_of(Path::new(path));
            (p.uses, p.global_using)
        };
        assert_eq!(of("/r/a/x/X.cs"), (true, false));
        assert_eq!(of("/r/b/B/X.cs"), (false, false));
        assert_eq!(of("/r/b/C/X.cs"), (true, true));
        assert_eq!(of("/r/loose.cs"), (false, false), "no project");
    }

    #[test]
    fn a_handler_is_evidence_for_its_own_repository_only() {
        let mut table = MediatrTable::default();
        let source = |handler, repo| {
            Some(MediatrFile::Source {
                global_using: false,
                waiting: false,
                handler,
                repo,
            })
        };
        table.set_file(Path::new("/r/a/H.cs"), source(true, 3));
        table.set_file(Path::new("/r/b/G.cs"), source(false, 4));
        table.rebuild();
        assert!(table.repo_has_handler(3));
        assert!(!table.repo_has_handler(4), "a file without a handler");
        assert!(!table.repo_has_handler(5), "a repository with no file");
    }
}
