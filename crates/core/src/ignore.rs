use crate::Result;
use ignore::gitignore::{Gitignore, GitignoreBuilder};
use std::path::{Path, PathBuf};

/// Built-in safety ignores that are never synced and cannot be overridden.
const BUILTIN_SAFETY_PATTERNS: &[&str] = &[
    ".git/*.lock",
    ".git/**/*.lock",
    ".git/index.lock",
    ".DS_Store",
    "Thumbs.db",
    "desktop.ini",
    "*.homedrive.tmp",
    ".homedrive-meta/",
    ".homedrive-meta/**",
];

/// Layered ignore evaluator for a watched folder:
/// 1. Built-in safety ignores (highest hard floor; cannot be overridden).
/// 2. `.homedriveignore` rules (higher precedence than `.gitignore`, supports `!pattern` force-include).
/// 3. `.gitignore` rules (folder root and nested subdirectories).
pub struct IgnoreMatcher {
    root: PathBuf,
    builtin: Gitignore,
    homedrive_override: Option<Gitignore>,
    gitignores: Vec<(PathBuf, Gitignore)>,
}

impl IgnoreMatcher {
    /// Build an `IgnoreMatcher` by scanning `.gitignore` files under `root` and loading
    /// `.homedriveignore` (from disk and/or extra catalog content).
    pub fn from_folder(root: &Path, catalog_homedriveignore: Option<&str>) -> Result<Self> {
        let mut builtin_builder = GitignoreBuilder::new(root);
        for pat in BUILTIN_SAFETY_PATTERNS {
            let _ = builtin_builder.add_line(None, pat);
        }
        let builtin = builtin_builder
            .build()
            .map_err(|e| crate::HomeDriveError::Internal(format!("builtin ignore build: {e}")))?;

        // Build .homedriveignore matcher (on-disk file + optional catalog rules)
        let hd_file = root.join(".homedriveignore");
        let mut hd_lines = String::new();
        if let Some(extra) = catalog_homedriveignore {
            if !extra.trim().is_empty() {
                hd_lines.push_str(extra);
                hd_lines.push('\n');
            }
        }
        if hd_file.is_file() {
            if let Ok(disk_content) = std::fs::read_to_string(&hd_file) {
                hd_lines.push_str(&disk_content);
            }
        }

        let homedrive_override = if !hd_lines.trim().is_empty() {
            let mut b = GitignoreBuilder::new(root);
            for line in hd_lines.lines() {
                let _ = b.add_line(None, line);
            }
            Some(
                b.build()
                    .map_err(|e| crate::HomeDriveError::Internal(format!("homedriveignore: {e}")))?,
            )
        } else {
            None
        };

        // Collect all .gitignore files under root (skipping inside .git/)
        let mut gitignores = Vec::new();
        collect_gitignores(root, root, &mut gitignores);
        // Sort deepest-first so nested .gitignore files take precedence over parent .gitignore
        gitignores.sort_by(|a, b| b.0.components().count().cmp(&a.0.components().count()));

        Ok(Self {
            root: root.to_path_buf(),
            builtin,
            homedrive_override,
            gitignores,
        })
    }

    /// Returns `true` if `rel_path` (POSIX relative path from folder root) should be ignored.
    pub fn is_ignored(&self, rel_path: &str, is_dir: bool) -> bool {
        let rel = rel_path.trim_start_matches('/');
        if rel.is_empty() {
            return false;
        }
        let abs = self.root.join(rel);

        // 1. Built-in safety ignores always win.
        if self.builtin.matched_path_or_any_parents(&abs, is_dir).is_ignore() {
            return true;
        }

        // 2. .homedriveignore has higher precedence than .gitignore, including `!pattern` force-includes.
        if let Some(ref hd) = self.homedrive_override {
            match hd.matched(&abs, is_dir) {
                ignore::Match::Ignore(_) => return true,
                ignore::Match::Whitelist(_) => return false,
                ignore::Match::None => {}
            }
            // Also check parent directory matches for ignore rules (but do NOT override an explicit file whitelist above).
            match hd.matched_path_or_any_parents(&abs, is_dir) {
                ignore::Match::Ignore(_) => return true,
                ignore::Match::Whitelist(_) => return false,
                ignore::Match::None => {}
            }
        }

        // 3. Respect nested and root .gitignore files (deepest directory first).
        for (dir, gi) in &self.gitignores {
            if abs.starts_with(dir) {
                match gi.matched_path_or_any_parents(&abs, is_dir) {
                    ignore::Match::Ignore(_) => return true,
                    ignore::Match::Whitelist(_) => return false,
                    ignore::Match::None => {}
                }
            }
        }

        false
    }
}

fn collect_gitignores(root: &Path, dir: &Path, out: &mut Vec<(PathBuf, Gitignore)>) {
    let gi_path = dir.join(".gitignore");
    if gi_path.is_file() {
        let mut builder = GitignoreBuilder::new(dir);
        if builder.add(&gi_path).is_none() {
            if let Ok(gi) = builder.build() {
                out.push((dir.to_path_buf(), gi));
            }
        }
    }

    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            if let Some(name) = path.file_name().and_then(|n| n.to_str()) {
                if name == ".git" || name == ".homedrive-meta" {
                    continue;
                }
            }
            // Avoid traversing already-ignored massive directories like node_modules / target
            // unless .homedriveignore might force-include inside them.
            if path != root {
                collect_gitignores(root, &path, out);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::TempDir;

    #[test]
    fn respects_gitignore_and_allows_homedriveignore_force_include() {
        let tmp = TempDir::new().unwrap();
        let root = tmp.path();

        fs::write(root.join(".gitignore"), "target/\nnode_modules/\n.env\n*.log\n").unwrap();
        fs::write(root.join(".homedriveignore"), "!.env\n*.iso\n").unwrap();
        fs::create_dir_all(root.join(".git")).unwrap();

        let matcher = IgnoreMatcher::from_folder(root, None).unwrap();

        // .gitignore exclusions
        assert!(matcher.is_ignored("target/debug/app", false));
        assert!(matcher.is_ignored("node_modules/pkg/index.js", false));
        assert!(matcher.is_ignored("app.log", false));

        // .homedriveignore force-include overrides .gitignore!
        assert!(!matcher.is_ignored(".env", false));
        // .homedriveignore extra ignore
        assert!(matcher.is_ignored("ubuntu.iso", false));

        // Normal tracked files & .git objects are NOT ignored
        assert!(!matcher.is_ignored("src/main.rs", false));
        assert!(!matcher.is_ignored(".git/HEAD", false));

        // Built-in safety ignores cannot be bypassed
        assert!(matcher.is_ignored(".git/index.lock", false));
        assert!(matcher.is_ignored(".DS_Store", false));
        assert!(matcher.is_ignored("Thumbs.db", false));
        assert!(matcher.is_ignored("foo.homedrive.tmp", false));
    }

    #[test]
    fn nested_gitignore_and_safety_floor() {
        let tmp = TempDir::new().unwrap();
        let root = tmp.path();

        fs::write(root.join(".gitignore"), "*.tmp\n").unwrap();
        fs::create_dir_all(root.join("sub")).unwrap();
        fs::write(root.join("sub/.gitignore"), "secret.txt\n").unwrap();
        // Trying to un-ignore a built-in safety file must fail to override safety floor
        fs::write(root.join(".homedriveignore"), "!.git/index.lock\n!sub/secret.txt\n").unwrap();

        let matcher = IgnoreMatcher::from_folder(root, None).unwrap();
        assert!(matcher.is_ignored(".git/index.lock", false));
        assert!(!matcher.is_ignored("sub/secret.txt", false));
        assert!(matcher.is_ignored("a.tmp", false));
    }
}
