use crate::chunker::{chunk_file, ChunkedFile};
use crate::ignore::IgnoreMatcher;
use crate::model::{ChunkHash, FolderId, LocalFileState};
use crate::store::CatalogDb;
use crate::{HomeDriveError, Result};
use notify::{Event, RecommendedWatcher, RecursiveMode, Watcher};
use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;
use unicode_normalization::UnicodeNormalization;

#[derive(Clone, Debug)]
pub struct ScannedFile {
    pub rel_path: String,
    pub mtime_ms: i64,
    pub size: u64,
    pub executable: bool,
    pub unchanged: bool,
    pub chunked: Option<ChunkedFile>,
}

#[derive(Clone, Debug)]
pub struct ScanResult {
    pub folder_id: FolderId,
    pub files: Vec<ScannedFile>,
    pub deleted_paths: Vec<String>,
    pub case_collisions: Vec<(String, String)>,
    pub homedriveignore_content: Option<String>,
}

/// Normalize a path relative to `root` into a canonical POSIX `/` NFC UTF-8 string.
pub fn canonicalize_rel_path(root: &Path, abs: &Path) -> Result<String> {
    let rel = abs
        .strip_prefix(root)
        .map_err(|_| HomeDriveError::InvalidPath(format!("{} not under {}", abs.display(), root.display())))?;
    let mut parts = Vec::new();
    for comp in rel.components() {
        match comp {
            Component::Normal(os) => {
                let s = os
                    .to_str()
                    .ok_or_else(|| HomeDriveError::InvalidPath("non-UTF8 filename".into()))?;
                parts.push(s.nfc().collect::<String>());
            }
            Component::CurDir => {}
            _ => {
                return Err(HomeDriveError::InvalidPath(format!(
                    "disallowed path component in {}",
                    rel.display()
                )));
            }
        }
    }
    let joined = parts.join("/");
    validate_rel_path(&joined)?;
    Ok(joined)
}

/// Validate a canonical relative path against path traversal and illegal segments.
pub fn validate_rel_path(rel_path: &str) -> Result<()> {
    if rel_path.is_empty()
        || rel_path.starts_with('/')
        || rel_path.contains('\0')
        || rel_path.contains('\\')
    {
        return Err(HomeDriveError::InvalidPath(rel_path.to_string()));
    }
    for seg in rel_path.split('/') {
        if seg.is_empty() || seg == "." || seg == ".." {
            return Err(HomeDriveError::InvalidPath(rel_path.to_string()));
        }
    }
    Ok(())
}

/// Detect case-insensitive path collisions (e.g. `Readme.md` vs `README.md`) for cross-OS safety.
pub fn detect_case_collisions(paths: &[String]) -> Vec<(String, String)> {
    let mut seen: HashMap<String, String> = HashMap::new();
    let mut collisions = Vec::new();
    for p in paths {
        let lower = p.to_lowercase();
        if let Some(first) = seen.get(&lower) {
            if first != p {
                collisions.push((first.clone(), p.clone()));
            }
        } else {
            seen.insert(lower, p.clone());
        }
    }
    collisions
}

/// Incrementally scan an attached folder using `.gitignore` + `.homedriveignore` rules.
pub fn scan_folder(
    root: &Path,
    folder_id: FolderId,
    db: &CatalogDb,
    catalog_homedriveignore: Option<&str>,
) -> Result<ScanResult> {
    if !root.is_dir() {
        return Err(HomeDriveError::NotFound(format!(
            "folder root does not exist: {}",
            root.display()
        )));
    }

    let matcher = IgnoreMatcher::from_folder(root, catalog_homedriveignore)?;
    let existing_states: HashMap<String, LocalFileState> = db
        .list_local_file_states(folder_id)?
        .into_iter()
        .map(|s| (s.rel_path.clone(), s))
        .collect();

    let hd_ignore_path = root.join(".homedriveignore");
    let homedriveignore_content = if hd_ignore_path.is_file() {
        fs::read_to_string(&hd_ignore_path).ok()
    } else {
        None
    };

    let mut files = Vec::new();
    let mut seen_paths = HashSet::new();
    walk_dir(
        root,
        root,
        &matcher,
        &existing_states,
        &mut files,
        &mut seen_paths,
    )?;

    let all_rel: Vec<String> = files.iter().map(|f| f.rel_path.clone()).collect();
    let case_collisions = detect_case_collisions(&all_rel);

    let mut deleted_paths: Vec<String> = existing_states
        .keys()
        .filter(|p| !seen_paths.contains(*p))
        .cloned()
        .collect();
    deleted_paths.sort();

    Ok(ScanResult {
        folder_id,
        files,
        deleted_paths,
        case_collisions,
        homedriveignore_content,
    })
}

fn walk_dir(
    root: &Path,
    dir: &Path,
    matcher: &IgnoreMatcher,
    existing_states: &HashMap<String, LocalFileState>,
    out: &mut Vec<ScannedFile>,
    seen: &mut HashSet<String>,
) -> Result<()> {
    let entries = match fs::read_dir(dir) {
        Ok(e) => e,
        Err(e) => {
            tracing::warn!(dir = %dir.display(), error = %e, "skipping unreadable directory");
            return Ok(());
        }
    };

    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        // Skip symlinks to prevent loops or escaping the watched folder
        if file_type.is_symlink() {
            continue;
        }
        let Ok(rel_path) = canonicalize_rel_path(root, &path) else {
            continue;
        };

        if file_type.is_dir() {
            // Note: we only prune a directory if ignored AND no force-include could live inside it;
            // to honor `.homedriveignore` force-includes like `!sub/file`, only skip `.homedrive-meta`
            // and prune ignored dirs when `.homedriveignore` doesn't exist or doesn't contain `!`.
            if rel_path == ".homedrive-meta" {
                continue;
            }
            if matcher.is_ignored(&rel_path, true) && !has_force_includes(root) {
                continue;
            }
            walk_dir(root, &path, matcher, existing_states, out, seen)?;
        } else if file_type.is_file() {
            if matcher.is_ignored(&rel_path, false) {
                continue;
            }
            let Ok(meta) = entry.metadata() else {
                continue;
            };
            let size = meta.len();
            let mtime_ms = system_time_to_ms(meta.modified().unwrap_or(UNIX_EPOCH));
            let executable = is_executable(&meta);

            seen.insert(rel_path.clone());

            let unchanged = existing_states
                .get(&rel_path)
                .map(|st| st.local_size == size && st.local_mtime_ms == mtime_ms)
                .unwrap_or(false);

            let chunked = if unchanged {
                None
            } else {
                Some(chunk_file(&path)?)
            };

            out.push(ScannedFile {
                rel_path,
                mtime_ms,
                size,
                executable,
                unchanged,
                chunked,
            });
        }
    }
    Ok(())
}

fn has_force_includes(root: &Path) -> bool {
    let p = root.join(".homedriveignore");
    if let Ok(content) = fs::read_to_string(p) {
        content
            .lines()
            .any(|l| l.trim_start().starts_with('!'))
    } else {
        false
    }
}

pub fn system_time_to_ms(t: SystemTime) -> i64 {
    t.duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

pub fn hash_file_quick(path: &Path) -> Result<(ChunkHash, u64, i64)> {
    let meta = fs::metadata(path)?;
    let size = meta.len();
    let mtime_ms = system_time_to_ms(meta.modified().unwrap_or(UNIX_EPOCH));
    let chunked = chunk_file(path)?;
    Ok((chunked.content_hash, size, mtime_ms))
}

#[cfg(unix)]
fn is_executable(meta: &fs::Metadata) -> bool {
    use std::os::unix::fs::PermissionsExt;
    meta.permissions().mode() & 0o111 != 0
}

#[cfg(not(unix))]
fn is_executable(_meta: &fs::Metadata) -> bool {
    false
}

/// Debounced filesystem watcher that signals `folder_id` changes after a 500ms quiet period
/// and verifies that modified files are not actively changing size.
pub struct FolderWatcher {
    _watcher: RecommendedWatcher,
    _task: tokio::task::JoinHandle<()>,
}

impl FolderWatcher {
    pub fn start(
        folder_id: FolderId,
        root: PathBuf,
        notify_tx: mpsc::UnboundedSender<FolderId>,
    ) -> Result<Self> {
        let (raw_tx, mut raw_rx) = mpsc::unbounded_channel::<Vec<PathBuf>>();

        let mut watcher = notify::recommended_watcher(move |res: notify::Result<Event>| {
            if let Ok(event) = res {
                if !event.paths.is_empty() {
                    let _ = raw_tx.send(event.paths);
                }
            }
        })
        .map_err(|e| HomeDriveError::Internal(format!("notify watcher init failed: {e}")))?;

        watcher
            .watch(&root, RecursiveMode::Recursive)
            .map_err(|e| HomeDriveError::Internal(format!("notify watch failed: {e}")))?;

        let task = tokio::spawn(async move {
            let debounce = Duration::from_millis(500);
            while let Some(mut dirty_paths) = raw_rx.recv().await {
                // Coalesce bursty filesystem events over the debounce window
                let sleep = tokio::time::sleep(debounce);
                tokio::pin!(sleep);
                loop {
                    tokio::select! {
                        maybe = raw_rx.recv() => {
                            match maybe {
                                Some(more) => dirty_paths.extend(more),
                                None => return,
                            }
                        }
                        _ = &mut sleep => break,
                    }
                }

                // Filter out our own temp files
                dirty_paths.retain(|p| {
                    p.file_name()
                        .and_then(|n| n.to_str())
                        .map(|n| !n.ends_with(".homedrive.tmp"))
                        .unwrap_or(true)
                });
                if dirty_paths.is_empty() {
                    continue;
                }

                // Write-stability check (ensure file sizes aren't still moving)
                let snap1: Vec<(PathBuf, Option<(u64, SystemTime)>)> = dirty_paths
                    .iter()
                    .take(16)
                    .map(|p| {
                        let m = fs::metadata(p)
                            .ok()
                            .map(|m| (m.len(), m.modified().unwrap_or(UNIX_EPOCH)));
                        (p.clone(), m)
                    })
                    .collect();

                tokio::time::sleep(Duration::from_millis(100)).await;

                let unstable = snap1.iter().any(|(p, prev)| {
                    let cur = fs::metadata(p)
                        .ok()
                        .map(|m| (m.len(), m.modified().unwrap_or(UNIX_EPOCH)));
                    cur != *prev
                });
                if unstable {
                    tokio::time::sleep(Duration::from_millis(300)).await;
                }

                if notify_tx.send(folder_id).is_err() {
                    return;
                }
            }
        });

        Ok(Self {
            _watcher: watcher,
            _task: task,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn validates_and_canonicalizes_paths() {
        let tmp = TempDir::new().unwrap();
        let p = tmp.path().join("src").join("main.rs");
        assert_eq!(canonicalize_rel_path(tmp.path(), &p).unwrap(), "src/main.rs");
        assert!(validate_rel_path("../etc/passwd").is_err());
        assert!(validate_rel_path("/abs/path").is_err());
        assert!(validate_rel_path("a\\b").is_err());
        assert!(validate_rel_path("a/b/c.txt").is_ok());
    }

    #[test]
    fn scans_with_gitignore_and_homedriveignore_override() {
        let tmp = TempDir::new().unwrap();
        let root = tmp.path();
        fs::write(root.join(".gitignore"), "*.log\n.env\n").unwrap();
        fs::write(root.join(".homedriveignore"), "!.env\n").unwrap();
        fs::write(root.join(".env"), "SECRET=123").unwrap();
        fs::write(root.join("debug.log"), "noise").unwrap();
        fs::write(root.join("notes.txt"), "hello").unwrap();

        let db = CatalogDb::open_in_memory().unwrap();
        let fid = uuid::Uuid::new_v4();
        let res = scan_folder(root, fid, &db, None).unwrap();

        let names: HashSet<String> = res.files.iter().map(|f| f.rel_path.clone()).collect();
        assert!(names.contains(".env"));
        assert!(names.contains("notes.txt"));
        assert!(!names.contains("debug.log"));
    }

    #[test]
    fn detects_case_collisions() {
        let cols = detect_case_collisions(&[
            "README.md".into(),
            "readme.md".into(),
            "src/lib.rs".into(),
        ]);
        assert_eq!(cols.len(), 1);
        assert_eq!(cols[0], ("README.md".into(), "readme.md".into()));
    }
}
