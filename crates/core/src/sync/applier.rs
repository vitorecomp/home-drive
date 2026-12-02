use crate::chunker::blake3_hash;
use crate::model::{ChunkHash, ChunkRef, FileManifest, FolderId};
use crate::store::{BlobStore, CatalogDb};
use crate::sync::scanner::{hash_file_quick, validate_rel_path};
use crate::{HomeDriveError, Result};
use std::fs::{self, File};
use std::future::Future;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use uuid::Uuid;

/// Abstraction for fetching raw chunk bytes from local live folders, local blob store, or remote peers.
pub trait ChunkSource: Send + Sync {
    fn fetch_chunk<'a>(
        &'a self,
        hash: ChunkHash,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>>> + Send + 'a>>;
}

/// Local-only chunk source: checks `BlobStore` first, then reads directly from local live folders
/// (zero double-storage on the origin peer).
#[derive(Clone)]
pub struct LocalChunkSource {
    pub db: CatalogDb,
    pub blobs: Arc<BlobStore>,
}

impl LocalChunkSource {
    pub fn new(db: CatalogDb, blobs: Arc<BlobStore>) -> Self {
        Self { db, blobs }
    }

    pub fn get_local(&self, hash: ChunkHash) -> Result<Vec<u8>> {
        if self.blobs.contains(&hash) {
            return self.blobs.get(&hash);
        }
        if let Some((local_root, rel_path, offset, length)) =
            self.db.find_local_live_chunk_source(&hash)?
        {
            let full_path = Path::new(&local_root).join(&rel_path);
            if full_path.is_file() {
                let mut f = File::open(&full_path)?;
                f.seek(SeekFrom::Start(offset))?;
                let mut buf = vec![0u8; length as usize];
                f.read_exact(&mut buf)?;
                let actual = blake3_hash(&buf);
                if actual == hash {
                    return Ok(buf);
                }
            }
        }
        Err(HomeDriveError::BlobNotFound(hash.to_hex()))
    }
}

impl ChunkSource for LocalChunkSource {
    fn fetch_chunk<'a>(
        &'a self,
        hash: ChunkHash,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>>> + Send + 'a>> {
        Box::pin(async move { self.get_local(hash) })
    }
}

/// Reassemble all chunks into a contiguous byte buffer (used for text diffing or small restores).
pub async fn read_chunks_to_vec(
    chunks: &[ChunkRef],
    expected_full_hash: ChunkHash,
    source: &dyn ChunkSource,
) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    let mut hasher = blake3::Hasher::new();
    for cref in chunks {
        let bytes = source.fetch_chunk(cref.hash).await?;
        if blake3_hash(&bytes) != cref.hash {
            return Err(HomeDriveError::IntegrityMismatch {
                expected: cref.hash.to_hex(),
                actual: blake3_hash(&bytes).to_hex(),
            });
        }
        hasher.update(&bytes);
        out.extend_from_slice(&bytes);
    }
    let full = ChunkHash(*hasher.finalize().as_bytes());
    if full != expected_full_hash {
        return Err(HomeDriveError::IntegrityMismatch {
            expected: expected_full_hash.to_hex(),
            actual: full.to_hex(),
        });
    }
    Ok(out)
}

/// Safely materialize `manifest` into `root` without ever overwriting an unexpected local edit.
/// - Writes to `.name.<uuid>.homedrive.tmp` in the **same directory** to guarantee atomic rename (no EXDEV).
/// - Verifies chunk hashes and full-file BLAKE3 hash.
/// - Re-checks local disk file immediately before rename against `expected_local_hash`:
///   if the disk file mutated concurrently, aborts and returns `HomeDriveError::Conflict`.
pub async fn apply_remote_file(
    root: &Path,
    manifest: &FileManifest,
    expected_local_hash: Option<ChunkHash>,
    source: &dyn ChunkSource,
) -> Result<()> {
    validate_rel_path(&manifest.rel_path)?;
    let target = root.join(&manifest.rel_path);

    if manifest.deleted {
        if target.is_file() {
            if let Some(exp) = expected_local_hash {
                let (disk_hash, _, _) = hash_file_quick(&target)?;
                if disk_hash != exp {
                    return Err(HomeDriveError::Conflict(format!(
                        "local file {} mutated before delete apply",
                        manifest.rel_path
                    )));
                }
            } else {
                return Err(HomeDriveError::Conflict(format!(
                    "unexpected local file {} exists before delete apply",
                    manifest.rel_path
                )));
            }
            fs::remove_file(&target)?;
        }
        return Ok(());
    }

    let parent = target
        .parent()
        .ok_or_else(|| HomeDriveError::InvalidPath(manifest.rel_path.clone()))?;
    fs::create_dir_all(parent)?;

    let file_name = target
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("file");
    let tmp_path = parent.join(format!(".{}.{}.homedrive.tmp", file_name, Uuid::new_v4().simple()));

    let write_res: Result<()> = async {
        let mut f = File::create(&tmp_path)?;
        let mut full_hasher = blake3::Hasher::new();

        for cref in &manifest.chunks {
            let bytes = source.fetch_chunk(cref.hash).await?;
            let actual = blake3_hash(&bytes);
            if actual != cref.hash {
                return Err(HomeDriveError::IntegrityMismatch {
                    expected: cref.hash.to_hex(),
                    actual: actual.to_hex(),
                });
            }
            full_hasher.update(&bytes);
            f.write_all(&bytes)?;
        }

        let actual_full = ChunkHash(*full_hasher.finalize().as_bytes());
        if actual_full != manifest.content_hash {
            return Err(HomeDriveError::IntegrityMismatch {
                expected: manifest.content_hash.to_hex(),
                actual: actual_full.to_hex(),
            });
        }
        f.sync_all()?;
        Ok(())
    }
    .await;

    if let Err(e) = write_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(e);
    }

    #[cfg(unix)]
    if manifest.executable {
        use std::os::unix::fs::PermissionsExt;
        if let Ok(meta) = fs::metadata(&tmp_path) {
            let mut perms = meta.permissions();
            perms.set_mode(perms.mode() | 0o111);
            let _ = fs::set_permissions(&tmp_path, perms);
        }
    }

    // Pre-rename race guard: ensure the target file wasn't modified concurrently on disk!
    if target.is_file() {
        let (disk_hash, _, _) = hash_file_quick(&target)?;
        match expected_local_hash {
            Some(exp) if exp == disk_hash => {}
            _ if disk_hash == manifest.content_hash => {
                // Already identical on disk
                let _ = fs::remove_file(&tmp_path);
                return Ok(());
            }
            _ => {
                let _ = fs::remove_file(&tmp_path);
                return Err(HomeDriveError::Conflict(format!(
                    "local file {} mutated before atomic apply",
                    manifest.rel_path
                )));
            }
        }
    }

    fs::rename(&tmp_path, &target)?;
    Ok(())
}

/// Write chunks to an arbitrary destination file path safely (never overwrites differing existing file).
pub async fn write_chunks_to_path(
    dest: &Path,
    chunks: &[ChunkRef],
    expected_full_hash: ChunkHash,
    allow_overwrite: bool,
    source: &dyn ChunkSource,
) -> Result<()> {
    if dest.is_file() && !allow_overwrite {
        let (disk_hash, _, _) = hash_file_quick(dest)?;
        if disk_hash != expected_full_hash {
            return Err(HomeDriveError::Conflict(format!(
                "destination already exists with different content: {}",
                dest.display()
            )));
        }
        return Ok(());
    }

    if let Some(parent) = dest.parent() {
        fs::create_dir_all(parent)?;
    }

    let file_name = dest.file_name().and_then(|n| n.to_str()).unwrap_or("file");
    let tmp_path = dest
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join(format!(".{}.{}.homedrive.tmp", file_name, Uuid::new_v4().simple()));

    let write_res: Result<()> = async {
        let mut f = File::create(&tmp_path)?;
        let mut full_hasher = blake3::Hasher::new();
        for cref in chunks {
            let bytes = source.fetch_chunk(cref.hash).await?;
            if blake3_hash(&bytes) != cref.hash {
                return Err(HomeDriveError::IntegrityMismatch {
                    expected: cref.hash.to_hex(),
                    actual: blake3_hash(&bytes).to_hex(),
                });
            }
            full_hasher.update(&bytes);
            f.write_all(&bytes)?;
        }
        let full = ChunkHash(*full_hasher.finalize().as_bytes());
        if full != expected_full_hash {
            return Err(HomeDriveError::IntegrityMismatch {
                expected: expected_full_hash.to_hex(),
                actual: full.to_hex(),
            });
        }
        f.sync_all()?;
        Ok(())
    }
    .await;

    if let Err(e) = write_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(e);
    }

    fs::rename(&tmp_path, dest)?;
    Ok(())
}

/// Detached One-time Download of a folder snapshot from the catalog into `dest_dir`.
/// Does NOT create a `local_attachments` entry and never overwrites pre-existing differing files.
pub async fn download_folder_snapshot(
    db: &CatalogDb,
    folder_id: FolderId,
    dest_dir: &Path,
    source: &dyn ChunkSource,
) -> Result<usize> {
    fs::create_dir_all(dest_dir)?;
    let files = db.list_files_in_folder(folder_id, false)?;
    let mut downloaded = 0usize;
    for manifest in files {
        validate_rel_path(&manifest.rel_path)?;
        let dest = dest_dir.join(&manifest.rel_path);
        write_chunks_to_path(&dest, &manifest.chunks, manifest.content_hash, false, source).await?;
        downloaded += 1;
    }
    Ok(downloaded)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chunker::chunk_bytes;
    use crate::model::{PeerId, VersionVector};
    use tempfile::TempDir;

    #[tokio::test]
    async fn applier_aborts_if_local_file_mutated_before_rename() {
        let tmp = TempDir::new().unwrap();
        let blobs = Arc::new(BlobStore::open(tmp.path().join("blobs"), 10 * 1024 * 1024).unwrap());
        let db = CatalogDb::open_in_memory().unwrap();

        let v1_bytes = b"version 1";
        let v1_hash = blake3_hash(v1_bytes);

        let v2_bytes = b"version 2 from remote";
        let v2_chunked = chunk_bytes(v2_bytes).unwrap();
        blobs
            .put(v2_chunked.chunks[0].hash, v2_bytes, true)
            .unwrap();

        let work_dir = tmp.path().join("work");
        fs::create_dir_all(&work_dir).unwrap();
        // Suppose user mutated disk file to v1_mutated concurrently
        fs::write(work_dir.join("doc.txt"), b"local concurrent edit").unwrap();

        let manifest = FileManifest {
            folder_id: Uuid::new_v4(),
            rel_path: "doc.txt".into(),
            version: VersionVector::new(),
            content_hash: v2_chunked.content_hash,
            size: v2_chunked.size,
            chunks: v2_chunked.chunks,
            mtime_ms: 2000,
            executable: false,
            deleted: false,
            updated_by: PeerId([2u8; 32]),
            updated_at_ms: 2000,
        };

        let src = LocalChunkSource::new(db, blobs);
        let res = apply_remote_file(&work_dir, &manifest, Some(v1_hash), &src).await;
        assert!(matches!(res, Err(HomeDriveError::Conflict(_))));
        // Local file MUST remain untouched!
        assert_eq!(
            fs::read(work_dir.join("doc.txt")).unwrap(),
            b"local concurrent edit"
        );
    }
}
