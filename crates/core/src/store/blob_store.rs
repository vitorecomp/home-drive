use crate::chunker::blake3_hash;
use crate::model::ChunkHash;
use crate::{HomeDriveError, Result};
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::RwLock;
use uuid::Uuid;

/// Magic header for stored blob files:
/// Byte 0..4: b"HDB1"
/// Byte 4: flags (0 = raw, 1 = zstd compressed)
/// Byte 5..9: u32 little-endian raw length
/// Byte 9..: payload
const BLOB_MAGIC: &[u8; 4] = b"HDB1";
const FLAG_RAW: u8 = 0;
const FLAG_ZSTD: u8 = 1;
const HEADER_LEN: usize = 9;

#[derive(Clone, Debug)]
pub struct BlobMetadata {
    pub hash: ChunkHash,
    pub raw_size: u64,
    pub stored_size: u64,
    pub compressed: bool,
}

/// Content-addressed blob store inside the peer's reserved space or server data directory.
pub struct BlobStore {
    root: RwLock<PathBuf>,
    quota_bytes: AtomicU64,
    used_bytes: AtomicU64,
}

impl BlobStore {
    /// Open or initialize a blob store at `root` with a storage cap `quota_bytes`.
    /// Passing `u64::MAX` means unlimited (capped only by filesystem free space).
    pub fn open(root: PathBuf, quota_bytes: u64) -> Result<Self> {
        fs::create_dir_all(root.join("blobs"))?;
        fs::create_dir_all(root.join("tmp"))?;

        let marker = root.join(".homedrive-store.json");
        if !marker.exists() {
            let _ = fs::write(&marker, b"{\"version\":1,\"format\":\"homedrive-blob-store\"}\n");
        }

        // Clean stale tmp files from crashes
        if let Ok(entries) = fs::read_dir(root.join("tmp")) {
            for e in entries.flatten() {
                let _ = fs::remove_file(e.path());
            }
        }

        let used = scan_disk_usage(&root.join("blobs"));

        Ok(Self {
            root: RwLock::new(root),
            quota_bytes: AtomicU64::new(quota_bytes),
            used_bytes: AtomicU64::new(used),
        })
    }

    pub fn root(&self) -> PathBuf {
        self.root.read().unwrap().clone()
    }

    pub fn quota_bytes(&self) -> u64 {
        self.quota_bytes.load(Ordering::Relaxed)
    }

    pub fn set_quota_bytes(&self, quota_bytes: u64) {
        self.quota_bytes.store(quota_bytes, Ordering::Relaxed);
    }

    pub fn used_bytes(&self) -> u64 {
        self.used_bytes.load(Ordering::Relaxed)
    }

    pub fn free_bytes(&self) -> u64 {
        let quota = self.quota_bytes();
        let used = self.used_bytes();
        quota.saturating_sub(used)
    }

    /// Relocate the blob store root directory (migrating existing blobs if possible).
    pub fn relocate(&self, new_root: PathBuf) -> Result<()> {
        let old_root = self.root();
        if old_root == new_root {
            return Ok(());
        }
        fs::create_dir_all(new_root.join("blobs"))?;
        fs::create_dir_all(new_root.join("tmp"))?;

        // Copy existing blobs to new root
        copy_dir_recursive(&old_root.join("blobs"), &new_root.join("blobs"))?;

        {
            let mut guard = self.root.write().unwrap();
            *guard = new_root.clone();
        }
        let used = scan_disk_usage(&new_root.join("blobs"));
        self.used_bytes.store(used, Ordering::Relaxed);
        Ok(())
    }

    pub fn blob_path(&self, hash: &ChunkHash) -> PathBuf {
        let root = self.root.read().unwrap();
        blob_path_for_root(&root, hash)
    }

    pub fn contains(&self, hash: &ChunkHash) -> bool {
        self.blob_path(hash).is_file()
    }

    /// Store raw chunk bytes verified against `expected_hash`.
    /// If `enforce_quota` is true and adding the blob would exceed quota, returns `QuotaExceeded`.
    pub fn put(&self, expected_hash: ChunkHash, raw: &[u8], enforce_quota: bool) -> Result<BlobMetadata> {
        let actual = blake3_hash(raw);
        if actual != expected_hash {
            return Err(HomeDriveError::IntegrityMismatch {
                expected: expected_hash.to_hex(),
                actual: actual.to_hex(),
            });
        }

        let target = self.blob_path(&expected_hash);
        if target.is_file() {
            let stored_size = fs::metadata(&target)?.len();
            return Ok(BlobMetadata {
                hash: expected_hash,
                raw_size: raw.len() as u64,
                stored_size,
                compressed: false,
            });
        }

        let (flag, payload): (u8, Vec<u8>) = if should_try_compress(raw) {
            match zstd::bulk::compress(raw, 3) {
                Ok(comp) if (comp.len() as u64) * 100 < (raw.len() as u64) * 95 => (FLAG_ZSTD, comp),
                _ => (FLAG_RAW, raw.to_vec()),
            }
        } else {
            (FLAG_RAW, raw.to_vec())
        };

        let stored_size = (HEADER_LEN + payload.len()) as u64;
        if enforce_quota && self.used_bytes() + stored_size > self.quota_bytes() {
            return Err(HomeDriveError::QuotaExceeded {
                needed: stored_size,
                free: self.free_bytes(),
            });
        }

        let root = self.root();
        let tmp_path = root.join("tmp").join(format!("{}.tmp", Uuid::new_v4()));
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }

        {
            let mut f = File::create(&tmp_path)?;
            f.write_all(BLOB_MAGIC)?;
            f.write_all(&[flag])?;
            f.write_all(&(raw.len() as u32).to_le_bytes())?;
            f.write_all(&payload)?;
            f.sync_data()?;
        }

        fs::rename(&tmp_path, &target)?;
        self.used_bytes.fetch_add(stored_size, Ordering::Relaxed);

        Ok(BlobMetadata {
            hash: expected_hash,
            raw_size: raw.len() as u64,
            stored_size,
            compressed: flag == FLAG_ZSTD,
        })
    }

    /// Read and integrity-verify raw bytes for `hash`.
    pub fn get(&self, hash: &ChunkHash) -> Result<Vec<u8>> {
        let path = self.blob_path(hash);
        if !path.is_file() {
            return Err(HomeDriveError::BlobNotFound(hash.to_hex()));
        }

        let mut data = Vec::new();
        File::open(&path)?.read_to_end(&mut data)?;
        if data.len() < HEADER_LEN || &data[0..4] != BLOB_MAGIC {
            return Err(HomeDriveError::IntegrityMismatch {
                expected: hash.to_hex(),
                actual: "corrupt-blob-header".to_string(),
            });
        }

        let flag = data[4];
        let raw_len = u32::from_le_bytes([data[5], data[6], data[7], data[8]]) as usize;
        let payload = &data[HEADER_LEN..];

        let raw = match flag {
            FLAG_RAW => payload.to_vec(),
            FLAG_ZSTD => zstd::bulk::decompress(payload, raw_len.max(1024))
                .map_err(|e| HomeDriveError::Internal(format!("zstd decompress failed: {e}")))?,
            other => {
                return Err(HomeDriveError::Internal(format!(
                    "unknown blob compression flag {other}"
                )));
            }
        };

        let actual = blake3_hash(&raw);
        if actual != *hash {
            return Err(HomeDriveError::IntegrityMismatch {
                expected: hash.to_hex(),
                actual: actual.to_hex(),
            });
        }

        Ok(raw)
    }

    /// Delete a blob from disk, returning the freed stored bytes (0 if not present).
    pub fn delete(&self, hash: &ChunkHash) -> Result<u64> {
        let path = self.blob_path(hash);
        if !path.is_file() {
            return Ok(0);
        }
        let len = fs::metadata(&path)?.len();
        fs::remove_file(&path)?;
        self.used_bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                Some(cur.saturating_sub(len))
            })
            .ok();
        Ok(len)
    }

    /// List all chunk hashes currently stored on disk.
    pub fn list_hashes(&self) -> Vec<ChunkHash> {
        let root = self.root();
        let mut out = Vec::new();
        collect_hashes(&root.join("blobs"), &mut out);
        out
    }

    /// Reconcile `used_bytes` directly from disk.
    pub fn recalculate_usage(&self) -> u64 {
        let root = self.root();
        let used = scan_disk_usage(&root.join("blobs"));
        self.used_bytes.store(used, Ordering::Relaxed);
        used
    }
}

fn blob_path_for_root(root: &Path, hash: &ChunkHash) -> PathBuf {
    let hex_str = hash.to_hex();
    root.join("blobs")
        .join(&hex_str[0..2])
        .join(&hex_str[2..4])
        .join(format!("{hex_str}.blob"))
}

fn should_try_compress(raw: &[u8]) -> bool {
    if raw.len() < 128 {
        return false;
    }
    // Skip common already-compressed magic headers (JPEG, PNG, ZIP, GZIP, ZSTD, MP4/ISO, 7z, PDF)
    let skip = raw.starts_with(&[0xFF, 0xD8, 0xFF])
        || raw.starts_with(&[0x89, b'P', b'N', b'G'])
        || raw.starts_with(b"PK\x03\x04")
        || raw.starts_with(&[0x1F, 0x8B])
        || raw.starts_with(&[0x28, 0xB5, 0x2F, 0xFD])
        || raw.starts_with(&[0x37, 0x7A, 0xBC, 0xAF])
        || (raw.len() > 8 && &raw[4..8] == b"ftyp");
    !skip
}

fn scan_disk_usage(dir: &Path) -> u64 {
    let mut total = 0u64;
    let Ok(entries) = fs::read_dir(dir) else {
        return 0;
    };
    for e in entries.flatten() {
        let p = e.path();
        if p.is_dir() {
            total += scan_disk_usage(&p);
        } else if let Ok(m) = e.metadata() {
            total += m.len();
        }
    }
    total
}

fn collect_hashes(dir: &Path, out: &mut Vec<ChunkHash>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for e in entries.flatten() {
        let p = e.path();
        if p.is_dir() {
            collect_hashes(&p, out);
        } else if let Some(stem) = p.file_stem().and_then(|s| s.to_str()) {
            if let Ok(h) = ChunkHash::from_hex(stem) {
                out.push(h);
            }
        }
    }
}

fn copy_dir_recursive(src: &Path, dst: &Path) -> Result<()> {
    if !src.is_dir() {
        return Ok(());
    }
    fs::create_dir_all(dst)?;
    for entry in fs::read_dir(src)? {
        let entry = entry?;
        let p = entry.path();
        let target = dst.join(entry.file_name());
        if p.is_dir() {
            copy_dir_recursive(&p, &target)?;
        } else if !target.exists() {
            fs::copy(&p, &target)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn put_get_delete_and_compression_roundtrip() {
        let tmp = TempDir::new().unwrap();
        let store = BlobStore::open(tmp.path().to_path_buf(), 10 * 1024 * 1024).unwrap();

        // Compressible text payload
        let text = "hello home-drive repeated text ".repeat(500);
        let hash = blake3_hash(text.as_bytes());
        let meta = store.put(hash, text.as_bytes(), true).unwrap();
        assert!(meta.compressed);
        assert!(meta.stored_size < meta.raw_size);
        assert!(store.contains(&hash));

        let read_back = store.get(&hash).unwrap();
        assert_eq!(read_back, text.as_bytes());

        let freed = store.delete(&hash).unwrap();
        assert_eq!(freed, meta.stored_size);
        assert_eq!(store.used_bytes(), 0);
        assert!(!store.contains(&hash));
    }

    #[test]
    fn enforces_quota_and_integrity() {
        let tmp = TempDir::new().unwrap();
        let store = BlobStore::open(tmp.path().to_path_buf(), 50).unwrap();

        let data = vec![0xAA; 100];
        let wrong_hash = blake3_hash(b"different");
        assert!(matches!(
            store.put(wrong_hash, &data, false),
            Err(HomeDriveError::IntegrityMismatch { .. })
        ));

        let high_entropy: Vec<u8> = (0..100).map(|i| (i as u8).wrapping_mul(37).wrapping_add(13)).collect();
        let h = blake3_hash(&high_entropy);
        assert!(matches!(
            store.put(h, &high_entropy, true),
            Err(HomeDriveError::QuotaExceeded { .. })
        ));
    }
}
