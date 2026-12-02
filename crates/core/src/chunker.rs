use crate::model::{ChunkHash, ChunkRef};
use crate::Result;
use fastcdc::v2020::StreamCDC;
use std::fs::File;
use std::io::{BufReader, Read};
use std::path::Path;

/// Files <= 4 MiB are stored as a single BLAKE3 blob to minimize metadata overhead.
pub const WHOLE_FILE_THRESHOLD: u64 = 4 * 1024 * 1024;

/// FastCDC chunk sizing for files > 4 MiB.
pub const CDC_MIN_SIZE: u32 = 256 * 1024;
pub const CDC_AVG_SIZE: u32 = 1024 * 1024;
pub const CDC_MAX_SIZE: u32 = 4 * 1024 * 1024;

#[derive(Clone, Debug)]
pub struct ChunkedFile {
    pub content_hash: ChunkHash,
    pub size: u64,
    pub chunks: Vec<ChunkRef>,
}

/// Hash and chunk a file on disk using hybrid whole-file / FastCDC chunking.
pub fn chunk_file(path: &Path) -> Result<ChunkedFile> {
    let meta = std::fs::metadata(path)?;
    let file_size = meta.len();

    if file_size == 0 {
        let empty_hash = ChunkHash(*blake3::hash(&[]).as_bytes());
        return Ok(ChunkedFile {
            content_hash: empty_hash,
            size: 0,
            chunks: vec![ChunkRef {
                hash: empty_hash,
                offset: 0,
                length: 0,
            }],
        });
    }

    if file_size <= WHOLE_FILE_THRESHOLD {
        let mut file = File::open(path)?;
        let mut buf = Vec::with_capacity(file_size as usize);
        file.read_to_end(&mut buf)?;
        let hash = ChunkHash(*blake3::hash(&buf).as_bytes());
        return Ok(ChunkedFile {
            content_hash: hash,
            size: buf.len() as u64,
            chunks: vec![ChunkRef {
                hash,
                offset: 0,
                length: buf.len() as u32,
            }],
        });
    }

    let file = File::open(path)?;
    let reader = BufReader::new(file);
    chunk_stream_cdc(reader)
}

/// Hash and chunk an in-memory byte slice using the same hybrid policy.
pub fn chunk_bytes(data: &[u8]) -> Result<ChunkedFile> {
    let size = data.len() as u64;
    if size <= WHOLE_FILE_THRESHOLD {
        let hash = ChunkHash(*blake3::hash(data).as_bytes());
        return Ok(ChunkedFile {
            content_hash: hash,
            size,
            chunks: vec![ChunkRef {
                hash,
                offset: 0,
                length: data.len() as u32,
            }],
        });
    }

    chunk_stream_cdc(data)
}

fn chunk_stream_cdc<R: Read>(reader: R) -> Result<ChunkedFile> {
    let cdc = StreamCDC::new(reader, CDC_MIN_SIZE, CDC_AVG_SIZE, CDC_MAX_SIZE);
    let mut full_hasher = blake3::Hasher::new();
    let mut chunks = Vec::new();
    let mut total_size = 0u64;

    for chunk_res in cdc {
        let chunk = chunk_res.map_err(|e| std::io::Error::other(e.to_string()))?;
        full_hasher.update(&chunk.data);
        let chunk_hash = ChunkHash(*blake3::hash(&chunk.data).as_bytes());
        chunks.push(ChunkRef {
            hash: chunk_hash,
            offset: chunk.offset,
            length: chunk.length as u32,
        });
        total_size += chunk.length as u64;
    }

    let content_hash = ChunkHash(*full_hasher.finalize().as_bytes());
    Ok(ChunkedFile {
        content_hash,
        size: total_size,
        chunks,
    })
}

/// Compute BLAKE3 hash of raw bytes.
pub fn blake3_hash(data: &[u8]) -> ChunkHash {
    ChunkHash(*blake3::hash(data).as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use std::io::Write;
    use tempfile::NamedTempFile;

    fn deterministic_data(len: usize) -> Vec<u8> {
        let mut out = Vec::with_capacity(len);
        let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
        for _ in 0..len {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            out.push((state >> 33) as u8);
        }
        out
    }

    #[test]
    fn hybrid_boundaries_zero_one_and_four_mib() {
        // 0 bytes
        let c0 = chunk_bytes(&[]).unwrap();
        assert_eq!(c0.size, 0);
        assert_eq!(c0.chunks.len(), 1);
        assert_eq!(c0.chunks[0].length, 0);
        assert_eq!(c0.content_hash, c0.chunks[0].hash);

        // 1 byte
        let c1 = chunk_bytes(&[0xAB]).unwrap();
        assert_eq!(c1.size, 1);
        assert_eq!(c1.chunks.len(), 1);
        assert_eq!(c1.content_hash, c1.chunks[0].hash);

        // Exactly 4 MiB -> single chunk
        let data_4m = deterministic_data(WHOLE_FILE_THRESHOLD as usize);
        let c4 = chunk_bytes(&data_4m).unwrap();
        assert_eq!(c4.size, WHOLE_FILE_THRESHOLD);
        assert_eq!(c4.chunks.len(), 1);
        assert_eq!(c4.content_hash, c4.chunks[0].hash);

        // 4 MiB + 1 byte -> FastCDC multi-chunk
        let mut data_4m1 = data_4m;
        data_4m1.push(0x42);
        let c4p = chunk_bytes(&data_4m1).unwrap();
        assert_eq!(c4p.size, WHOLE_FILE_THRESHOLD + 1);
        assert!(c4p.chunks.len() > 1, "expected multi-chunk CDC above 4 MiB");

        // Verify reassembly matches original bytes & hash
        let mut reassembled = Vec::with_capacity(data_4m1.len());
        for cref in &c4p.chunks {
            let slice = &data_4m1[cref.offset as usize..(cref.offset as usize + cref.length as usize)];
            assert_eq!(blake3_hash(slice), cref.hash);
            reassembled.extend_from_slice(slice);
        }
        assert_eq!(reassembled, data_4m1);
        assert_eq!(blake3_hash(&reassembled), c4p.content_hash);
    }

    #[test]
    fn fastcdc_deduplicates_shifted_large_file() {
        let original = deterministic_data(10 * 1024 * 1024);
        let mut shifted = Vec::with_capacity(original.len() + 123);
        shifted.extend_from_slice(&[0xEE; 123]);
        shifted.extend_from_slice(&original);

        let c_orig = chunk_bytes(&original).unwrap();
        let c_shift = chunk_bytes(&shifted).unwrap();

        let orig_hashes: HashSet<ChunkHash> = c_orig.chunks.iter().map(|c| c.hash).collect();
        let shared = c_shift
            .chunks
            .iter()
            .filter(|c| orig_hashes.contains(&c.hash))
            .count();

        assert!(
            shared >= c_orig.chunks.len() / 2,
            "expected substantial chunk reuse on shifted 10 MiB file, got {shared}/{}",
            c_orig.chunks.len()
        );
    }

    #[test]
    fn chunk_file_matches_chunk_bytes() {
        let data = deterministic_data(5 * 1024 * 1024);
        let mut tmp = NamedTempFile::new().unwrap();
        tmp.write_all(&data).unwrap();
        tmp.flush().unwrap();

        let from_file = chunk_file(tmp.path()).unwrap();
        let from_bytes = chunk_bytes(&data).unwrap();
        assert_eq!(from_file.content_hash, from_bytes.content_hash);
        assert_eq!(from_file.chunks, from_bytes.chunks);
    }
}
