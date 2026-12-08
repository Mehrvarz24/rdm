//! Selective download from inside a remote ZIP archive.
//!
//! Uses HTTP range requests only: fetch the tail of the file to find the
//! End Of Central Directory, fetch the central directory, list entries,
//! then extract one chosen entry by fetching just its local header + its
//! compressed byte range. Supports stored (0) and deflate (8) entries.
//! ZIP64 archives (sizes/offsets stored as 0xFFFFFFFF placeholders) are
//! not supported.

use crate::engine::Engine;
use anyhow::{anyhow, Context, Result};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

const EOCD_SIG: u32 = 0x0605_4b50;
const CD_SIG: u32 = 0x0201_4b50;
const LOCAL_SIG: u32 = 0x0403_4b50;
/// EOCD record is 22 bytes + up to 64 KiB of comment.
const EOCD_MAX: u64 = 22 + 65536;

#[derive(Debug, Clone)]
pub struct ZipEntry {
    pub name: String,
    pub method: u16,
    pub compressed_size: u64,
    pub uncompressed_size: u64,
    pub local_header_offset: u64,
    /// CRC-32 of the uncompressed data, from the central directory
    /// (v2.4.3): extraction verifies it — a range splice or a
    /// truncating proxy used to produce a silently corrupt file.
    pub crc32: u32,
}

/// Minimal CRC-32 (IEEE) hasher — the `zip` crate is only used for
/// its reader elsewhere; extraction verifies checksums itself.
struct Crc32 {
    state: u32,
}

const CRC_TABLE: [u32; 256] = {
    let mut t = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        let mut c = i as u32;
        let mut k = 0;
        while k < 8 {
            c = if c & 1 != 0 {
                0xEDB8_8320 ^ (c >> 1)
            } else {
                c >> 1
            };
            k += 1;
        }
        t[i] = c;
        i += 1;
    }
    t
};

impl Crc32 {
    fn new() -> Self {
        Self { state: 0xFFFF_FFFF }
    }
    fn update(&mut self, data: &[u8]) {
        let mut c = self.state;
        for &b in data {
            c = CRC_TABLE[((c ^ u32::from(b)) & 0xFF) as usize] ^ (c >> 8);
        }
        self.state = c;
    }
    fn finalize(&self) -> u32 {
        self.state ^ 0xFFFF_FFFF
    }
}

/// A writer that counts bytes and accumulates their CRC-32 while
/// streaming through to the inner writer.
struct CrcWriter<W: Write> {
    inner: W,
    crc: Crc32,
    written: u64,
}

impl<W: Write> CrcWriter<W> {
    fn new(inner: W) -> Self {
        Self {
            inner,
            crc: Crc32::new(),
            written: 0,
        }
    }
}

impl<W: Write> Write for CrcWriter<W> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = self.inner.write(buf)?;
        self.crc.update(&buf[..n]);
        self.written += n as u64;
        Ok(n)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

impl ZipEntry {
    pub fn is_dir(&self) -> bool {
        self.name.ends_with('/')
    }
}

fn u16le(b: &[u8], off: usize) -> u16 {
    u16::from_le_bytes([b[off], b[off + 1]])
}
fn u32le(b: &[u8], off: usize) -> u32 {
    u32::from_le_bytes([b[off], b[off + 1], b[off + 2], b[off + 3]])
}

/// GET bytes [start, end] (inclusive) and require a 206 response
/// whose Content-Range starts exactly at `start` (v2.4.3: archive
/// parsing is positional — a body starting anywhere else would be
/// parsed as the wrong structure or spliced into the wrong file).
/// The whole fetch is bounded by a 30 s timeout; the old code could
/// wait on a silent server forever.
async fn get_range(engine: &Engine, url: &str, start: u64, end: u64) -> Result<Vec<u8>> {
    let fetch = async {
        let resp = engine
            .client()
            .get(url)
            .header(reqwest::header::RANGE, format!("bytes={}-{}", start, end))
            .send()
            .await
            .context("range request failed")?;
        if resp.status() != reqwest::StatusCode::PARTIAL_CONTENT {
            return Err(anyhow!(
                "server did not honour range request (status {})",
                resp.status()
            ));
        }
        let cr = resp
            .headers()
            .get(reqwest::header::CONTENT_RANGE)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| {
                let span = s.trim().strip_prefix("bytes ")?.split('/').next()?;
                let (a, b) = span.split_once('-')?;
                Some((a.trim().parse::<u64>().ok()?, b.trim().parse::<u64>().ok()?))
            });
        let body = resp.bytes().await?.to_vec();
        match cr {
            Some((a, b)) => {
                if a != start || b > end || body.len() as u64 != b - a + 1 {
                    return Err(anyhow!(
                        "range response span {}-{} does not match request {}-{}",
                        a,
                        b,
                        start,
                        end
                    ));
                }
            }
            None => {
                return Err(anyhow!(
                    "range response without Content-Range cannot be trusted for archive parsing"
                ));
            }
        }
        Ok(body)
    };
    tokio::time::timeout(std::time::Duration::from_secs(30), fetch)
        .await
        .context("range request timed out")?
}

/// List the entries of a remote ZIP file using two range requests
/// (archive tail + central directory).
pub async fn list(engine: &Engine, url: &str) -> Result<Vec<ZipEntry>> {
    let (total_opt, ranges, _) = engine.probe(url).await?;
    let total = total_opt.ok_or_else(|| anyhow!("cannot determine remote file size"))?;
    if !ranges {
        return Err(anyhow!("server does not support range requests"));
    }
    if total < 22 {
        return Err(anyhow!("file too small to be a ZIP"));
    }

    // 1. Tail of the archive -> locate the EOCD record.
    let tail_len = total.min(EOCD_MAX);
    let tail = get_range(engine, url, total - tail_len, total - 1).await?;
    let mut eocd: Option<usize> = None;
    if tail.len() >= 22 {
        for i in (0..=tail.len() - 22).rev() {
            if u32le(&tail, i) == EOCD_SIG {
                // Audit fix (2026-12-07): the EOCD's own comment must
                // run exactly to the end of the file — otherwise this
                // "signature" is just bytes inside a comment or
                // trailing garbage, not the real record.
                let comment_len = u16le(&tail, i + 20) as usize;
                if i + 22 + comment_len == tail.len() {
                    eocd = Some(i);
                    break;
                }
            }
        }
    }
    let eocd = eocd.ok_or_else(|| anyhow!("End Of Central Directory not found (not a ZIP?)"))?;
    let count = u16le(&tail, eocd + 10) as usize;
    let cd_size = u32le(&tail, eocd + 12) as u64;
    let cd_offset = u32le(&tail, eocd + 16) as u64;
    if cd_size == u32::MAX as u64 || cd_offset == u32::MAX as u64 {
        return Err(anyhow!("ZIP64 archives are not supported"));
    }
    // An empty ZIP has no central directory to fetch — and asking for
    // the range [cd_offset, cd_offset - 1] underflows (audit fix).
    if count == 0 || cd_size == 0 {
        return Ok(Vec::new());
    }

    // 2. Central directory -> parse entries.
    let cd = get_range(engine, url, cd_offset, cd_offset + cd_size - 1).await?;
    let mut entries = Vec::with_capacity(count);
    let mut p = 0usize;
    while p + 46 <= cd.len() {
        if u32le(&cd, p) != CD_SIG {
            break;
        }
        let method = u16le(&cd, p + 10);
        let crc32 = u32le(&cd, p + 16);
        let comp = u32le(&cd, p + 20) as u64;
        let uncomp = u32le(&cd, p + 24) as u64;
        let name_len = u16le(&cd, p + 28) as usize;
        let extra_len = u16le(&cd, p + 30) as usize;
        let comment_len = u16le(&cd, p + 32) as usize;
        let local_off = u32le(&cd, p + 42) as u64;
        if comp == u32::MAX as u64 || uncomp == u32::MAX as u64 || local_off == u32::MAX as u64 {
            return Err(anyhow!("ZIP64 archives are not supported"));
        }
        let name_start = p + 46;
        let name_end = name_start + name_len;
        if name_end > cd.len() {
            break;
        }
        let name = String::from_utf8_lossy(&cd[name_start..name_end]).into_owned();
        entries.push(ZipEntry {
            name,
            method,
            compressed_size: comp,
            uncompressed_size: uncomp,
            local_header_offset: local_off,
            crc32,
        });
        p = name_end + extra_len + comment_len;
    }
    // Audit fix: a truncated central directory used to return a
    // partial listing as if it were complete. The EOCD declared the
    // entry count — anything short of it is an error, not a listing.
    if entries.len() != count {
        return Err(anyhow!(
            "central directory truncated ({} of {} entries parsed)",
            entries.len(),
            count
        ));
    }
    Ok(entries)
}

/// Extract a single entry from a remote ZIP into `out_dir`, fetching only
/// the entry's local header and its compressed data range. Returns the
/// written file path.
pub async fn extract(
    engine: &Engine,
    url: &str,
    entry: &ZipEntry,
    out_dir: &Path,
) -> Result<PathBuf> {
    if entry.is_dir() {
        return Err(anyhow!("entry is a directory"));
    }
    // Local header: 30 fixed bytes + name + extra. Fetch generously, then
    // parse the real lengths.
    let head = get_range(
        engine,
        url,
        entry.local_header_offset,
        entry.local_header_offset + 30 + 4096 - 1,
    )
    .await?;
    if head.len() < 30 || u32le(&head, 0) != LOCAL_SIG {
        return Err(anyhow!("bad local file header"));
    }
    let name_len = u16le(&head, 26) as u64;
    let extra_len = u16le(&head, 28) as u64;
    let data_start = entry.local_header_offset + 30 + name_len + extra_len;
    // v2.4.3 offset clamp: the computed data start must lie inside
    // the header bytes actually fetched — a corrupt or hostile local
    // header could otherwise point the data range anywhere.
    if 30 + name_len + extra_len > head.len() as u64 {
        return Err(anyhow!("local file header is truncated"));
    }

    let data = if entry.compressed_size == 0 {
        Vec::new()
    } else {
        get_range(
            engine,
            url,
            data_start,
            data_start + entry.compressed_size - 1,
        )
        .await?
    };

    // Audit fix: never trust the declared uncompressed size for an
    // unbounded allocation or an unbounded in-memory read (a hostile
    // ZIP header could claim terabytes). Cap the entry size outright
    // and bound the decompression stream to the declared size + 1.
    const MAX_ENTRY_UNCOMPRESSED: u64 = 2 * 1024 * 1024 * 1024;
    if entry.uncompressed_size > MAX_ENTRY_UNCOMPRESSED {
        return Err(anyhow!(
            "entry too large to extract ({} bytes)",
            entry.uncompressed_size
        ));
    }

    // Sanitize the entry name against path traversal: keep only safe
    // relative components.
    let mut rel = PathBuf::new();
    for comp in Path::new(&entry.name).components() {
        if let std::path::Component::Normal(c) = comp {
            rel.push(c);
        }
    }
    if rel.as_os_str().is_empty() {
        return Err(anyhow!("entry has no usable file name"));
    }
    let out = out_dir.join(rel);
    // Audit fix (2026-12-07): two entries can sanitize to the same
    // path ("a/b.txt" and "a//b.txt"); the second extraction used to
    // silently overwrite the first. Mirror the engine's auto-rename.
    let out = if out.exists() {
        let stem = out
            .file_stem()
            .map(|s| s.to_string_lossy().into_owned())
            .unwrap_or_default();
        let ext = out.extension().map(|s| s.to_string_lossy().into_owned());
        let parent = out.parent().map(|p| p.to_path_buf());
        let mut chosen = None;
        for n in 1..1000u32 {
            let name = match &ext {
                Some(e) => format!("{} ({}).{}", stem, n, e),
                None => format!("{} ({})", stem, n),
            };
            let cand = match &parent {
                Some(p) => p.join(name),
                None => PathBuf::from(name),
            };
            if !cand.exists() {
                chosen = Some(cand);
                break;
            }
        }
        chosen.unwrap_or(out)
    } else {
        out
    };
    if let Some(parent) = out.parent() {
        std::fs::create_dir_all(parent)?;
    }
    write_entry_data(&data, entry, &out)?;
    Ok(out)
}

/// Stream an entry's bytes to `out` — decompressing on the fly for
/// deflate entries — verifying the written size AND the central
/// directory's CRC-32 (v2.4.3). The old code buffered the whole
/// decompressed entry in memory and never checked the CRC, so a
/// spliced or truncated range produced a silently corrupt file.
/// On any failure the partial output is deleted.
fn write_entry_data(data: &[u8], entry: &ZipEntry, out: &Path) -> Result<()> {
    let file = std::fs::File::create(out)?;
    let mut w = CrcWriter::new(std::io::BufWriter::new(file));
    let result = (|| -> Result<()> {
        match entry.method {
            0 => {
                w.write_all(data)?;
            }
            8 => {
                let dec = flate2::read::DeflateDecoder::new(&data[..]);
                let mut limited = dec.take(entry.uncompressed_size + 1);
                std::io::copy(&mut limited, &mut w)
                    .context("deflate decompression failed")?;
            }
            m => return Err(anyhow!("unsupported compression method {}", m)),
        }
        w.flush()?;
        if w.written != entry.uncompressed_size {
            return Err(anyhow!(
                "size mismatch after extraction ({} != {})",
                w.written,
                entry.uncompressed_size
            ));
        }
        let crc = w.crc.finalize();
        if crc != entry.crc32 {
            return Err(anyhow!(
                "CRC-32 mismatch after extraction (computed {:08x}, archive says {:08x})",
                crc,
                entry.crc32
            ));
        }
        Ok(())
    })();
    if let Err(e) = result {
        drop(w);
        let _ = std::fs::remove_file(out);
        return Err(e);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn crc_of(data: &[u8]) -> u32 {
        let mut c = Crc32::new();
        c.update(data);
        c.finalize()
    }

    #[test]
    fn crc32_matches_known_vectors() {
        assert_eq!(crc_of(b""), 0);
        assert_eq!(crc_of(b"123456789"), 0xCBF4_3926);
        assert_eq!(
            crc_of(b"The quick brown fox jumps over the lazy dog"),
            0x414F_A339
        );
    }

    fn entry(method: u16, plain: &[u8], crc: u32) -> ZipEntry {
        ZipEntry {
            name: "f.bin".to_string(),
            method,
            compressed_size: 0,
            uncompressed_size: plain.len() as u64,
            local_header_offset: 0,
            crc32: crc,
        }
    }

    #[test]
    fn write_entry_data_verifies_crc() {
        let dir = std::env::temp_dir().join(format!("rdm-zip-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let plain = b"hello zip world".to_vec();
        // Stored, correct CRC → written.
        let out = dir.join("ok.bin");
        write_entry_data(&plain, &entry(0, &plain, crc_of(&plain)), &out).unwrap();
        assert_eq!(std::fs::read(&out).unwrap(), plain);
        // Stored, WRONG CRC → error and no file left behind.
        let out2 = dir.join("bad.bin");
        let r = write_entry_data(&plain, &entry(0, &plain, 0xDEAD_BEEF), &out2);
        assert!(r.is_err());
        assert!(!out2.exists(), "corrupt extraction must be deleted");
        // Deflate round-trip.
        let mut enc = flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::fast());
        enc.write_all(&plain).unwrap();
        let comp = enc.finish().unwrap();
        let out3 = dir.join("def.bin");
        write_entry_data(&comp, &entry(8, &plain, crc_of(&plain)), &out3).unwrap();
        assert_eq!(std::fs::read(&out3).unwrap(), plain);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// Convenience: list + extract by entry name.
pub async fn extract_by_name(
    engine: &Engine,
    url: &str,
    name: &str,
    out_dir: &Path,
) -> Result<PathBuf> {
    let entries = list(engine, url).await?;
    let entry = entries
        .iter()
        .find(|e| e.name == name)
        .ok_or_else(|| anyhow!("entry not found in archive: {}", name))?;
    extract(engine, url, entry, out_dir).await
}
