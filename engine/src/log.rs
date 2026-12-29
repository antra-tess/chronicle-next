//! The append-only log: numbered segment files of checksummed frames, grouped into commits.
//!
//! A frame is `length u32, crc32 u32, type u8, payload`; the checksum covers type and payload.
//! A commit is written with one write call and counts only once its last frame, COMMIT, is whole.
//! A segment is never changed once the next one exists.

use crate::error::{Result, StoreError};
use std::fs::{self, File, OpenOptions};
use std::path::{Path, PathBuf};

pub(crate) const FRAME: usize = 9;
pub(crate) const COMMIT: u8 = 7;
const SYNC_EVERY: u32 = 100;
const SYNC_BYTES: u64 = 64 << 20;

/// Where a frame starts: segment number in the high half, offset in the low.
pub(crate) type Loc = u64;

#[derive(Clone, Debug)]
pub struct RecoveryReport {
    pub truncated_at: u64,
    pub dropped_bytes: u64,
    pub valid_records: u64,
    pub unregistered_states: Vec<(String, u64)>,
    pub undecodable_state_updates: u64,
    pub updates_on_missing_branches: u64,
}

/// The frames of one commit being put together. Its place in the log is known from the start,
/// so a frame can name another of the same commit.
pub(crate) struct Batch {
    base: Loc,
    pub buf: Vec<u8>,
    pub frames: u32,
}

impl Batch {
    pub fn add(&mut self, kind: u8, payload: &[u8]) -> Loc {
        let at = self.base + self.buf.len() as u64;
        self.buf.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        self.buf.extend_from_slice(&crc(kind, payload).to_le_bytes());
        self.buf.push(kind);
        self.buf.extend_from_slice(payload);
        self.frames += 1;
        at
    }
}

fn crc(kind: u8, payload: &[u8]) -> u32 {
    let mut h = crc32fast::Hasher::new();
    h.update(&[kind]);
    h.update(payload);
    h.finalize()
}

pub(crate) struct Log {
    dir: PathBuf,
    segments: Vec<File>,
    /// End of the last whole commit in the newest segment.
    pub off: u64,
    sealed_bytes: u64,
    segment_bytes: u64,
    unsynced: u32,
    sync_every: u32,
    unsynced_bytes: u64,
    /// Set when a write or sync failed in a way that leaves the file's state unknown.
    lost: Option<String>,
}

fn full_sync(f: &File) -> std::io::Result<()> {
    f.sync_all()
}

impl Log {
    pub fn segment_path(dir: &Path, n: usize) -> PathBuf {
        dir.join(format!("log-{n:06}"))
    }

    pub fn open(dir: &Path, segment_bytes: u64) -> Result<Self> {
        let mut segments = Vec::new();
        loop {
            let path = Self::segment_path(dir, segments.len() + 1);
            match OpenOptions::new().read(true).write(true).open(&path) {
                Ok(f) => segments.push(f),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => break,
                Err(e) => return Err(e.into()),
            }
        }
        if let Some(extra) = fs::read_dir(dir)?.filter_map(|e| e.ok()?.file_name().into_string().ok()).find(|n| {
            n.strip_prefix("log-").and_then(|n| n.parse::<usize>().ok()).is_some_and(|n| n > segments.len())
        }) {
            return Err(StoreError::Corruption(format!(
                "{} holds {extra} but not {}, which comes before it",
                dir.display(),
                Self::segment_path(dir, segments.len() + 1).display()
            )));
        }
        let mut log = Log { dir: dir.into(), segments, off: 0, sealed_bytes: 0, segment_bytes, unsynced: 0, sync_every: SYNC_EVERY, unsynced_bytes: 0, lost: None };
        if log.segments.is_empty() {
            log.add_segment()?;
        }
        for f in &log.segments[..log.segments.len() - 1] {
            log.sealed_bytes += f.metadata()?.len();
        }
        Ok(log)
    }

    fn add_segment(&mut self) -> Result<()> {
        let path = Self::segment_path(&self.dir, self.segments.len() + 1);
        let f = OpenOptions::new().read(true).write(true).create_new(true).open(&path)?;
        #[cfg(unix)]
        File::open(&self.dir)?.sync_all()?;
        self.sealed_bytes += self.off;
        self.segments.push(f);
        self.off = 0;
        Ok(())
    }

    /// How many commits may wait for a sync; an import, which starts over if it is cut off, needs none on the way.
    pub fn sync_every(&mut self, commits: u32) {
        self.sync_every = commits;
    }

    pub fn size(&self) -> u64 {
        self.sealed_bytes + self.off
    }

    pub fn segment(&self) -> usize {
        self.segments.len()
    }

    pub fn holds_segment(&self, n: usize) -> bool {
        n >= 1 && n <= self.segments.len()
    }

    /// Whether a commit frame naming `last_id` ends at this place.
    pub fn commit_ends_at(&self, segment: usize, off: u64, last_id: u64) -> bool {
        let Some(at) = off.checked_sub(FRAME as u64 + 12) else { return false };
        self.holds_segment(segment)
            && matches!(self.read((segment as u64) << 32 | at), Ok((COMMIT, p)) if p.len() == 12 && p[..8] == last_id.to_le_bytes())
    }

    pub fn read(&self, loc: Loc) -> Result<(u8, Vec<u8>)> {
        let (seg, off) = ((loc >> 32) as usize, loc & 0xffff_ffff);
        let file = self.segments.get(seg.wrapping_sub(1)).ok_or_else(|| StoreError::Corruption(format!("no log file {seg}")))?;
        let mut buf = vec![0u8; 2048];
        let got = read_some(file, &mut buf, off)?;
        if got < FRAME {
            return Err(StoreError::Corruption(format!("no record at {off} in log file {seg}")));
        }
        let len = u32::from_le_bytes(buf[..4].try_into().expect("four bytes")) as usize;
        let want = u32::from_le_bytes(buf[4..8].try_into().expect("four bytes"));
        if FRAME + len > got {
            let size = file.metadata()?.len();
            if off + (FRAME + len) as u64 > size {
                return Err(StoreError::Corruption(format!("the record at {off} in log file {seg} runs past the file's end")));
            }
            buf.resize(FRAME + len, 0);
            if read_some(file, &mut buf[got..], off + got as u64)? < FRAME + len - got {
                return Err(StoreError::Corruption(format!("the record at {off} in log file {seg} can't be read whole")));
            }
        }
        let kind = buf[8];
        buf.truncate(FRAME + len);
        buf.drain(..FRAME);
        let found = crc(kind, &buf);
        if found != want {
            return Err(StoreError::ChecksumMismatch { expected: want, got: found });
        }
        Ok((kind, buf))
    }

    pub fn batch(&mut self) -> Result<Batch> {
        if let Some(why) = &self.lost {
            return Err(StoreError::DurabilityLost(format!("{why}. Open the store again to see what it holds")));
        }
        if self.off >= self.segment_bytes {
            self.sync()?;
            self.add_segment()?;
        }
        Ok(Batch { base: (self.segments.len() as u64) << 32 | self.off, buf: Vec::with_capacity(1024), frames: 0 })
    }

    /// Writes the batch and its COMMIT frame. Nothing of it counts unless all of it is there.
    pub fn commit(&mut self, batch: &mut Batch, last_id: u64) -> Result<()> {
        let mut end = [0u8; 12];
        end[..8].copy_from_slice(&last_id.to_le_bytes());
        end[8..].copy_from_slice(&batch.frames.to_le_bytes());
        let body = batch.buf.len();
        batch.add(COMMIT, &end);
        let file = self.segments.last().expect("a log has a segment");
        if let Err(e) = write_all(file, &batch.buf, self.off) {
            // Part of it may have landed; an open would cut that off, and so does this.
            let landed = file.metadata().map_or(true, |m| m.len() > self.off);
            if let Err(cut) = if landed { file.set_len(self.off) } else { Ok(()) } {
                self.lost = Some(format!("a write to the log failed ({e}), and cutting it off failed too ({cut})"));
            }
            return Err(e.into());
        }
        self.off += batch.buf.len() as u64;
        self.unsynced += 1;
        self.unsynced_bytes += batch.buf.len() as u64;
        batch.buf.truncate(body);
        if self.unsynced >= self.sync_every || self.unsynced_bytes >= SYNC_BYTES {
            // The commit stands either way; a failure here refuses the writes after it.
            let _ = self.sync();
        }
        Ok(())
    }

    pub fn sync(&mut self) -> Result<()> {
        if let Some(why) = &self.lost {
            return Err(StoreError::DurabilityLost(why.clone()));
        }
        if self.unsynced > 0 {
            if let Err(e) = full_sync(self.segments.last().expect("a log has a segment")) {
                let why = format!("an fsync of the log failed ({e}): the last {} commit(s) may not be on the disk", self.unsynced);
                self.lost = Some(why.clone());
                return Err(StoreError::DurabilityLost(why));
            }
            self.unsynced = 0;
            self.unsynced_bytes = 0;
        }
        Ok(())
    }

    /// Hands every whole commit after a place to `each`, then cuts a broken end off the newest segment.
    pub fn replay(&mut self, segment: usize, off: u64, mut each: impl FnMut(&[(u8, Loc, &[u8])], usize, u64) -> Result<()>) -> Result<Option<(u64, u64)>> {
        let last = self.segments.len();
        for n in segment..=last {
            let file = self.segments[n - 1].try_clone()?;
            let size = file.metadata()?.len();
            let start = if n == segment { off } else { 0 };
            let (mut good, mut pos) = (start, start);
            let mut win: Vec<u8> = Vec::new();
            let mut win_at = start;
            // Frames of the commit being read, as ranges of the window; the window grows to hold them all.
            let mut frames: Vec<(u8, u64, usize)> = Vec::new();
            loop {
                let have = |win: &Vec<u8>, at: u64, n: usize| at + n as u64 <= win_at + win.len() as u64;
                let mut need = FRAME;
                if have(&win, pos, FRAME) {
                    let i = (pos - win_at) as usize;
                    need = FRAME + u32::from_le_bytes(win[i..i + 4].try_into().expect("four bytes")) as usize;
                }
                if !have(&win, pos, need) {
                    if pos + need as u64 > size {
                        break;
                    }
                    let len = (size - good).min(((pos - good) as usize + need).max(16 << 20) as u64) as usize;
                    win.resize(len, 0);
                    win_at = good;
                    if read_some(&file, &mut win, win_at)? < len {
                        return Err(StoreError::Corruption(format!("log file {n} changed while it was read")));
                    }
                    continue;
                }
                let i = (pos - win_at) as usize;
                let kind = win[i + 8];
                let payload = &win[i + FRAME..i + need];
                if u32::from_le_bytes(win[i + 4..i + 8].try_into().expect("four bytes")) != crc(kind, payload) {
                    break;
                }
                pos += need as u64;
                if kind != COMMIT {
                    frames.push((kind, pos - need as u64, need - FRAME));
                    continue;
                }
                let view: Vec<(u8, Loc, &[u8])> = frames
                    .iter()
                    .map(|&(k, at, len)| {
                        let i = (at - win_at) as usize + FRAME;
                        (k, (n as u64) << 32 | at, &win[i..i + len])
                    })
                    .collect();
                each(&view, n, pos)?;
                frames.clear();
                good = pos;
            }
            if good < size {
                if n < last {
                    return Err(StoreError::Corruption(format!(
                        "{} is damaged at {good}, and later log files follow it; refusing to open",
                        Self::segment_path(&self.dir, n).display()
                    )));
                }
                self.segments[n - 1].set_len(good)?;
                full_sync(&self.segments[n - 1])?;
                self.off = good;
                return Ok(Some((self.sealed_bytes + good, size - good)));
            }
            if n == last {
                self.off = good;
            }
        }
        Ok(None)
    }
}

#[cfg(unix)]
fn read_some(f: &File, buf: &mut [u8], off: u64) -> std::io::Result<usize> {
    use std::os::unix::fs::FileExt;
    let mut n = 0;
    while n < buf.len() {
        match f.read_at(&mut buf[n..], off + n as u64) {
            Ok(0) => break,
            Ok(k) => n += k,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(n)
}

#[cfg(unix)]
fn write_all(f: &File, buf: &[u8], off: u64) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    f.write_all_at(buf, off)
}

#[cfg(windows)]
fn read_some(f: &File, buf: &mut [u8], off: u64) -> std::io::Result<usize> {
    use std::os::windows::fs::FileExt;
    let mut n = 0;
    while n < buf.len() {
        match f.seek_read(&mut buf[n..], off + n as u64) {
            Ok(0) => break,
            Ok(k) => n += k,
            Err(e) => return Err(e),
        }
    }
    Ok(n)
}

#[cfg(windows)]
fn write_all(f: &File, buf: &[u8], off: u64) -> std::io::Result<()> {
    use std::os::windows::fs::FileExt;
    let mut n = 0;
    while n < buf.len() {
        n += f.seek_write(&buf[n..], off + n as u64)?;
    }
    Ok(())
}
