//! The append-only log: numbered segment files of checksummed frames, grouped into commits.
//!
//! A frame is `length u32, crc32 u32, type u8, payload`; the checksum covers type and payload.
//! A commit is written with one write call and counts only once its last frame, COMMIT, is whole.
//! COMMIT holds the last record id, the number of frames before it, how much of the file was synced
//! when it was written, which tells an unfinished write from later damage, and a hash of what every
//! frame before it is, which tells this log from any other and a frame from what damage made of it.
//! A segment is never changed once the next one exists.

use crate::error::{Result, StoreError};
use std::fs::{self, File, OpenOptions};
use std::path::{Path, PathBuf};

pub(crate) const FRAME: usize = 9;
/// A frame's type with its complement in the upper half, so that no changed bit makes one type another.
pub(crate) const fn kind(n: u8) -> u8 {
    n | (n ^ 15) << 4
}
pub(crate) const COMMIT: u8 = kind(7);
/// Items, chunks and blobs: a damaged one costs what needs it, and nothing else.
pub(crate) const CONTENT: [u8; 3] = [kind(1), kind(2), kind(6)];
const COMMIT_LEN: usize = 28;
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
    /// Pieces of content in the log that no longer match their checksums.
    pub damaged_content: u64,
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
    /// How much of the newest segment is known to be on the disk.
    synced: u64,
    /// The end of the newest segment when nothing in it was left to say as synced.
    said_to: u64,
    unsynced: u32,
    sync_every: u32,
    unsynced_bytes: u64,
    /// Set when a write or sync failed in a way that leaves the file's state unknown.
    lost: Option<String>,
    /// A hash of what every frame up to `off` is.
    pub chain: u64,
    /// A place in the log that the index knows to be on the disk.
    pub known: (usize, u64),
}

/// A whole commit, as a replay hands it on.
pub(crate) struct Whole<'a> {
    pub segment: usize,
    pub end: u64,
    pub last_id: u64,
    pub chain: u64,
    /// Where content of it is damaged and was left out.
    pub left_out: &'a [Loc],
}

/// What a COMMIT frame says.
struct Said {
    last_id: u64,
    frames: usize,
    synced: u64,
    chain: u64,
}

impl Said {
    fn read(p: &[u8]) -> Option<Self> {
        let u = |at: usize| Some(u64::from_le_bytes(p.get(at..at + 8)?.try_into().ok()?));
        (p.len() == COMMIT_LEN).then_some(())?;
        Some(Said { last_id: u(0)?, frames: u32::from_le_bytes(p[8..12].try_into().ok()?) as usize, synced: u(12)?, chain: u(20)? })
    }
}

/// What the chain takes of a frame: its length, type and checksum.
fn told(frames: &mut Vec<u8>, header: &[u8], sum: [u8; 4]) {
    frames.extend_from_slice(&header[..4]);
    frames.push(header[8]);
    frames.extend_from_slice(&sum);
}

/// The chain after one more commit of these frames.
fn link(chain: u64, frames: &[u8]) -> u64 {
    let mut h = xxhash_rust::xxh3::Xxh3::new();
    h.update(&chain.to_le_bytes());
    h.update(frames);
    h.digest()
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
        let mut log = Log { dir: dir.into(), segments, off: 0, sealed_bytes: 0, segment_bytes, synced: 0, said_to: 0, unsynced: 0, sync_every: SYNC_EVERY, unsynced_bytes: 0, lost: None, chain: 0, known: (0, 0) };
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
        self.synced = 0;
        self.said_to = 0;
        Ok(())
    }

    /// How many commits may wait for a sync; an import, which starts over if it is cut off, needs none on the way.
    pub fn sync_every(&mut self, commits: u32) {
        self.sync_every = commits;
    }

    pub fn size(&self) -> u64 {
        self.sealed_bytes + self.off
    }

    pub fn synced(&self) -> (usize, u64) {
        (self.segments.len(), self.synced)
    }

    pub fn segment(&self) -> usize {
        self.segments.len()
    }

    pub fn holds_segment(&self, n: usize) -> bool {
        n >= 1 && n <= self.segments.len()
    }

    pub fn reaches(&self, segment: usize, off: u64) -> bool {
        self.holds_segment(segment) && self.segments[segment - 1].metadata().is_ok_and(|m| m.len() >= off)
    }

    fn commit_at(&self, segment: usize, off: u64) -> Option<Said> {
        let at = off.checked_sub((FRAME + COMMIT_LEN) as u64)?;
        match self.read((segment as u64) << 32 | at) {
            Ok((COMMIT, p)) => Said::read(&p),
            _ => None,
        }
    }

    /// Whether the commit that ends at this place is this one, after the very same log.
    pub fn commit_ends_at(&self, segment: usize, off: u64, last_id: u64, chain: u64) -> bool {
        self.commit_at(segment, off).is_some_and(|c| (c.last_id, c.chain) == (last_id, chain))
    }

    fn chain_at(&self, segment: usize, off: u64) -> Result<u64> {
        let (segment, off) = match (segment, off) {
            (1, 0) => return Ok(0),
            (n, 0) => (n - 1, self.segments[n - 2].metadata()?.len()),
            place => place,
        };
        let c = self.commit_at(segment, off).ok_or_else(|| StoreError::Corruption(format!("no commit ends at {off} of {}", Self::segment_path(&self.dir, segment).display())))?;
        Ok(c.chain)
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
        let mut end = [0u8; COMMIT_LEN];
        end[..8].copy_from_slice(&last_id.to_le_bytes());
        end[8..12].copy_from_slice(&batch.frames.to_le_bytes());
        end[12..20].copy_from_slice(&self.synced.to_le_bytes());
        let mut frames = Vec::with_capacity(batch.frames as usize * 9);
        let mut at = 0;
        while at < batch.buf.len() {
            let header = &batch.buf[at..at + FRAME];
            told(&mut frames, header, header[4..8].try_into().expect("four bytes"));
            at += FRAME + u32::from_le_bytes(batch.buf[at..at + 4].try_into().expect("four bytes")) as usize;
        }
        let chain = link(self.chain, &frames);
        end[20..].copy_from_slice(&chain.to_le_bytes());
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
        self.chain = chain;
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
            self.synced = self.off;
        }
        Ok(())
    }

    /// Syncs, then says so in the log with an empty commit: later damage to anything before it is known as damage.
    /// Returns whether there was anything to say.
    pub fn sync_and_say_so(&mut self, last_id: u64) -> Result<bool> {
        self.sync()?;
        if self.off == self.said_to {
            return Ok(false);
        }
        let mut b = self.batch()?;
        self.commit(&mut b, last_id)?;
        self.said_to = self.off;
        Ok(true)
    }

    /// Hands every whole commit after a place to `each`. A newest segment that ends in an unfinished
    /// write is cut back to its last whole commit. Damage to what had been synced is never cut:
    /// a frame of `content` that no longer matches its checksum is left out, and whatever needed it
    /// says so when read; damage to anything else refuses the store.
    pub fn replay(&mut self, segment: usize, off: u64, content: &[u8], mut each: impl FnMut(&[(u8, Loc, &[u8])], &Whole) -> Result<()>) -> Result<Option<(u64, u64)>> {
        let last = self.segments.len();
        self.chain = self.chain_at(segment, off)?;
        // A process that died may have left the end with the system only, and what is read here is built upon.
        full_sync(&self.segments[last - 1])?;
        // Whether the last commit says that everything before it is synced.
        let mut said = self.commit_at(segment, off).is_some_and(|c| c.frames == 0 && c.synced + (FRAME + COMMIT_LEN) as u64 == off);
        for n in segment..=last {
            let file = self.segments[n - 1].try_clone()?;
            let size = file.metadata()?.len();
            let start = if n == segment { off } else { 0 };
            let (mut good, mut pos) = (start, start);
            let mut win: Vec<u8> = Vec::new();
            let mut win_at = start;
            // Frames of the commit being read, as ranges of the window; the window grows to hold them all.
            let mut frames: Vec<(u8, u64, usize)> = Vec::new();
            // Where the checked part of a damaged segment begins to be known as synced, once asked.
            let mut settled: Option<u64> = (n < last).then_some(u64::MAX);
            let mut left_out: Vec<Loc> = Vec::new();
            let mut seen: Vec<u8> = Vec::new();
            // The same, if it was a damaged piece's checksum that changed and not the piece.
            let mut or_so: Vec<u8> = Vec::new();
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
                let sum: [u8; 4] = win[i + 4..i + 8].try_into().expect("four bytes");
                let found = crc(kind, payload).to_le_bytes();
                if sum != found {
                    let known = match settled {
                        Some(k) => k,
                        None => *settled.insert(self.synced_past(n, pos)?),
                    };
                    if pos >= known || !content.contains(&kind) {
                        break;
                    }
                    tracing::warn!(segment = n, at = pos, "a damaged piece of content in the log was left out; what needs it can't be read");
                    left_out.push((n as u64) << 32 | pos);
                    told(&mut seen, &win[i..i + FRAME], sum);
                    told(&mut or_so, &win[i..i + FRAME], found);
                    pos += need as u64;
                    continue;
                }
                pos += need as u64;
                if kind != COMMIT {
                    told(&mut seen, &win[i..i + FRAME], sum);
                    told(&mut or_so, &win[i..i + FRAME], sum);
                    frames.push((kind, pos - need as u64, need - FRAME));
                    continue;
                }
                let Some(commit) = Said::read(payload).filter(|c| c.frames == frames.len() + left_out.len() && [&seen, &or_so].iter().any(|s| link(self.chain, s) == c.chain)) else {
                    pos -= need as u64;
                    break;
                };
                said = commit.frames == 0 && commit.synced == pos - need as u64;
                self.chain = commit.chain;
                seen.clear();
                or_so.clear();
                let view: Vec<(u8, Loc, &[u8])> = frames
                    .iter()
                    .map(|&(k, at, len)| {
                        let i = (at - win_at) as usize + FRAME;
                        (k, (n as u64) << 32 | at, &win[i..i + len])
                    })
                    .collect();
                each(&view, &Whole { segment: n, end: pos, last_id: commit.last_id, chain: commit.chain, left_out: &left_out })?;
                left_out.clear();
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
                if self.synced_past(n, good)? > good {
                    return Err(StoreError::Corruption(format!(
                        "{} is damaged at {pos}, in a part that had been synced; refusing to open, since cutting it off would lose what follows",
                        Self::segment_path(&self.dir, n).display()
                    )));
                }
                if n == 1 && good == 0 {
                    return Err(StoreError::Corruption(format!("{} has no whole commit at its start; nothing was changed", Self::segment_path(&self.dir, n).display())));
                }
                self.keep_cut(n, good, size)?;
                self.segments[n - 1].set_len(good)?;
                full_sync(&self.segments[n - 1])?;
                (self.off, self.synced) = (good, good);
                return Ok(Some((self.sealed_bytes + good, size - good)));
            }
            if n == last {
                (self.off, self.synced) = (good, good);
                self.said_to = if said { good } else { 0 };
            }
        }
        Ok(None)
    }

    /// How much of a segment is known to have been synced, by any whole commit after a place or by the index.
    fn synced_past(&self, n: usize, from: u64) -> Result<u64> {
        let mut most = if self.known.0 == n { self.known.1 } else { 0 };
        self.commits_after(n, from, |p| most = most.max(Said::read(p).map_or(0, |c| c.synced)))?;
        Ok(most)
    }

    /// Finds whole COMMIT frames wherever they are: past damage, frames can't be followed one by one.
    fn commits_after(&self, n: usize, from: u64, mut found: impl FnMut(&[u8])) -> Result<()> {
        let file = &self.segments[n - 1];
        let size = file.metadata()?.len();
        let whole = FRAME + COMMIT_LEN;
        let mut at = from;
        while at + whole as u64 <= size {
            let mut b = vec![0u8; (size - at).min(16 << 20) as usize];
            let got = read_some(file, &mut b, at)?;
            for i in 0..got.saturating_sub(whole - 1) {
                let f = &b[i..i + whole];
                if f[8] == COMMIT && f[..4] == (COMMIT_LEN as u32).to_le_bytes() && f[4..8] == crc(COMMIT, &f[FRAME..]).to_le_bytes() {
                    found(&f[FRAME..]);
                }
            }
            at += (got.saturating_sub(whole - 1)).max(1) as u64;
        }
        Ok(())
    }

    /// Writes that were never acknowledged as synced are dropped, but a whole commit among them is
    /// kept beside the log, since only a lost sync could make it matter.
    fn keep_cut(&self, n: usize, good: u64, size: u64) -> Result<()> {
        let mut commits = 0;
        self.commits_after(n, good, |_| commits += 1)?;
        if commits > 0 {
            let mut b = vec![0u8; (size - good) as usize];
            let got = read_some(&self.segments[n - 1], &mut b, good)?;
            fs::write(self.dir.join(format!("cut-{n:06}-{good}")), &b[..got])?;
        }
        Ok(())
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
