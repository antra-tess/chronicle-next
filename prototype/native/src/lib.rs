use std::{fs::File, os::fd::AsRawFd, slice};
extern "C" { fn fcntl(fd: i32, cmd: i32, ...) -> i32; fn fsync(fd: i32) -> i32; }
/// Real durability: F_FULLFSYNC on macOS, fsync elsewhere.
#[no_mangle] pub extern "C" fn full_sync(fd: i32) -> i32 { unsafe { if cfg!(target_os = "macos") { fcntl(fd, 51) } else { fsync(fd) } } }
/// Content-defined chunks (gear hash) with blake3 of each. Writes end offsets (u32) and 32-byte hashes; returns the count.
#[no_mangle] pub unsafe extern "C" fn chunk(p: *const u8, n: usize, ends: *mut u32, hashes: *mut u8, cap: usize) -> i64 {
    static G: std::sync::OnceLock<[u32; 256]> = std::sync::OnceLock::new();
    let g = G.get_or_init(|| { let mut x = 0x9e3779b9u32; let mut t = [0; 256]; for v in t.iter_mut() { x ^= x << 13; x ^= x >> 17; x ^= x << 5; *v = x } t });
    let b = slice::from_raw_parts(p, n); let (min, max, mask) = (2048, 32768, 0x3ffc0000u32 | 0x40000000);
    let (mut s, mut k) = (0, 0);
    while s < n { let e = (s + max).min(n); let mut i = (s + min).min(n); let mut h = 0u32;
        while i < e { h = (h << 1).wrapping_add(g[b[i] as usize]); i += 1; if h & mask == 0 { break } }
        if k == cap { return -1 }
        *ends.add(k) = i as u32; std::ptr::copy_nonoverlapping(blake3::hash(&b[s..i]).as_bytes().as_ptr(), hashes.add(k * 32), 32); k += 1; s = i }
    k as i64 }
/// Newest-first regex scan of text[off[i-1]..off[i]] for i in (1..n).rev(). Returns matches found, -1 for a pattern this engine can't run, -2 or -3 when the text files can't be read or are damaged.
#[no_mangle] pub unsafe extern "C" fn scan(tfd: i32, ofd: i32, n: usize, pat: *const u8, plen: usize, icase: i32, out: *mut u32, cap: usize) -> i64 {
    let Ok(pat) = std::str::from_utf8(slice::from_raw_parts(pat, plen)) else { return -1 };
    let Ok(re) = regex::RegexBuilder::new(pat).case_insensitive(icase != 0).size_limit(64 << 20).build() else { return -1 };
    let t = match memmap2::MmapOptions::new().map(tfd) { Ok(m) => m, Err(_) => return -2 };
    let o = match memmap2::MmapOptions::new().map(ofd) { Ok(m) => m, Err(_) => return -2 };
    let o = slice::from_raw_parts(o.as_ptr() as *const u64, o.len() / 8); let mut k = 0;
    for i in (1..n.min(o.len())).rev() { let (a, b) = (o[i - 1] as usize, o[i] as usize);
        let Some(Ok(x)) = t.get(a..b).map(std::str::from_utf8) else { return -3 };
        if re.is_match(x) { if k == cap { break } *out.add(k) = i as u32; k += 1; if k == cap { break } } }
    k as i64 }
#[allow(dead_code)] fn _f(f: &File) -> i32 { f.as_raw_fd() }
/// End offsets of a JSON array's top-level elements (raw bytes, no reparse). starts/ends in u64 pairs; returns count, -1 if not an array, -2 if cap is short.
#[no_mangle] pub unsafe extern "C" fn split(p: *const u8, n: usize, out: *mut u64, cap: usize) -> i64 {
    let b = slice::from_raw_parts(p, n); let ws = |c: u8| matches!(c, b' ' | b'\n' | b'\r' | b'\t'); let mut i = 0; while i < n && ws(b[i]) { i += 1 }
    if i >= n || b[i] != b'[' { return -1 } i += 1; let (mut k, mut d, mut s, mut esc) = (0usize, 0i32, false, false); while i < n && ws(b[i]) { i += 1 } if i < n && b[i] == b']' { return 0 }
    let mut st = i;
    while i < n { let c = b[i]; if s { if esc { esc = false } else if c == b'\\' { esc = true } else if c == b'"' { s = false } }
        else { match c { b'"' => s = true, b'[' | b'{' => d += 1, b'}' => d -= 1, b',' | b']' if d == 0 => { if k == cap { return -2 } let mut e = i; while ws(b[e - 1]) { e -= 1 } *out.add(k * 2) = st as u64; *out.add(k * 2 + 1) = e as u64; k += 1; if c == b']' { return k as i64 } st = i + 1; while st < n && ws(b[st]) { st += 1 } i = st; continue }, b']' => d -= 1, _ => {} } } i += 1 }
    -1 }
/// Exclusive, non-blocking lock on an open file; released when the file is closed or the process ends. 0 when taken.
#[no_mangle] pub extern "C" fn lock(fd: i32) -> i32 { extern "C" { fn flock(fd: i32, op: i32) -> i32; } unsafe { flock(fd, 2 | 4) } }
