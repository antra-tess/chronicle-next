//! The byte encoding of log records: variable-length integers and length-prefixed bytes.

use crate::error::{Result, StoreError};

#[derive(Default)]
pub(crate) struct Writer(pub Vec<u8>);

impl Writer {
    pub fn u(&mut self, mut v: u64) {
        while v >= 0x80 {
            self.0.push(v as u8 | 0x80);
            v >>= 7;
        }
        self.0.push(v as u8);
    }
    pub fn i(&mut self, v: i64) {
        self.u(((v << 1) ^ (v >> 63)) as u64)
    }
    pub fn raw(&mut self, b: &[u8]) {
        self.0.extend_from_slice(b)
    }
    pub fn b(&mut self, b: &[u8]) {
        self.u(b.len() as u64);
        self.raw(b)
    }
    pub fn s(&mut self, s: &str) {
        self.b(s.as_bytes())
    }
}

pub(crate) struct Reader<'a>(pub &'a [u8]);

impl<'a> Reader<'a> {
    pub fn u(&mut self) -> Result<u64> {
        let (mut v, mut shift) = (0u64, 0);
        loop {
            let (&b, rest) = self.0.split_first().ok_or_else(short)?;
            self.0 = rest;
            v |= u64::from(b & 0x7f) << shift;
            if b < 0x80 {
                return Ok(v);
            }
            shift += 7;
            if shift > 63 {
                return Err(short());
            }
        }
    }
    pub fn i(&mut self) -> Result<i64> {
        let v = self.u()?;
        Ok((v >> 1) as i64 ^ -((v & 1) as i64))
    }
    pub fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let (a, b) = self.0.split_at_checked(n).ok_or_else(short)?;
        self.0 = b;
        Ok(a)
    }
    pub fn b(&mut self) -> Result<&'a [u8]> {
        let n = self.u()? as usize;
        self.take(n)
    }
    pub fn s(&mut self) -> Result<String> {
        String::from_utf8(self.b()?.to_vec()).map_err(|e| StoreError::Corruption(format!("a name in the log isn't text: {e}")))
    }
}

fn short() -> StoreError {
    StoreError::Corruption("a log record ends early".into())
}

/// Compressed when that saves something; the first byte says which.
pub(crate) fn pack(b: &[u8]) -> Vec<u8> {
    if b.len() > 200 {
        if let Ok(z) = zstd::bulk::compress(b, 1) {
            if z.len() + 4 < b.len() * 19 / 20 {
                let mut out = Vec::with_capacity(z.len() + 5);
                out.push(1);
                out.extend_from_slice(&(b.len() as u32).to_le_bytes());
                out.extend_from_slice(&z);
                return out;
            }
        }
    }
    let mut out = Vec::with_capacity(b.len() + 1);
    out.push(0);
    out.extend_from_slice(b);
    out
}

pub(crate) fn unpack(b: &[u8]) -> Result<Vec<u8>> {
    match b.split_first() {
        Some((0, rest)) => Ok(rest.to_vec()),
        Some((1, rest)) if rest.len() >= 4 => {
            let n = u32::from_le_bytes(rest[..4].try_into().expect("four bytes")) as usize;
            zstd::bulk::decompress(&rest[4..], n).map_err(|e| StoreError::Corruption(format!("compressed content in the log: {e}")))
        }
        _ => Err(short()),
    }
}
