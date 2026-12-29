//! Writes the test workload until it is killed, saying after each step how far it got. For tests/crash.rs.
#[path = "../tests/common/mod.rs"]
mod common;
use std::io::Write;

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let s = common::open(a[1].as_ref());
    let mut w = common::Work::replay(a[2].parse().unwrap(), a[3].parse().unwrap());
    let mut out = std::io::stdout();
    writeln!(out, "open {}", w.steps).unwrap();
    loop {
        w.step(Some(&s));
        if w.steps % 37 == 0 {
            s.sync().unwrap();
        }
        writeln!(out, "did {}", w.steps).unwrap();
        out.flush().unwrap();
    }
}
