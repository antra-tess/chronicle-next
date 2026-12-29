//! `chronicle-back <store> <the store it was imported from>`: everything written since, one JSON line each; run it through `back.mjs`.

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let (Some(path), Some(old)) = (a.get(1), a.get(2)) else {
        eprintln!("chronicle-back <store> <the store it was imported from>");
        std::process::exit(2);
    };
    let mut out = std::io::BufWriter::with_capacity(1 << 20, std::io::stdout().lock());
    match chronicle::back::since_import(path.as_ref(), old.as_ref(), &mut out).and_then(|n| {
        use std::io::Write;
        writeln!(out, "{{\"k\":\"end\",\"count\":{n}}}")?;
        Ok(out.flush()?)
    }) {
        Ok(()) => {}
        Err(e) => {
            eprintln!("reading what was written since the import stopped: {e}");
            std::process::exit(1);
        }
    }
}
