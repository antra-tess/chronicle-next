//! `chronicle-import <old store> <new store> <catalog.json>`; run it through `import.mjs`, which makes the catalog.

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let [_, old, new, catalog] = &a[..] else {
        eprintln!("chronicle-import <old store> <new store> <catalog.json>");
        std::process::exit(2);
    };
    let t = std::time::Instant::now();
    let run = || -> Result<_, Box<dyn std::error::Error>> {
        Ok(chronicle::import::import(old.as_ref(), new.as_ref(), &std::fs::read(catalog)?, &mut |s| println!("{:.0}s {s}", t.elapsed().as_secs_f64()))?)
    };
    match run() {
        Ok(s) => println!("{:.0}s done: {s:?}", t.elapsed().as_secs_f64()),
        Err(e) => {
            eprintln!("the import stopped: {e}\nThe old store is unchanged. Delete the new one before trying again.");
            std::process::exit(1);
        }
    }
}
