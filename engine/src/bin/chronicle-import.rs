//! `chronicle-import <old store> <new store> <catalog.json> [rest]`; run it through `import.mjs`, which makes the catalog.

//! `chronicle-import names <old store> [new store]` prints the names of the states that hold values, as JSON.

fn main() {
    let a: Vec<String> = std::env::args().collect();
    if let (Some("names"), Some(old)) = (a.get(1).map(String::as_str), a.get(2)) {
        match chronicle::import::names(old.as_ref(), a.get(3).map(AsRef::as_ref)) {
            Ok(names) => println!("{}", serde_json::to_string(&names).expect("names are text")),
            Err(e) => {
                eprintln!("reading the names of the states stopped: {e}");
                std::process::exit(1);
            }
        }
        return;
    }
    let (Some(old), Some(new), Some(catalog)) = (a.get(1), a.get(2), a.get(3)) else {
        eprintln!("chronicle-import <old store> <new store> <catalog.json> [rest]");
        std::process::exit(2);
    };
    let t = std::time::Instant::now();
    let run = || -> Result<_, Box<dyn std::error::Error>> {
        Ok(chronicle::import::import(old.as_ref(), new.as_ref(), &std::fs::read(catalog)?, a.get(4).is_some_and(|r| r == "rest"), &mut |s| println!("{:.0}s {s}", t.elapsed().as_secs_f64()))?)
    };
    match run() {
        Ok(s) => {
            if !s.damaged_blobs.is_empty() {
                eprintln!("WARNING: {} blob(s) are damaged in the old store and are not in the new one: {}", s.damaged_blobs.len(), s.damaged_blobs.join(", "));
            }
            println!("{:.0}s done: {s:?}", t.elapsed().as_secs_f64());
        }
        Err(e) => {
            eprintln!("the import stopped: {e}\nThe old store is unchanged. The new one isn't finished: start over from a copy, or from nothing.");
            std::process::exit(1);
        }
    }
}
