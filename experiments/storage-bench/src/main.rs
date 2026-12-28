//! Storage-engine experiment for the nvzn rewrite. See README.md.
//!
//!   storage-bench log  <engine> [delay_ms=0] [records=2000000] [max_secs=90]
//!   storage-bench rows <engine> [rows=4000000] [secs=60]
//!
//! Every invocation measures exactly one engine configuration in a fresh
//! process (so VmHWM is per configuration) and prints one `RESULT` line.

mod log;
mod rows;
mod util;

use std::path::PathBuf;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let arg = |i: usize, default: u64| -> u64 {
        args.get(i).map(|s| s.parse().expect("numeric argument")).unwrap_or(default)
    };
    let (Some(workload), Some(engine)) = (args.first(), args.get(1)) else {
        eprintln!("usage: storage-bench log|rows <engine> [...]  (see README.md)");
        std::process::exit(2);
    };

    // Data lives next to the crate (ext4), never in tmpfs; wiped before and after.
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("data")
        .join(format!("{workload}-{engine}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let result = match workload.as_str() {
        "log" => log::run(engine, &dir, arg(2, 0), arg(3, 2_000_000), arg(4, 90)),
        "rows" => rows::run(engine, &dir, arg(2, 4_000_000), arg(3, 60)),
        other => panic!("unknown workload {other}"),
    };
    println!("RESULT workload={workload} engine={engine} {result}");

    std::fs::remove_dir_all(&dir).unwrap();
}
