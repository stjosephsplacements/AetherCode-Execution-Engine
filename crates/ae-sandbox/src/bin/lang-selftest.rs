//! Compiles and runs every language's hello program against a live sandbox.
//!
//!     AC_JUDGE_URL=http://127.0.0.1:5050 AC_JUDGE_TOKEN=... \
//!         cargo run -p ae-sandbox --bin lang-selftest
//!
//! It walks the path the engine walks at startup: [`Registry::load`] probes each
//! toolchain, then compiles and runs the language's hello program through go-judge.
//! The language table is data until something executes it. Nothing in CI started a
//! judge before this binary existed, and the release smoke test submits Python only,
//! so a language the table declares but the image cannot compile stayed green. Run
//! against a freshly built `docker/go-judge` image (see
//! `.github/workflows/sandbox-languages.yml`) it fails the build instead.

use ae_core::Config;
use ae_sandbox::{GoJudge, Registry};
use std::collections::HashMap;
use std::process::ExitCode;

fn main() -> ExitCode {
    // Without a subscriber the registry's "language unavailable" warnings, which
    // carry the compiler's own error text, would be dropped.
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_target(false)
        .init();
    let rt = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("tokio runtime: {e}");
            return ExitCode::FAILURE;
        }
    };
    rt.block_on(check())
}

async fn check() -> ExitCode {
    // Only the judge settings come from the environment: every other key keeps its
    // default, so a stray AC_* variable on the runner cannot change the table.
    let env: HashMap<String, String> = std::env::vars()
        .filter(|(key, _)| key.starts_with("AC_JUDGE_"))
        .collect();
    let cfg = match Config::from_map(&env) {
        Ok(cfg) => cfg,
        Err(e) => {
            eprintln!("config: {e}");
            return ExitCode::FAILURE;
        }
    };
    let judge_url = cfg.judge_url.clone();
    let sandbox = match GoJudge::new(&cfg) {
        Ok(sandbox) => sandbox,
        Err(e) => {
            eprintln!("judge client: {e}");
            return ExitCode::FAILURE;
        }
    };
    let registry = match Registry::load(&cfg, &sandbox).await {
        Ok(registry) => registry,
        Err(e) => {
            eprintln!("{judge_url}: {e}");
            return ExitCode::FAILURE;
        }
    };
    // Three states, not two: a language the registry never self-tests has no answer, and
    // reporting that as a failure would make this check cry wolf on every run.
    let mut unavailable = Vec::new();
    let mut untested = Vec::new();
    for status in registry.catalogue() {
        let version = registry.toolchain_version(&status.id).unwrap_or_default();
        let verdict = match (status.available, status.self_tested) {
            (true, _) => "ok",
            (false, true) => "FAILED",
            (false, false) => "untested",
        };
        println!("{:<10} {:<8} {}", status.id, verdict, version);
        match (status.available, status.self_tested) {
            (false, true) => unavailable.push(status.id),
            (false, false) => untested.push(status.id),
            (true, _) => {}
        }
    }
    if !untested.is_empty() {
        println!(
            "not self-tested by the registry (no hello program): {}",
            untested.join(", ")
        );
    }
    if unavailable.is_empty() {
        println!("every self-tested language compiled and ran its hello program");
        ExitCode::SUCCESS
    } else {
        eprintln!("no hello program from: {}", unavailable.join(", "));
        ExitCode::FAILURE
    }
}
