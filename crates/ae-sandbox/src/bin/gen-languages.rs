//! Rewrites every generated list of languages from `languages.toml`.
//!
//!     cargo run -p ae-sandbox --bin gen-languages            # write
//!     cargo run -p ae-sandbox --bin gen-languages -- --check # fail if stale

use ae_sandbox::Languages;
use ae_sandbox::codegen::{
    OPENAPI_ENUM, OPENAPI_EXAMPLE, README_TABLE, go_table, openapi_enum, openapi_example,
    readme_table, replace_block,
};
use std::path::Path;

fn main() -> Result<(), String> {
    let check = std::env::args().skip(1).any(|a| a == "--check");
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .ok_or("cannot find the repository root")?;
    let langs = Languages::builtin();
    let mut stale = Vec::new();

    // Inside a marker-delimited file: replace the region.
    let mut in_place = |rel: &str, markers: (&str, &str), new: &str| -> Result<(), String> {
        let path = root.join(rel);
        let text = std::fs::read_to_string(&path).map_err(|e| format!("{rel}: {e}"))?;
        let out = replace_block(&text, markers, new)
            .ok_or_else(|| format!("{rel}: marker {:?} not found", markers.0))?;
        if out == text {
            return Ok(());
        }
        if check {
            stale.push(rel.to_owned());
            return Ok(());
        }
        std::fs::write(&path, out).map_err(|e| format!("{rel}: {e}"))
    };

    in_place("api/openapi.yaml", OPENAPI_ENUM, &openapi_enum(&langs))?;
    in_place(
        "api/openapi.yaml",
        OPENAPI_EXAMPLE,
        &openapi_example(&langs),
    )?;
    in_place("README.md", README_TABLE, &readme_table(&langs))?;

    // The whole file is generated.
    let rel = "internal/sandbox/languages_gen.go";
    let path = root.join(rel);
    let want = go_table(&langs);
    if std::fs::read_to_string(&path).is_ok_and(|have| have == want) {
        // up to date
    } else if check {
        stale.push(rel.to_owned());
    } else {
        std::fs::write(&path, want).map_err(|e| format!("{rel}: {e}"))?;
    }

    if stale.is_empty() {
        println!("generated language lists are up to date");
        return Ok(());
    }
    Err(format!(
        "stale, run `cargo run -p ae-sandbox --bin gen-languages`: {}",
        stale.join(", ")
    ))
}
