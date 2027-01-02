//! The table, the sandbox image and the OpenAPI enum are one list.
//!
//! Three lists that disagreed is how this bug happened: the API advertised
//! languages the engine answered 400 for, and two languages it could run were
//! missing from the enum. Every list now comes from `languages.toml`, and this
//! test fails the moment one of them drifts.

use ae_sandbox::Languages;
use ae_sandbox::codegen::{
    OPENAPI_ENUM, OPENAPI_EXAMPLE, README_TABLE, block, go_table, openapi_enum, openapi_example,
    readme_table,
};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

/// Seven submission languages and two SQL databases, nothing else.
const PRODUCT: [&str; 10] = [
    "c",
    "cpp",
    "csharp",
    "go",
    "java",
    "javascript",
    "mysql",
    "postgres",
    "python",
    "typescript",
];

/// Base images that are not toolchains: the sandbox itself and its base.
const INFRA_IMAGES: [&str; 2] = ["criyle/go-judge:", "debian:"];

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("crates/ae-sandbox is two levels below the repository root")
        .to_path_buf()
}

fn read(rel: &str) -> String {
    std::fs::read_to_string(root().join(rel)).unwrap_or_else(|e| panic!("{rel}: {e}"))
}

fn ids(langs: &Languages) -> Vec<String> {
    langs.iter().map(|(id, _)| id.to_owned()).collect()
}

#[test]
fn the_table_is_exactly_the_product_languages() {
    let langs = Languages::builtin();
    assert_eq!(ids(&langs), PRODUCT.to_vec());
    for (id, l) in langs.iter() {
        assert_eq!(l.id, id, "table key and language id differ");
        assert!(!l.version.is_empty(), "{id}: no version");
        assert!(!l.support.is_empty(), "{id}: no support window");
        assert!(!l.image_ref.is_empty(), "{id}: no image");
    }
}

#[test]
fn the_openapi_enum_is_generated_from_the_table() {
    let langs = Languages::builtin();
    let spec = read("api/openapi.yaml");
    let have = block(&spec, OPENAPI_ENUM).expect("api/openapi.yaml has no language-enum block");
    assert_eq!(
        have,
        openapi_enum(&langs),
        "api/openapi.yaml: the Language enum is stale; run `cargo run -p ae-sandbox --bin gen-languages`"
    );
}

#[test]
fn the_openapi_example_is_generated_from_the_table() {
    let langs = Languages::builtin();
    let spec = read("api/openapi.yaml");
    let have =
        block(&spec, OPENAPI_EXAMPLE).expect("api/openapi.yaml has no language-example block");
    assert_eq!(
        have,
        openapi_example(&langs),
        "api/openapi.yaml: the listLanguages example is stale; run `cargo run -p ae-sandbox --bin gen-languages`"
    );
}

#[test]
fn the_readme_table_is_generated_from_the_table() {
    let langs = Languages::builtin();
    let readme = read("README.md");
    let have = block(&readme, README_TABLE).expect("README.md has no generated languages table");
    assert_eq!(
        have,
        readme_table(&langs),
        "README.md: the supported-languages table is stale; run `cargo run -p ae-sandbox --bin gen-languages`"
    );
}

#[test]
fn the_go_engine_table_is_generated_from_the_table() {
    let langs = Languages::builtin();
    let rel = "internal/sandbox/languages_gen.go";
    assert_eq!(
        read(rel),
        go_table(&langs),
        "{rel}: stale; run `cargo run -p ae-sandbox --bin gen-languages`"
    );
}

#[test]
fn every_language_names_an_image_that_pins_it() {
    let langs = Languages::builtin();
    for (id, l) in langs.iter() {
        let text = read(&l.image_file);
        assert!(
            text.contains(&l.image_ref),
            "{id}: {} does not pin {}",
            l.image_file,
            l.image_ref
        );
    }
}

#[test]
fn the_sandbox_image_installs_no_toolchain_the_table_does_not_name() {
    let langs = Languages::builtin();
    let dockerfile = read("docker/go-judge/Dockerfile");
    let declared: BTreeSet<&str> = langs.iter().map(|(_, l)| l.image_ref.as_str()).collect();

    let mut froms = 0;
    for line in dockerfile.lines() {
        let Some(rest) = line.strip_prefix("FROM ") else {
            continue;
        };
        froms += 1;
        let image = rest.split_whitespace().next().unwrap_or_default();
        let (name, digest) = image
            .split_once('@')
            .unwrap_or_else(|| panic!("FROM {image} is not pinned by digest"));
        assert!(
            digest.starts_with("sha256:") && digest.len() == "sha256:".len() + 64,
            "FROM {image}: digest is not a sha256"
        );
        assert!(
            declared.contains(name) || INFRA_IMAGES.iter().any(|i| name.starts_with(i)),
            "FROM {name} is not a language in the table and not a base image; \
             either add it to languages.toml or delete it from the image"
        );
    }
    assert!(froms >= 3, "no FROM lines parsed out of the Dockerfile");
}

#[test]
fn removed_toolchains_stay_out_of_the_image() {
    let dockerfile = read("docker/go-judge/Dockerfile");
    for gone in [
        "oven/bun", "sqlite", "mono", "kotlinc", "php", "ruby", "rustc",
    ] {
        assert!(
            !dockerfile.to_lowercase().contains(gone),
            "docker/go-judge/Dockerfile still installs {gone}, which is not in the table"
        );
    }
}
