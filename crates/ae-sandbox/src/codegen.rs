//! Generation of every list that names a language, from the one table.
//!
//! `languages.toml` is the only file that names a submission language or pins its
//! version. The OpenAPI enum, the README table and the Go engine's table are
//! generated from it; [`replace_block`] rewrites them in place between markers and
//! `tests/source_of_truth.rs` fails when any of them drifts.

use crate::Languages;

/// Marker pair for the OpenAPI `Language` enum.
pub const OPENAPI_ENUM: (&str, &str) = (
    "# BEGIN GENERATED: language-enum",
    "# END GENERATED: language-enum",
);

/// Marker pair for the `listLanguages` example in `api/openapi.yaml`.
pub const OPENAPI_EXAMPLE: (&str, &str) = (
    "# BEGIN GENERATED: language-example",
    "# END GENERATED: language-example",
);

/// Marker pair for the README table.
pub const README_TABLE: (&str, &str) = (
    "<!-- BEGIN GENERATED: languages -->",
    "<!-- END GENERATED: languages -->",
);

const HOW: &str =
    "crates/ae-sandbox/src/languages.toml, cargo run -p ae-sandbox --bin gen-languages";

/// The OpenAPI `Language` enum values, between and including the markers.
pub fn openapi_enum(langs: &Languages) -> String {
    let mut s = format!("{} ({HOW}; do not edit)\n", OPENAPI_ENUM.0);
    for (id, _) in langs.iter() {
        s.push_str(&format!("        - {id}\n"));
    }
    s.push_str(&format!("        {}", OPENAPI_ENUM.1));
    s
}

/// The `listLanguages` example, between and including the markers.
pub fn openapi_example(langs: &Languages) -> String {
    let mut s = format!("{} ({HOW}; do not edit)\n", OPENAPI_EXAMPLE.0);
    for (_, l) in langs.iter() {
        s.push_str(&format!(
            "                - id: {}\n                  compiled: {}\n                  default_cpu_limit_ms: {}\n                  default_memory_limit_kb: {}\n                  run_proc_limit: {}\n",
            l.id,
            l.is_compiled(),
            l.run.limits.cpu / 1_000_000,
            l.run.limits.memory / 1024,
            l.run.limits.procs,
        ));
    }
    s.push_str(&format!("                {}", OPENAPI_EXAMPLE.1));
    s
}

/// The README supported-languages table, between and including the markers.
pub fn readme_table(langs: &Languages) -> String {
    let mut s = format!("{}\n<!-- from {HOW}; do not edit -->\n", README_TABLE.0);
    s.push_str(
        "| Language | Version | Runtime image | Compiled | Default CPU | Default memory | Support |\n|---|---|---|---|---|---|---|\n",
    );
    for (_, l) in langs.iter() {
        let version = if l.standard.is_empty() {
            l.version.clone()
        } else {
            format!("{} ({})", l.version, l.standard)
        };
        let mut memory = format!("{} MB", l.run.limits.memory / (1 << 20));
        if l.run.limits.min_memory > 0 {
            memory.push_str(&format!(" (min {} MB)", l.run.limits.min_memory >> 20));
        }
        s.push_str(&format!(
            "| `{}` | {} | `{}` | {} | {:.1} s | {} | {} |\n",
            l.id,
            version,
            l.image_ref,
            if l.is_compiled() { "Yes" } else { "No" },
            l.run.limits.cpu as f64 / 1e9,
            memory,
            l.support,
        ));
    }
    s.push_str(README_TABLE.1);
    s
}

/// `internal/sandbox/languages_gen.go`: the Go engine's table, whole file.
pub fn go_table(langs: &Languages) -> String {
    let mut s = String::from(
        "// Code generated from crates/ae-sandbox/src/languages.toml by\n\
         // cargo run -p ae-sandbox --bin gen-languages; DO NOT EDIT.\n\
         //\n\
         // The Rust engine reads the same file at build time (include_str!), so this\n\
         // table and that one cannot disagree without the source-of-truth test failing.\n\n\
         package sandbox\n\n\
         // Languages is the table the Go engine executes, keyed by language id.\n\
         var Languages = map[string]LangConfig{\n",
    );
    for (_, l) in langs.iter() {
        s.push_str(&format!("\t{}: {{\n", go_quote(&l.id)));
        let mut fields: Vec<(&str, String)> = vec![(
            "Compiled",
            if l.is_compiled() { "true" } else { "false" }.to_owned(),
        )];
        if !l.compiler.is_empty() {
            fields.push(("ProbeArgs", go_strings(&l.compiler)));
        }
        if let Some(c) = &l.compile {
            fields.push(("CompileArgs", go_strings(&c.args)));
            if !c.defaults.is_empty() {
                fields.push(("CompileDefaults", go_strings(&c.defaults)));
            }
            fields.push(("CompileEnv", go_strings(&c.env)));
            fields.push(("CompileCPU", go_int(c.limits.cpu)));
            fields.push(("CompileMem", go_int(c.limits.memory)));
            fields.push(("CompileProc", go_int(c.limits.procs)));
        }
        if let Some(p) = &l.placement.source {
            fields.push(("SourcePath", go_quote(p)));
        }
        if let Some(p) = &l.placement.binary {
            fields.push(("BinaryPath", go_quote(p)));
        }
        fields.push(("RunArgs", go_strings(&l.run.args)));
        fields.push(("RunEnv", go_strings(&l.run.env)));
        fields.push(("RunCPU", go_int(l.run.limits.cpu)));
        fields.push(("RunMem", go_int(l.run.limits.memory)));
        fields.push(("RunProc", go_int(l.run.limits.procs)));
        if l.run.limits.min_memory > 0 {
            fields.push(("MinRunMem", go_int(l.run.limits.min_memory)));
        }
        if l.placement.stdin_is_source {
            fields.push(("StdinIsSource", "true".to_owned()));
        }
        // gofmt aligns the values of one composite literal on its longest key.
        let width = fields.iter().map(|(k, _)| k.len()).max().unwrap_or(0);
        for (k, v) in fields {
            s.push_str(&format!("\t\t{k}:{} {v},\n", " ".repeat(width - k.len())));
        }
        s.push_str("\t},\n");
    }
    s.push_str("}\n\n");

    s.push_str(
        "// AllowedCompilerFlags is the caller compiler flags each language accepts; a\n\
         // language absent from the map accepts none.\n\
         var AllowedCompilerFlags = map[string]map[string]bool{\n",
    );
    for (_, l) in langs.iter() {
        if l.allowed_flags.is_empty() {
            continue;
        }
        s.push_str(&format!("\t{}: {{\n", go_quote(&l.id)));
        let width = l
            .allowed_flags
            .iter()
            .map(|f| f.len() + 2)
            .max()
            .unwrap_or(0);
        for f in &l.allowed_flags {
            let q = go_quote(f);
            s.push_str(&format!("\t\t{q}:{} true,\n", " ".repeat(width - q.len())));
        }
        s.push_str("\t},\n");
    }
    s.push_str("}\n");
    s
}

/// `10_000_000_000`: readable, and gofmt keeps the separators.
fn go_int(v: u64) -> String {
    let digits = v.to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push('_');
        }
        out.push(c);
    }
    out
}

fn go_strings(v: &[String]) -> String {
    let items: Vec<String> = v.iter().map(|s| go_quote(s)).collect();
    format!("[]string{{{}}}", items.join(", "))
}

fn go_quote(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\t' => out.push_str("\\t"),
            '\r' => out.push_str("\\r"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\x{:02x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// The marker-delimited region of `text`, markers included.
pub fn block<'a>(text: &'a str, (begin, end): (&str, &str)) -> Option<&'a str> {
    let start = text.find(begin)?;
    let stop = text[start..].find(end)? + start + end.len();
    Some(&text[start..stop])
}

/// `text` with the marker-delimited region replaced by `new`.
pub fn replace_block(text: &str, markers: (&str, &str), new: &str) -> Option<String> {
    let old = block(text, markers)?;
    Some(text.replacen(old, new, 1))
}
