//! Registry self-test, startup retry and refresh against a fake Sandbox.

use ae_core::Config;
use ae_sandbox::{
    Cmd, Error, FileId, LanguageStatus, Registry, RunResult, STATUS_ACCEPTED, STATUS_NONZERO_EXIT,
    Sandbox,
};
use async_trait::async_trait;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Behaves like a go-judge with every toolchain installed, except that runs whose
/// argv starts with one of `broken` print the wrong text, binaries in `missing`
/// are absent, `version()` fails `down_versions` times, every `run` errors while
/// `run_down` is set, and version probes error while `version_probe_down` is set.
#[derive(Default)]
struct Fake {
    broken: Mutex<HashSet<String>>,
    missing: HashSet<String>,
    deleted: Mutex<Vec<FileId>>,
    down_versions: AtomicUsize,
    version_calls: AtomicUsize,
    run_down: AtomicBool,
    version_probe_down: bool,
    version_hangs: bool,
}

fn ok() -> RunResult {
    RunResult {
        status: STATUS_ACCEPTED.into(),
        ..RunResult::default()
    }
}

fn down() -> Error {
    Error::Status {
        status: 502,
        body: "down".into(),
    }
}

fn is_version_probe(c: &Cmd) -> bool {
    c.args
        .iter()
        .any(|a| a == "--version" || a == "-version" || a == "version")
}

#[async_trait]
impl Sandbox for Fake {
    async fn run(&self, cmds: Vec<Cmd>) -> Result<Vec<RunResult>, Error> {
        if self.run_down.load(Ordering::SeqCst) {
            return Err(down());
        }
        if self.version_probe_down && cmds.iter().any(is_version_probe) {
            return Err(down());
        }
        let broken = self.broken.lock().unwrap().clone();
        Ok(cmds
            .into_iter()
            .map(|c| {
                let a0 = c.args[0].as_str();
                if a0 == "/usr/bin/test" {
                    if self.missing.contains(&c.args[2]) {
                        return RunResult {
                            status: STATUS_NONZERO_EXIT.into(),
                            ..RunResult::default()
                        };
                    }
                    return ok();
                }
                if is_version_probe(&c) {
                    let mut r = ok();
                    r.files
                        .insert("stdout".into(), format!("{a0} 1.2.3\nextra\n"));
                    return r;
                }
                if let Some(bin) = c.copy_out_cached.first() {
                    let mut r = ok();
                    r.file_ids.insert(bin.clone(), format!("id-{}", a0.len()));
                    return r;
                }
                let mut r = ok();
                let out = if broken.contains(a0) {
                    "nope\n"
                } else {
                    "hello\n"
                };
                r.files.insert("stdout".into(), out.into());
                r
            })
            .collect())
    }
    async fn cache_file(&self, _: &str, _: &[u8]) -> Result<FileId, Error> {
        Ok(FileId("x".into()))
    }
    async fn delete_file(&self, id: FileId) -> Result<(), Error> {
        self.deleted.lock().unwrap().push(id);
        Ok(())
    }
    async fn version(&self) -> Result<String, Error> {
        self.version_calls.fetch_add(1, Ordering::SeqCst);
        if self.version_hangs {
            std::future::pending::<()>().await;
        }
        let left = self.down_versions.load(Ordering::SeqCst);
        if left > 0 {
            self.down_versions.store(left - 1, Ordering::SeqCst);
            return Err(down());
        }
        Ok("fake".into())
    }
}

fn cfg() -> Config {
    Config::from_map(&HashMap::new()).unwrap()
}

fn available(reg: &Registry, id: &str) -> bool {
    reg.catalogue()
        .iter()
        .find(|s| s.id == id)
        .unwrap()
        .available
}

fn all_judge_languages_available(reg: &Registry) -> bool {
    reg.catalogue()
        .iter()
        .filter(|s| !matches!(s.id.as_str(), "postgres" | "mysql"))
        .all(|s| s.available)
}

#[tokio::test]
async fn sql_availability_requires_an_external_probe() {
    let fake = Fake::default();
    let reg = Registry::load(&cfg(), &fake).await.unwrap();
    let cat = reg.catalogue();
    assert_eq!(cat.len(), ae_sandbox::Languages::builtin().iter().count());
    assert!(
        cat.iter()
            .all(|s| s.available == !matches!(s.id.as_str(), "postgres" | "mysql")),
        "{cat:?}"
    );
    reg.set_external_availability("postgres", true);
    reg.refresh(&fake).await;
    assert!(available(&reg, "postgres"));
    assert!(!available(&reg, "mysql"));
    assert!(reg.get("c").is_some());
    assert_eq!(
        reg.toolchain_version("c").as_deref(),
        Some("/usr/bin/gcc 1.2.3")
    );
    assert_eq!(reg.toolchain_version("nope"), None);
    // Every compiled language's cached binary is released after its self-test:
    // the compile output and the run copy, two entries per compiled language.
    let compiled = ae_sandbox::Languages::builtin()
        .iter()
        .filter(|(_, l)| l.is_compiled())
        .count();
    assert_eq!(fake.deleted.lock().unwrap().len(), 2 * compiled);
}

#[tokio::test]
async fn failed_self_test_marks_language_unavailable() {
    let fake = Fake {
        broken: Mutex::new(["/usr/bin/python3".to_owned()].into()),
        missing: ["/usr/bin/go".to_owned()].into(),
        ..Fake::default()
    };
    let reg = Registry::load(&cfg(), &fake).await.unwrap();
    assert!(!available(&reg, "python"));
    assert!(!available(&reg, "go"));
    assert!(available(&reg, "c") && available(&reg, "java") && available(&reg, "javascript"));
    assert!(reg.get("python").is_none());
    assert!(reg.get("go").is_none());
    assert!(reg.get("c").is_some());
    assert!(reg.catalogue().contains(&LanguageStatus {
        id: "python".into(),
        available: false,
        self_tested: true
    }));
}

#[tokio::test]
async fn version_probe_failure_keeps_language_available() {
    let fake = Fake {
        version_probe_down: true,
        ..Fake::default()
    };
    let reg = Registry::load(&cfg(), &fake).await.unwrap();
    assert!(all_judge_languages_available(&reg));
    assert_eq!(reg.toolchain_version("c").as_deref(), Some("unknown"));
}

#[tokio::test]
async fn loads_after_sandbox_comes_up() {
    let fake = Fake {
        down_versions: AtomicUsize::new(3),
        ..Fake::default()
    };
    let reg = Registry::load_with_budget(&cfg(), &fake, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(fake.version_calls.load(Ordering::SeqCst), 4);
    assert!(all_judge_languages_available(&reg));
}

#[tokio::test]
async fn permanently_unreachable_sandbox_is_an_error() {
    let fake = Fake {
        down_versions: AtomicUsize::new(usize::MAX),
        ..Fake::default()
    };
    let started = std::time::Instant::now();
    let err = Registry::load_with_budget(&cfg(), &fake, Duration::from_millis(300))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::SandboxUnreachable), "{err}");
    assert!(started.elapsed() < Duration::from_secs(2));
    assert!(fake.version_calls.load(Ordering::SeqCst) >= 2);
}

#[tokio::test]
async fn hung_version_call_is_bounded_by_the_budget() {
    let fake = Fake {
        version_hangs: true,
        ..Fake::default()
    };
    let started = std::time::Instant::now();
    let err = Registry::load_with_budget(&cfg(), &fake, Duration::from_millis(200))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::SandboxUnreachable), "{err}");
    assert!(started.elapsed() < Duration::from_secs(2));
}

#[tokio::test]
async fn failed_initial_probe_leaves_languages_unavailable_until_one_succeeds() {
    let fake = Fake {
        run_down: AtomicBool::new(true),
        ..Fake::default()
    };
    let reg = Registry::load(&cfg(), &fake).await.unwrap();
    assert!(reg.catalogue().iter().all(|s| !s.available));
    fake.run_down.store(false, Ordering::SeqCst);
    reg.refresh(&fake).await;
    assert!(available(&reg, "python"));
}

#[tokio::test]
async fn refresh_keeps_last_answer_on_probe_error_and_flips_on_real_failure() {
    let fake = Arc::new(Fake::default());
    let reg = Registry::load(&cfg(), fake.as_ref()).await.unwrap();
    assert!(available(&reg, "python"));

    // Sandbox errors: a failed probe is not a missing toolchain.
    fake.run_down.store(true, Ordering::SeqCst);
    reg.refresh(fake.as_ref()).await;
    assert!(all_judge_languages_available(&reg));
    assert!(reg.get("python").is_some());

    // The self-test genuinely fails: python flips to unavailable, then back.
    fake.run_down.store(false, Ordering::SeqCst);
    fake.broken
        .lock()
        .unwrap()
        .insert("/usr/bin/python3".to_owned());
    reg.refresh(fake.as_ref()).await;
    assert!(!available(&reg, "python"));
    assert!(available(&reg, "c"));

    fake.broken.lock().unwrap().clear();
    let reg = Arc::new(reg);
    let sb: Arc<dyn Sandbox> = fake.clone();
    let handle = reg.clone().spawn_refresher(sb, Duration::from_millis(20));
    for _ in 0..100 {
        if available(&reg, "python") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    handle.abort();
    assert!(available(&reg, "python"));
}

#[tokio::test]
async fn bad_languages_file_is_an_error() {
    let m: HashMap<String, String> = [(
        "AC_LANGUAGES_FILE".to_owned(),
        "/nonexistent/langs.toml".to_owned(),
    )]
    .into();
    let cfg = Config::from_map(&m).unwrap();
    assert!(Registry::load(&cfg, &Fake::default()).await.is_err());
}
