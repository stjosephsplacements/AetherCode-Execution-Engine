//! Test execution (Go: `runTestsBatched`, `judgeResult`, `verdictResultsFor`).
//!
//! Tests go to the sandbox in batches of at most [`MAX_BATCH`]. Batches run
//! concurrently under a per-job semaphore of [`job_width`] permits, so at most
//! that many tests are in the sandbox at once.

use crate::checker::{PROGRAM_CPU, Program, evaluate_checker};
use crate::interactor::interactive_cmds;
use crate::{Bus, Error, Result};
use ae_core::eventlog::{Event, EventType};
use ae_core::judge::judge_output;
use ae_core::model::{Checker, TestResult, Verdict};
use ae_db::truncate;
use ae_queue::TestData;
use ae_sandbox::{
    Cmd, CopyIn, FileId, Language, OutputCaps, PipeMap, RunInput, RunLimits, RunResult,
    STATUS_ACCEPTED, STATUS_MEMORY_LIMIT_EXCEEDED, STATUS_NONZERO_EXIT,
    STATUS_OUTPUT_LIMIT_EXCEEDED, STATUS_SIGNALLED, STATUS_TIME_LIMIT_EXCEEDED, Sandbox,
    clock_limit, run_cmd,
};
use futures_util::future::try_join_all;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio::time::Instant;

/// SIGPIPE, as the sandbox reports a signalled death: the interactor writing to a pipe
/// the student's early exit already closed.
const SIGPIPE: i32 = 13;

/// Most commands sent in one sandbox call (Go: `maxBatchSize`).
pub const MAX_BATCH: usize = 32;

/// Tests of one job in the sandbox at once when the language gives no
/// parallelism hint: one full batch.
pub const MAX_JOB_WIDTH: usize = MAX_BATCH;

/// CPU reserved per concurrently running test.
const CPU_MILLIS_PER_TEST: u64 = 1_000;

/// How many of a job's tests run at once: the language hint (else
/// [`MAX_JOB_WIDTH`]), never more than the tests, at least one. Both the test
/// runner and [`job_cost`] use it, so the scheduler reserves what the job uses.
pub fn job_width(hint: Option<usize>, tests: usize) -> usize {
    hint.unwrap_or(MAX_JOB_WIDTH).min(tests).max(1)
}

/// Scheduler cost of a job: per concurrent test, one core and the effective memory limit.
pub fn job_cost(lang: &Language, limits: &RunLimits, tests: usize) -> crate::Cost {
    let (_, mem) = lang.effective(limits);
    let width = u64::try_from(job_width(lang.parallelism, tests)).unwrap_or(u64::MAX);
    crate::Cost {
        cpu_millis: CPU_MILLIS_PER_TEST.saturating_mul(width),
        mem_bytes: mem.saturating_mul(width),
    }
}

/// Slack on top of the worst-case run time for sandbox and database round trips.
const BUDGET_SLACK: Duration = Duration::from_secs(15);

fn ns(v: u64) -> i64 {
    i64::try_from(v).unwrap_or(i64::MAX)
}

/// Worst-case time a job needs: every test at its wall-clock limit plus the
/// compile, plus slack. With a custom checker or interactor (`programs`) every test also
/// gets one program run at its wall-clock limit. Tests usually overlap, so this is a safe
/// upper bound.
pub fn job_budget(lang: &Language, limits: &RunLimits, tests: usize, programs: bool) -> Duration {
    let (cpu, _) = lang.effective(limits);
    let mut per_test = clock_limit(cpu);
    if programs {
        per_test = per_test.saturating_add(clock_limit(PROGRAM_CPU));
    }
    let mut total = per_test.saturating_mul(u64::try_from(tests).unwrap_or(u64::MAX));
    if let Some(c) = &lang.compile {
        total = total.saturating_add(clock_limit(c.limits.cpu));
    }
    Duration::from_nanos(total) + BUDGET_SLACK
}

fn base_result(r: &RunResult, test_index: i32) -> TestResult {
    TestResult {
        test_index,
        verdict: Verdict::InternalError,
        cpu_time_ns: ns(r.time),
        memory_bytes: ns(r.memory),
        run_time_ns: ns(r.run_time),
        exit_status: r.exit_status,
        sandbox_status: r.status.clone(),
        message: r.error.clone(),
        stdout_preview: r.files.get("stdout").cloned().unwrap_or_default(),
        stderr_preview: r.files.get("stderr").cloned().unwrap_or_default(),
    }
}

/// Verdict of a run that did not exit cleanly; `None` for an accepted run.
fn status_verdict(status: &str) -> Option<Verdict> {
    match status {
        STATUS_ACCEPTED => None,
        STATUS_TIME_LIMIT_EXCEEDED => Some(Verdict::TimeLimit),
        STATUS_MEMORY_LIMIT_EXCEEDED => Some(Verdict::MemoryLimit),
        STATUS_OUTPUT_LIMIT_EXCEEDED => Some(Verdict::OutputLimit),
        STATUS_NONZERO_EXIT | STATUS_SIGNALLED => Some(Verdict::RuntimeError),
        _ => Some(Verdict::InternalError),
    }
}

/// One sandbox result as a test result, judged against `expected` with `checker`.
pub fn judge_result(
    r: &RunResult,
    test_index: i32,
    expected: &str,
    checker: Checker,
) -> TestResult {
    let mut tr = base_result(r, test_index);
    tr.verdict = status_verdict(&r.status).unwrap_or_else(|| {
        if judge_output(checker, tr.stdout_preview.as_bytes(), expected.as_bytes()) {
            Verdict::Accepted
        } else {
            Verdict::WrongAnswer
        }
    });
    tr
}

fn internal_error(test_index: i32) -> TestResult {
    TestResult {
        test_index,
        verdict: Verdict::InternalError,
        cpu_time_ns: 0,
        memory_bytes: 0,
        run_time_ns: 0,
        exit_status: 0,
        sandbox_status: String::new(),
        message: String::new(),
        stdout_preview: String::new(),
        stderr_preview: String::new(),
    }
}

/// Program output the VERDICT event may carry in total, across every test.
///
/// The event is written to the job's Redis log and to `execution_terminal_deliveries`, so
/// it has to stay small: with 100 tests at the 8 MB stdout cap an uncapped `full` event is
/// hundreds of megabytes in one Redis value and one database row. Output past this budget
/// is cut and the test entry is flagged with `output_truncated`.
pub const EVENT_OUTPUT_MAX_BYTES: usize = 8 << 20;

/// Escaped size of `s` under the Go-compatible JSON formatter: `<`, `>`, `&`, U+2028 and
/// U+2029 become six bytes, quotes and backslashes two, and the control characters follow
/// JSON: `\b`, `\f`, `\n`, `\r` and `\t` have short escapes, every other control
/// character is written as `\u00XX`, which is six bytes. Charging all controls two bytes
/// let a test that prints 4 MiB of U+0001 fit an 8 MiB budget while its serialized form
/// was three times that.
fn escaped_len(s: &str) -> usize {
    s.chars()
        .map(|c| match c {
            '<' | '>' | '&' | '\u{2028}' | '\u{2029}' => 6,
            '"' | '\\' | '\u{8}' | '\u{c}' | '\n' | '\r' | '\t' => 2,
            c if (c as u32) < 0x20 => 6,
            c => c.len_utf8(),
        })
        .sum()
}

/// The longest prefix of `s` that fits in `budget`, charged against it. The flag says the
/// value had to be cut, so the caller can mark it truncated.
fn charge(s: &str, budget: &mut usize) -> (String, bool) {
    if s.is_empty() {
        return (String::new(), false);
    }
    if *budget == 0 {
        return (String::new(), true);
    }
    let mut used = 0usize;
    for (i, c) in s.char_indices() {
        let w = escaped_len(&s[i..i + c.len_utf8()]);
        if used + w > *budget {
            *budget -= used;
            return (s[..i].to_owned(), true);
        }
        used += w;
    }
    *budget -= used;
    (s.to_owned(), false)
}

/// Per-test entries of the VERDICT event and webhook. `full` (also what an empty mode means,
/// and what the platform relies on) carries the whole output plus 256-byte previews up to
/// [`EVENT_OUTPUT_MAX_BYTES`], `preview` only the previews, `none` no output text at all.
///
/// Output past the budget is cut and the entry is flagged `output_truncated: true`. The
/// verdict stays the one the comparison produced: truncation is a property of what the event
/// could carry, not of what was compared, so it is a separate fact, never a verdict.
pub fn verdict_results_for(results: &[TestResult], mode: &str) -> Vec<Value> {
    let full = mode != "none" && mode != "preview";
    let mut budget = EVENT_OUTPUT_MAX_BYTES;
    results
        .iter()
        .map(|r| {
            let mut e = json!({
                "test_index": r.test_index,
                "verdict": r.verdict,
                "cpu_time_ns": r.cpu_time_ns,
                "memory_bytes": r.memory_bytes,
                "run_time_ns": r.run_time_ns,
                "exit_status": r.exit_status,
                "sandbox_status": r.sandbox_status,
                "message": truncate(&r.message, 512),
            });
            if let Value::Object(m) = &mut e {
                if mode != "none" {
                    m.insert(
                        "stdout_preview".into(),
                        truncate(&r.stdout_preview, 256).into(),
                    );
                    m.insert(
                        "stderr_preview".into(),
                        truncate(&r.stderr_preview, 256).into(),
                    );
                }
                if full {
                    let (stdout, cut_out) = charge(&r.stdout_preview, &mut budget);
                    let (stderr, cut_err) = charge(&r.stderr_preview, &mut budget);
                    m.insert("stdout".into(), stdout.into());
                    m.insert("stderr".into(), stderr.into());
                    if cut_out || cut_err {
                        m.insert("output_truncated".into(), true.into());
                    }
                }
            }
            e
        })
        .collect()
}

/// Everything a job's test run needs.
pub(crate) struct RunSpec<'a> {
    pub sandbox: &'a dyn Sandbox,
    pub bus: &'a dyn Bus,
    pub job_id: &'a str,
    pub lang: &'a Language,
    pub source: &'a str,
    pub file_id: Option<&'a FileId>,
    pub limits: &'a RunLimits,
    pub files: &'a BTreeMap<String, String>,
    pub caps: OutputCaps,
    pub checker: Checker,
    pub custom: Option<&'a Program>,
    pub interactor: Option<&'a Program>,
    pub deadline: Instant,
}

pub(crate) struct Outcome {
    pub results: Vec<TestResult>,
    pub verdict: Verdict,
}

fn index(i: usize) -> i32 {
    i32::try_from(i).unwrap_or(i32::MAX)
}

/// Runs every test and returns the results in test order. The overall verdict
/// is the first non-accepted verdict by test index. Tests whose batch starts
/// after the job deadline are internal errors.
///
/// # Errors
/// A sandbox failure or a deadline hit during a non-interactive batch.
pub(crate) async fn run_tests(spec: &RunSpec<'_>, tests: &[TestData]) -> Result<Outcome> {
    let width = job_width(spec.lang.parallelism, tests.len());
    let batch_size = width.min(MAX_BATCH);
    let sem = Semaphore::new(width);
    let progress = Mutex::new((0usize, 0usize));
    let total = tests.len();

    let batches = tests.chunks(batch_size).enumerate().map(|(b, chunk)| {
        let (sem, progress) = (&sem, &progress);
        async move {
            let from = b * batch_size;
            let n = u32::try_from(chunk.len()).unwrap_or(u32::MAX);
            let _permit = sem
                .acquire_many(n)
                .await
                .map_err(|e| Error::Other(e.to_string()))?;
            let results = if Instant::now() >= spec.deadline {
                tracing::warn!(
                    job_id = spec.job_id,
                    from,
                    total,
                    "job deadline passed, skipping tests"
                );
                (from..from + chunk.len())
                    .map(|i| internal_error(index(i)))
                    .collect()
            } else if let Some(it) = spec.interactor {
                run_interactive(spec, it, from, chunk).await
            } else {
                run_batch(spec, from, chunk).await?
            };
            let passed_here = results
                .iter()
                .filter(|r: &&TestResult| r.verdict == Verdict::Accepted)
                .count();
            let (completed, passed) = {
                let mut p = progress
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                p.0 += chunk.len();
                p.1 += passed_here;
                *p
            };
            let ev = Event::new(
                spec.job_id,
                EventType::TestResult,
                Some(json!({
                    "completed": completed,
                    "total": total,
                    "passed": passed,
                    "batch_from": from,
                    "batch_to": from + chunk.len() - 1,
                })),
            );
            if let Err(e) = spec.bus.publish(&ev).await {
                tracing::warn!(error = %e, "failed to publish TEST_RESULT event");
            }
            Ok::<_, Error>(results)
        }
    });
    let results: Vec<TestResult> = try_join_all(batches).await?.into_iter().flatten().collect();
    let verdict = results
        .iter()
        .map(|r| r.verdict)
        .find(|v| *v != Verdict::Accepted)
        .unwrap_or(Verdict::Accepted);
    Ok(Outcome { results, verdict })
}

async fn run_batch(spec: &RunSpec<'_>, from: usize, chunk: &[TestData]) -> Result<Vec<TestResult>> {
    let to = from + chunk.len() - 1;
    let cmds = chunk
        .iter()
        .map(|tc| {
            run_cmd(
                spec.lang,
                &RunInput {
                    source: spec.source,
                    stdin: &tc.input,
                    file_id: spec.file_id,
                    limits: spec.limits.clone(),
                    extra_files: Some(spec.files),
                    env: &tc.env,
                },
                spec.caps,
            )
        })
        .collect();
    let out = tokio::time::timeout_at(spec.deadline, spec.sandbox.run(cmds))
        .await
        .map_err(|_| {
            Error::Other(format!(
                "batch run (tests {from}-{to}): job deadline exceeded"
            ))
        })?
        .map_err(|e| {
            let context = format!("batch run (tests {from}-{to}): {e}");
            if e.is_transient() {
                Error::Transient(context)
            } else {
                Error::Other(context)
            }
        })?;
    if out.len() != chunk.len() {
        return Err(Error::Other(format!(
            "batch run: expected {} results, got {}",
            chunk.len(),
            out.len()
        )));
    }
    let mut results = Vec::with_capacity(chunk.len());
    for (i, (r, tc)) in out.iter().zip(chunk).enumerate() {
        let mut tr = judge_result(r, index(from + i), &tc.expected_output, spec.checker);
        // A custom checker owns acceptance: it runs for every test that completed normally, so it
        // can accept output that is not byte-equal (floats, any-valid-answer problems). Only
        // Accepted/WrongAnswer come from a normal finish; limits and crashes keep their verdict.
        if matches!(tr.verdict, Verdict::Accepted | Verdict::WrongAnswer)
            && let Some(c) = spec.custom
        {
            let stdout = r.files.get("stdout").map_or("", String::as_str);
            let check = evaluate_checker(spec.sandbox, c, &tc.input, &tc.expected_output, stdout);
            tr.verdict = match tokio::time::timeout_at(spec.deadline, check).await {
                Ok((v, _)) => v,
                Err(_) => {
                    tr.message = "checker skipped: job deadline exceeded".into();
                    Verdict::InternalError
                }
            };
        }
        results.push(tr);
    }
    Ok(results)
}

/// Interactive tests run one at a time within a batch; a failed call is an
/// internal error for that test only.
/// The request's shape: argument lists, file slots, copy-in paths with whether each was sent as
/// content or as a file id, and the pipe mapping. Never the contents.
fn redacted_request(cmds: &[Cmd], pipes: &[PipeMap]) -> Value {
    let shape = |c: &Cmd| {
        json!({
            "args": c.args,
            "files": c.files.iter().map(|f| json!({
                "name": f.name,
                "max": f.max,
                "pipe": f.is_pipe(),
            })).collect::<Vec<_>>(),
            "copyIn": c.copy_in.iter().map(|(path, file)| json!({
                "path": path,
                "kind": match file { CopyIn::Content(_) => "content", CopyIn::FileId(_) => "file" },
            })).collect::<Vec<_>>(),
            "copyOut": c.copy_out,
            "cpuLimit": c.cpu_limit,
            "clockLimit": c.clock_limit,
            "memoryLimit": c.memory_limit,
            "procLimit": c.proc_limit,
        })
    };
    json!({
        "cmd": cmds.iter().map(shape).collect::<Vec<_>>(),
        "pipeMapping": pipes,
    })
}

async fn run_interactive(
    spec: &RunSpec<'_>,
    it: &Program,
    from: usize,
    chunk: &[TestData],
) -> Vec<TestResult> {
    let mut results = Vec::with_capacity(chunk.len());
    for (i, tc) in chunk.iter().enumerate() {
        let idx = index(from + i);
        let (cmds, pipes) = interactive_cmds(
            spec.lang,
            spec.source,
            spec.file_id,
            spec.limits,
            spec.files,
            &tc.env,
            spec.caps,
            it,
            &tc.input,
            &tc.expected_output,
        );
        // The shape of the request, never its contents: the status that comes back may be one
        // this engine cannot map and a file entry is usually what it is about, but the bodies
        // carry the student's source and the test's input and expected output, which do not
        // belong in a log.
        let request = redacted_request(&cmds, &pipes);
        let out = tokio::time::timeout_at(spec.deadline, spec.sandbox.run_piped(cmds, pipes)).await;
        let failure = match out {
            Ok(Ok(rs)) if rs.len() >= 2 => Ok(rs),
            Ok(Ok(rs)) => Err(format!("sandbox returned {} results, want 2", rs.len())),
            Ok(Err(e)) => Err(e.to_string()),
            Err(_) => Err("job deadline exceeded".to_owned()),
        };
        let rs = match failure {
            Ok(rs) => rs,
            Err(reason) => {
                tracing::warn!(job_id = spec.job_id, test = idx, %reason, "interactive run failed");
                let mut tr = internal_error(idx);
                tr.message = truncate(&format!("interactive run failed: {reason}"), 512).to_owned();
                results.push(tr);
                continue;
            }
        };
        let (student, interactor) = (&rs[0], &rs[1]);
        let mut tr = base_result(student, idx);
        // A status this engine does not map is the judge failing, and it used to arrive with an
        // empty message: the verdict said internal_error and nothing said why. Name the status.
        if matches!(
            status_verdict(&student.status),
            Some(Verdict::InternalError)
        ) {
            // The message is stored with the test result, and the public result object has no
            // field for it, so a client sees internal_error and nothing else. Log it where an
            // operator and the e2e harness can both read it.
            tracing::warn!(
                job_id = spec.job_id,
                test = idx,
                sandbox_status = %student.status,
                exit_status = student.exit_status,
                interactor_status = %interactor.status,
                interactor_exit = interactor.exit_status,
                // A status like go-judge's "File Error" says a file entry was rejected and
                // nothing says which one.
                %request,
                "interactive sandbox status is not one this engine maps"
            );
            tr.message = truncate(
                &format!(
                    "sandbox status: {} (exit {})",
                    student.status, student.exit_status
                ),
                512,
            )
            .to_owned();
        }
        tr.verdict = match status_verdict(&student.status) {
            Some(v) => v,
            None if interactor.status == STATUS_ACCEPTED && interactor.exit_status == 0 => {
                Verdict::Accepted
            }
            None => {
                tr.stderr_preview = interactor.files.get("stderr").cloned().unwrap_or_default();
                // An interactor rejects an answer by exiting non-zero, which the sandbox
                // reports as its own status. Dying on SIGPIPE is a rejection too: the
                // student exited without reading its input, so the interactor was killed
                // writing to the closed pipe (#198). Any other signal is the interactor
                // crashing on its own, which is the judge failing, not the student.
                if matches!(
                    interactor.status.as_str(),
                    STATUS_ACCEPTED | STATUS_NONZERO_EXIT
                ) || (interactor.status == STATUS_SIGNALLED && interactor.exit_status == SIGPIPE)
                {
                    Verdict::WrongAnswer
                } else {
                    tracing::warn!(
                        job_id = spec.job_id,
                        test = idx,
                        interactor_status = %interactor.status,
                        interactor_exit = interactor.exit_status,
                        "interactor failed"
                    );
                    tr.message =
                        truncate(&format!("interactor failed: {}", interactor.status), 512)
                            .to_owned();
                    Verdict::InternalError
                }
            }
        };
        results.push(tr);
    }
    results
}
