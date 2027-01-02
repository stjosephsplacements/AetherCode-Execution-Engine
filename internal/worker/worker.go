package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/db"
	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/eventlog"
	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/metrics"
	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/model"
	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/queue"
	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/sandbox"
)

type Worker struct {
	pool            *pgxpool.Pool
	judge           *sandbox.Client
	consumer        *queue.DualConsumer
	pubsub          *queue.PubSub
	jobTimeout      time.Duration
	testParallelism int
	cc              *compileCache
	artifactGate    sync.RWMutex
	toolchainID     string
}

func New(pool *pgxpool.Pool, judge *sandbox.Client, consumer *queue.DualConsumer, pubsub *queue.PubSub, jobTimeout time.Duration, testParallelism int, compileCacheTTL time.Duration) *Worker {
	toolchain := os.Getenv("AC_JUDGE_TOOLCHAIN_ID")
	if toolchain == "" {
		compileCacheTTL = 0
	}
	return &Worker{
		pool:            pool,
		judge:           judge,
		consumer:        consumer,
		pubsub:          pubsub,
		jobTimeout:      jobTimeout,
		testParallelism: max(testParallelism, 1),
		cc:              newCompileCache(compileCacheTTL, nil),
		toolchainID:     toolchain,
	}
}

// ProcessFunc returns the worker's process function for use by reclaimers and legacy drain.
func (w *Worker) ProcessFunc() func(ctx context.Context, submissionID string) error {
	return w.process
}

func (w *Worker) Start(ctx context.Context, n int, wg *sync.WaitGroup) {
	for i := range n {
		consumer := fmt.Sprintf("go-%d-%d", os.Getpid(), i)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				panicked := w.runWorker(ctx, consumer)
				if !panicked || ctx.Err() != nil {
					return
				}
				slog.Warn("restarting worker after panic", "worker", consumer)
				time.Sleep(time.Second)
			}
		}()
	}
	wg.Go(func() { w.deliverTerminalEvents(ctx) })
	if w.cc.ttl > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ticker := time.NewTicker(w.cc.ttl)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					w.artifactGate.Lock()
					retired := w.cc.evictExpired()
					w.artifactGate.Unlock()
					for _, id := range retired {
						w.deleteArtifact(ctx, id)
					}
				}
			}
		}()
	}
	slog.Info("workers started", "count", n)
}

func (w *Worker) deleteArtifact(ctx context.Context, id string) {
	if id == "" {
		return
	}
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	if err := w.judge.DeleteFile(cleanupCtx, id); err != nil {
		slog.Warn("could not delete judge artifact", "id", id, "err", err)
	}
}

func (w *Worker) runWorker(ctx context.Context, consumer string) (panicked bool) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("worker panic recovered", "worker", consumer, "panic", r)
			panicked = true
		}
	}()
	w.consumer.Consume(ctx, consumer, func(ctx context.Context, submissionID string) error {
		return w.process(ctx, submissionID)
	})
	return false
}

type testData struct {
	Input              string
	ExpectedOutput     string
	CheckerType        string // "exact" | "token" | "float" | "custom"; empty means exact
	CheckerCode        string
	CheckerLanguage    string
	InteractorCode     string
	InteractorLanguage string
	Env                []string // caller env for the submission's run; nil means the language defaults only
}

type jobSpec struct {
	durable        bool
	tests          []testData
	limits         sandbox.RunLimits
	files          map[string]string
	compilerFlags  []string
	callbackURL    string
	callbackSecret string
	output         string
}

var errDurableInputUnavailable = errors.New("durable execution input unavailable")

func isAlreadyTerminal(err error) bool {
	return strings.Contains(err.Error(), "already terminal")
}

func (w *Worker) process(ctx context.Context, submissionID string) error {
	start := time.Now()

	jobCtx, jobCancel := context.WithTimeout(ctx, w.jobTimeout)
	defer jobCancel()

	id, err := uuid.Parse(submissionID)
	if err != nil {
		return fmt.Errorf("worker: invalid UUID: %w", err)
	}

	log := slog.With("submission_id", submissionID)

	// The job's tests live in Redis and do not depend on the database claim, so
	// the two round trips overlap. The result is read after the claim below.
	type loaded struct {
		spec jobSpec
		err  error
		took time.Duration
	}
	testsCh := make(chan loaded, 1)
	go func() {
		t := time.Now()
		spec, err := w.loadTests(jobCtx, submissionID)
		testsCh <- loaded{spec, err, time.Since(t)}
	}()

	claimStart := time.Now()
	sub, err := db.GetSubmission(jobCtx, w.pool, id)
	if err != nil {
		return fmt.Errorf("worker: get submission: %w", err)
	}

	if sub.Status == model.StatusCompleted || sub.Status == model.StatusFailed {
		log.Info("skipping already-finished submission", "status", sub.Status)
		return nil
	}

	owner := uuid.New()
	claimed, err := db.ClaimSubmission(jobCtx, w.pool, id, owner)
	if err != nil {
		return fmt.Errorf("worker: claim submission: %w", err)
	}
	if !claimed {
		return fmt.Errorf("worker: submission %s is not available for this attempt", id)
	}

	metrics.JobStageSeconds.WithLabelValues("claim").Observe(time.Since(claimStart).Seconds())

	// Count only jobs we've actually claimed; deferred duration also starts here.
	metrics.ActiveWorkers.Inc()
	defer metrics.ActiveWorkers.Dec()
	defer metrics.JobsDrain.Complete() // a failed job frees its slot too
	// finalVerdict is set just before each return so the deferred histogram gets labels.
	finalVerdict := string(model.VerdictInternalError)
	defer func() {
		metrics.JobProcessingDuration.WithLabelValues(sub.Language, finalVerdict).Observe(time.Since(start).Seconds())
	}()

	// Heartbeat — touch updated_at every 30s so the orphan reaper doesn't
	// re-enqueue a legitimately running job before its timeout expires.
	heartbeatCtx, heartbeatCancel := context.WithCancel(jobCtx)
	defer heartbeatCancel()
	go func() {
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-heartbeatCtx.Done():
				return
			case <-ticker.C:
				ok, err := db.RenewExecution(heartbeatCtx, w.pool, id, owner)
				if err != nil || !ok {
					jobCancel()
					return
				}
			}
		}
	}()

	// The job's tests and limits, fetched from Redis while the claim ran.
	loadedTests := <-testsCh
	metrics.JobStageSeconds.WithLabelValues("load_tests").Observe(loadedTests.took.Seconds())
	spec, err := loadedTests.spec, loadedTests.err
	if err != nil {
		if errors.Is(err, errDurableInputUnavailable) {
			return err
		}
		return w.failSubmission(jobCtx, id, owner, model.VerdictInternalError, fmt.Sprintf("load tests: %v", err), log)
	}
	if len(spec.tests) == 0 {
		return w.failSubmission(jobCtx, id, owner, model.VerdictInternalError, "no tests found", log)
	}

	lang, ok := sandbox.Languages[sub.Language]
	if !ok {
		return w.failSubmission(jobCtx, id, owner, model.VerdictInternalError, fmt.Sprintf("unknown language: %s", sub.Language), log)
	}

	// Compile step (for compiled languages)
	w.artifactGate.RLock()
	defer w.artifactGate.RUnlock()
	var fileID string
	if lang.Compiled {
		if err := db.UpdateSubmissionStatus(jobCtx, w.pool, id, model.StatusCompiling, owner); err != nil {
			if isAlreadyTerminal(err) {
				log.Info("submission became terminal before compile")
				return nil
			}
			return fmt.Errorf("worker: update status compiling: %w", err)
		}
		if err := w.pubsub.PublishEvent(jobCtx, eventlog.New(submissionID, eventlog.EventCompiling, nil)); err != nil {
			log.Warn("failed to publish COMPILING event", "err", err)
		}

		cacheKey := compileCacheKeyWithOptions(w.toolchainID+":"+sub.Language, sub.SourceCode, spec.files, spec.compilerFlags)
		// Jobs with the same source that arrive together share one compile.
		outcome, tier, err := w.cc.compile(jobCtx, cacheKey, func() (compileOutcome, error) {
			compileStart := time.Now()
			compileResult, err := w.compileWithOptions(jobCtx, lang, sub.SourceCode, spec.files, spec.compilerFlags)
			metrics.CompileDuration.WithLabelValues(sub.Language).Observe(time.Since(compileStart).Seconds())
			if err != nil {
				return compileOutcome{}, err
			}
			if compileResult.Status != sandbox.StatusAccepted {
				stderr := compileResult.Files["stderr"]
				if stderr == "" {
					stderr = compileResult.Files["stdout"]
				}
				if stderr == "" && compileResult.Error != "" {
					stderr = compileResult.Error
				}
				return compileOutcome{failed: true, stderr: stderr}, nil
			}
			compiledID := firstFileID(compileResult.FileIDs)
			if compiledID == "" {
				return compileOutcome{}, errors.New("no cached file returned from compile")
			}
			return compileOutcome{fileID: compiledID}, nil
		})
		if err != nil {
			return w.failSubmission(jobCtx, id, owner, model.VerdictInternalError, err.Error(), log)
		}
		if outcome.failed {
			finalVerdict = string(model.VerdictCompilationError)
			return w.failSubmission(jobCtx, id, owner, model.VerdictCompilationError, outcome.stderr, log)
		}
		fileID = outcome.fileID
		if w.cc.ttl == 0 {
			defer w.deleteArtifact(ctx, fileID)
		}
		switch tier {
		case cacheTierL1, cacheTierShared:
			metrics.CompileCacheL1HitsTotal.Inc()
			metrics.CompileCacheHitsTotal.Inc()
			log.Info("compile cache hit", "layer", "l1", "fileId", fileID)
		case cacheTierL2:
			metrics.CompileCacheL2HitsTotal.Inc()
			metrics.CompileCacheHitsTotal.Inc()
			log.Info("compile cache hit", "layer", "l2", "fileId", fileID)
		default:
			metrics.CompileCacheMissesTotal.Inc()
			log.Info("compiled", "fileId", fileID)
		}
	}

	// Run tests — only update status if we went through the compile phase
	// (interpreted languages are already in StatusRunning from the claim step).
	if lang.Compiled {
		if err := db.UpdateSubmissionStatus(jobCtx, w.pool, id, model.StatusRunning, owner); err != nil {
			if isAlreadyTerminal(err) {
				log.Info("submission became terminal before test run")
				return nil
			}
			return fmt.Errorf("worker: update status running: %w", err)
		}
	}
	if err := w.pubsub.PublishEvent(jobCtx, eventlog.New(submissionID, eventlog.EventRunning, nil)); err != nil {
		log.Warn("failed to publish RUNNING event", "err", err)
	}

	runStart := time.Now()
	results, totalCPU, peakMem, passed, overallVerdict, err := w.runTestsBatched(jobCtx, submissionID, lang, sub.SourceCode, spec.tests, fileID, spec.limits, spec.files, log)
	if err != nil {
		return w.failSubmission(jobCtx, id, owner, model.VerdictInternalError, fmt.Sprintf("batch run: %v", err), log)
	}

	// writeCtx survives signal cancellation so DB writes complete during graceful shutdown.
	// Created here (after sandbox execution) so the 15s budget covers only the write phase.
	writeCtx, writeCancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer writeCancel()

	metrics.JobStageSeconds.WithLabelValues("run").Observe(time.Since(runStart).Seconds())
	eventResults := verdictResultsFor(results, spec.output)

	effectiveCPU, effectiveMem := lang.Effective(spec.limits)
	verdictData := map[string]any{
		"verdict":                    overallVerdict,
		"tests_passed":               passed,
		"test_count":                 len(results),
		"cpu_time_ns":                totalCPU,
		"memory_bytes":               peakMem,
		"applied_cpu_limit_ns":       effectiveCPU,
		"applied_memory_limit_bytes": effectiveMem,
		"results":                    eventResults,
	}
	event := eventlog.New(submissionID, eventlog.EventVerdict, verdictData)
	persistStart := time.Now()
	if err := db.FinishExecution(writeCtx, w.pool, id, owner, results, overallVerdict, totalCPU, peakMem, passed, event); err != nil {
		if strings.Contains(err.Error(), "verdict already written") {
			log.Warn("duplicate execution detected, verdict already persisted")
			return nil
		}
		return fmt.Errorf("worker: write results+verdict: %w", err)
	}

	metrics.JobStageSeconds.WithLabelValues("persist").Observe(time.Since(persistStart).Seconds())
	publishStart := time.Now()
	if err := w.publishVerdict(writeCtx, id, event); err != nil {
		log.Error("failed to publish VERDICT event (DB has verdict, SSE client may not)", "err", err)
	}
	metrics.JobStageSeconds.WithLabelValues("publish").Observe(time.Since(publishStart).Seconds())

	if !spec.durable && spec.callbackURL != "" {
		go dispatchWebhook(context.WithoutCancel(ctx), spec.callbackURL, spec.callbackSecret, WebhookPayload{
			SubmissionID: submissionID,
			Verdict:      string(overallVerdict),
			TestsPassed:  passed,
			TestCount:    len(spec.tests),
			CPUTimeNs:    totalCPU,
			MemoryBytes:  peakMem,
			Timestamp:    time.Now().UTC(),
			Results:      eventResults,
		}, log, nil)
	}

	finalVerdict = string(overallVerdict)
	metrics.JobsProcessedTotal.WithLabelValues(string(overallVerdict)).Inc()

	log.Info("completed", "verdict", overallVerdict, "passed", passed, "total", len(spec.tests))
	return nil
}

func (w *Worker) loadTests(ctx context.Context, jobID string) (jobSpec, error) {
	id, err := uuid.Parse(jobID)
	if err != nil {
		return jobSpec{}, err
	}
	payload, err := db.ExecutionPayload(ctx, w.pool, id)
	if err != nil {
		return jobSpec{}, fmt.Errorf("%w: %w", errDurableInputUnavailable, err)
	}
	var set queue.TestSet
	if payload == nil {
		set, err = w.pubsub.GetTests(ctx, jobID)
	} else {
		set, err = w.pubsub.DecodeExecutionInput(payload)
	}
	if err != nil {
		return jobSpec{}, err
	}
	tests := make([]testData, len(set.Tests))
	for i, rt := range set.Tests {
		tests[i] = testData{
			Input:              rt.Input,
			ExpectedOutput:     rt.ExpectedOutput,
			CheckerType:        set.Checker,
			CheckerCode:        set.CheckerCode,
			CheckerLanguage:    set.CheckerLanguage,
			InteractorCode:     set.InteractorCode,
			InteractorLanguage: set.InteractorLanguage,
			Env:                rt.Env,
		}
	}
	return jobSpec{
		durable:        payload != nil,
		tests:          tests,
		limits:         set.Limits,
		files:          set.Files,
		compilerFlags:  set.CompilerFlags,
		callbackURL:    set.CallbackURL,
		callbackSecret: set.CallbackSecret,
		output:         set.Output,
	}, nil
}

// verdictResults builds the per-test entries of the VERDICT event. The caller
// supplied the tests, so every test carries its full output (bounded by the
// sandbox output limit) plus a 256-byte preview.
func verdictResults(results []model.TestResult) []map[string]any {
	return verdictResultsFor(results, model.OutputFull)
}

// verdictResultsFor is verdictResults with the caller's output mode: "preview"
// drops the full stdout and stderr, "none" drops the output text altogether.
// A large job's full output can run to megabytes per test, all of which goes
// through Redis and every SSE client, so callers that only need verdicts can
// leave it out.
func verdictResultsFor(results []model.TestResult, mode string) []map[string]any {
	out := verdictResultsFull(results)
	if mode == model.OutputPreview || mode == model.OutputNone {
		for _, entry := range out {
			delete(entry, "stdout")
			delete(entry, "stderr")
			if mode == model.OutputNone {
				delete(entry, "stdout_preview")
				delete(entry, "stderr_preview")
			}
		}
	}
	return out
}

func verdictResultsFull(results []model.TestResult) []map[string]any {
	out := make([]map[string]any, len(results))
	for i, r := range results {
		out[i] = map[string]any{
			"test_index":     r.TestIndex,
			"verdict":        r.Verdict,
			"cpu_time_ns":    r.CPUTimeNs,
			"memory_bytes":   r.MemoryBytes,
			"run_time_ns":    r.RunTimeNs,
			"exit_status":    r.ExitStatus,
			"sandbox_status": r.SandboxStatus,
			"message":        db.Truncate(r.Message, 512),
			"stdout_preview": db.Truncate(r.StdoutPreview, 256),
			"stderr_preview": db.Truncate(r.StderrPreview, 256),
			"stdout":         r.StdoutPreview,
			"stderr":         r.StderrPreview,
		}
	}
	return out
}

// jobBudget is the worst-case time a job needs: compiling plus every test
// running to its wall-clock limit, with slack for sandbox and DB round trips.
func jobBudget(lang sandbox.LangConfig, limits sandbox.RunLimits, tests int) time.Duration {
	cpu, _ := lang.Effective(limits)
	total := sandbox.ClockLimit(cpu) * uint64(tests) //nolint:gosec // G115: tests is a non-negative test count
	if lang.Compiled {
		total += sandbox.ClockLimit(lang.CompileCPU)
	}
	return time.Duration(total) + 15*time.Second //nolint:gosec // G115: total is a bounded ns budget, far below MaxInt64
}

func (w *Worker) compileWithOptions(ctx context.Context, lang sandbox.LangConfig, sourceCode string, files map[string]string, compilerFlags []string) (*sandbox.Result, error) {
	cmd := sandbox.BuildCompileCmdWithOptions(lang, sourceCode, files, compilerFlags)
	results, err := w.judge.Run(ctx, sandbox.Request{Cmd: []sandbox.Cmd{cmd}})
	if err != nil {
		return nil, fmt.Errorf("compile: %w", err)
	}
	if len(results) == 0 {
		return nil, fmt.Errorf("compile: empty response")
	}
	return &results[0], nil
}

// maxBatchSize caps the number of test Cmds sent in a single go-judge /run call.
// go-judge runs them in parallel up to its -parallelism flag; sending too many
// in one request risks OOM or long response times. Excess tests are sent in
// subsequent batches.
const maxBatchSize = 32

// sigpipe is how the sandbox reports an interactor killed writing to the pipe a
// student's early exit already closed: a rejection, not a judge failure.
const sigpipe = 13

// runTestsBatched sends all tests to go-judge in batched /run calls instead of
// one HTTP round-trip per test. go-judge executes the Cmds in the batch in
// parallel (up to its -parallelism setting), so a 10-test submission that took
// 10 sequential round-trips now completes in ~1 round-trip wall-clock time.
func (w *Worker) runTestsBatched(ctx context.Context, jobID string, lang sandbox.LangConfig, sourceCode string, tests []testData, fileID string, limits sandbox.RunLimits, extraFiles map[string]string, log *slog.Logger) (results []model.TestResult, totalCPU, peakMem int64, passed int, overallVerdict model.Verdict, err error) {
	overallVerdict = model.VerdictAccepted
	results = make([]model.TestResult, 0, len(tests))

	// For interpreted languages with multiple tests, pre-cache the source file
	// so each test Cmd uses a fileID reference instead of embedding the full source.
	if !lang.Compiled && !lang.StdinIsSource && fileID == "" && len(tests) > 1 {
		cacheCmd := sandbox.BuildCacheSourceCmd(lang, sourceCode)
		cacheResults, cacheErr := w.judge.Run(ctx, sandbox.Request{Cmd: []sandbox.Cmd{cacheCmd}})
		if cacheErr == nil && len(cacheResults) == 1 && cacheResults[0].Status == sandbox.StatusAccepted {
			fileID = firstFileID(cacheResults[0].FileIDs)
			if fileID != "" {
				log.Debug("cached interpreted source", "fileId", fileID)
				defer w.deleteArtifact(ctx, fileID)
			}
		}
		// Non-fatal: falls back to inlining source in each Cmd
	}

	// If custom checker is requested, prepare it (compile/cache) before running tests.
	var custom *sandboxProgram
	if len(tests) > 0 && tests[0].CheckerType == "custom" && tests[0].CheckerCode != "" {
		c, err := prepareSandboxProgram(ctx, "checker", tests[0].CheckerLanguage, tests[0].CheckerCode, w.cc, w.judge, log)
		if err != nil {
			return nil, 0, 0, 0, model.VerdictInternalError, fmt.Errorf("custom checker setup: %w", err)
		}
		custom = c
		if w.cc.ttl == 0 {
			defer w.deleteArtifact(ctx, custom.fileID)
		}
	}

	// If interactive interactor is provided, prepare it before running tests.
	var it *sandboxProgram
	if len(tests) > 0 && tests[0].InteractorCode != "" {
		sp, err := prepareSandboxProgram(ctx, "interactor", tests[0].InteractorLanguage, tests[0].InteractorCode, w.cc, w.judge, log)
		if err != nil {
			return nil, 0, 0, 0, model.VerdictInternalError, fmt.Errorf("interactor setup: %w", err)
		}
		it = sp
		if w.cc.ttl == 0 {
			defer w.deleteArtifact(ctx, it.fileID)
		}
	}

	for batchStart := 0; batchStart < len(tests); batchStart += maxBatchSize {
		if ctx.Err() != nil {
			log.Warn("job context expired, skipping remaining tests", "completed", batchStart, "total", len(tests))
			for j := batchStart; j < len(tests); j++ {
				results = append(results, model.TestResult{TestIndex: j, Verdict: model.VerdictInternalError})
			}
			if overallVerdict == model.VerdictAccepted {
				overallVerdict = model.VerdictInternalError
			}
			return results, totalCPU, peakMem, passed, overallVerdict, nil
		}

		batchEnd := min(batchStart+maxBatchSize, len(tests))
		batch := tests[batchStart:batchEnd]

		if it != nil {
			// For interactive runs, execute one-by-one with bidirectional pipeMapping
			for i, tc := range batch {
				interactiveCmds, pipeMapping := buildInteractiveCmds(lang, sourceCode, fileID, limits, extraFiles, tc.Env, it, tc.Input, tc.ExpectedOutput)
				runResults, runErr := w.judge.Run(ctx, sandbox.Request{
					Cmd:         interactiveCmds,
					PipeMapping: pipeMapping,
				})
				testIndex := batchStart + i
				if runErr != nil || len(runResults) < 2 {
					tr := model.TestResult{TestIndex: testIndex, Verdict: model.VerdictInternalError}
					results = append(results, tr)
					if overallVerdict == model.VerdictAccepted {
						overallVerdict = model.VerdictInternalError
					}
					continue
				}

				studentRes := runResults[0]
				interactorRes := runResults[1]

				tr := model.TestResult{
					TestIndex:     testIndex,
					CPUTimeNs:     int64(studentRes.Time),    //nolint:gosec // go-judge reports CPU time in ns
					MemoryBytes:   int64(studentRes.Memory),  //nolint:gosec // go-judge reports memory in bytes
					RunTimeNs:     int64(studentRes.RunTime), //nolint:gosec // go-judge reports wall-clock run time in ns
					ExitStatus:    studentRes.ExitStatus,
					SandboxStatus: studentRes.Status,
					Message:       studentRes.Error,
					StdoutPreview: studentRes.Files["stdout"],
					StderrPreview: studentRes.Files["stderr"],
				}

				switch studentRes.Status {
				case sandbox.StatusAccepted:
					if interactorRes.Status == sandbox.StatusAccepted && interactorRes.ExitStatus == 0 {
						tr.Verdict = model.VerdictAccepted
					} else {
						tr.StderrPreview = interactorRes.Files["stderr"]
						switch {
						case interactorRes.Status == sandbox.StatusAccepted,
							interactorRes.Status == sandbox.StatusNonzeroExit,
							interactorRes.Status == sandbox.StatusSignalled && interactorRes.ExitStatus == sigpipe:
							// A non-zero exit, which the sandbox reports as its own
							// status, is how an interactor rejects an answer. Dying on
							// SIGPIPE is a rejection too: the student exited without
							// reading its input, so the interactor was killed writing to
							// the closed pipe (#198). Any other signal is the interactor
							// crashing on its own, which is the judge failing.
							tr.Verdict = model.VerdictWrongAnswer
						default:
							tr.Verdict = model.VerdictInternalError
							tr.Message = "interactor failed: " + interactorRes.Status
						}
					}
				case sandbox.StatusTimeLimitEx:
					tr.Verdict = model.VerdictTimeLimitEx
				case sandbox.StatusMemoryLimitEx:
					tr.Verdict = model.VerdictMemoryLimitEx
				case sandbox.StatusOutputLimitEx:
					tr.Verdict = model.VerdictOutputLimitEx
				case sandbox.StatusNonzeroExit, sandbox.StatusSignalled:
					tr.Verdict = model.VerdictRuntimeError
				default:
					tr.Verdict = model.VerdictInternalError
				}

				results = append(results, tr)
				totalCPU += tr.CPUTimeNs
				if tr.MemoryBytes > peakMem {
					peakMem = tr.MemoryBytes
				}
				if tr.Verdict == model.VerdictAccepted {
					passed++
				} else if overallVerdict == model.VerdictAccepted {
					overallVerdict = tr.Verdict
				}
			}
		} else {
			cmds := make([]sandbox.Cmd, len(batch))
			for i, tc := range batch {
				cmds[i] = sandbox.BuildRunCmdWithOptions(lang, sourceCode, tc.Input, fileID, limits, extraFiles, tc.Env)
			}

			batchResults, runErr := w.judge.Run(ctx, sandbox.Request{Cmd: cmds})
			if runErr != nil {
				return nil, 0, 0, 0, model.VerdictInternalError, fmt.Errorf("batch run (tests %d-%d): %w", batchStart, batchEnd-1, runErr)
			}
			if len(batchResults) != len(batch) {
				return nil, 0, 0, 0, model.VerdictInternalError, fmt.Errorf("batch run: expected %d results, got %d", len(batch), len(batchResults))
			}

			for i := range batch {
				r := batchResults[i]
				testIndex := batchStart + i
				tc := batch[i]
				tr := judgeResult(r, testIndex, tc.ExpectedOutput, tc.CheckerType)
				// A custom checker owns acceptance: it runs for every test that completed normally, so it can
				// accept output that is not byte-equal (floats, any-valid-answer problems). Limits and crashes
				// keep their verdict; only Accepted and WrongAnswer come from a normal finish.
				if (tr.Verdict == model.VerdictAccepted || tr.Verdict == model.VerdictWrongAnswer) && custom != nil {
					// Run custom checker against input, expected, and actual stdout
					cVerdict, _ := w.evaluateCustomChecker(ctx, custom, tc.Input, tc.ExpectedOutput, r.Files["stdout"])
					tr.Verdict = cVerdict
				}
				results = append(results, tr)
				totalCPU += tr.CPUTimeNs
				if tr.MemoryBytes > peakMem {
					peakMem = tr.MemoryBytes
				}
				if tr.Verdict == model.VerdictAccepted {
					passed++
				} else if overallVerdict == model.VerdictAccepted {
					overallVerdict = tr.Verdict
				}
			}
		}

		if w.pubsub != nil {
			if err := w.pubsub.PublishEvent(ctx, eventlog.New(jobID, eventlog.EventTestResult, map[string]any{
				"completed":  batchEnd,
				"total":      len(tests),
				"passed":     passed,
				"batch_from": batchStart,
				"batch_to":   batchEnd - 1,
			})); err != nil && log != nil {
				log.Warn("failed to publish TEST_RESULT event", "err", err)
			}
		}
	}

	return results, totalCPU, peakMem, passed, overallVerdict, nil
}

// judgeResult converts a single go-judge sandbox.Result into a model.TestResult.
func judgeResult(r sandbox.Result, testIndex int, expectedOutput, checkerType string) model.TestResult {
	tr := model.TestResult{
		TestIndex:     testIndex,
		CPUTimeNs:     int64(r.Time),    //nolint:gosec // go-judge reports CPU time in ns (non-negative)
		MemoryBytes:   int64(r.Memory),  //nolint:gosec // go-judge reports memory usage in bytes (non-negative)
		RunTimeNs:     int64(r.RunTime), //nolint:gosec // go-judge reports wall-clock run time in ns
		ExitStatus:    r.ExitStatus,
		SandboxStatus: r.Status,
		Message:       r.Error,
		StdoutPreview: r.Files["stdout"],
		StderrPreview: r.Files["stderr"],
	}

	switch r.Status {
	case sandbox.StatusAccepted:
		tr.Verdict = JudgeOutput(checkerType, expectedOutput, r.Files["stdout"])
	case sandbox.StatusTimeLimitEx:
		tr.Verdict = model.VerdictTimeLimitEx
	case sandbox.StatusMemoryLimitEx:
		tr.Verdict = model.VerdictMemoryLimitEx
	case sandbox.StatusOutputLimitEx:
		tr.Verdict = model.VerdictOutputLimitEx
	case sandbox.StatusNonzeroExit, sandbox.StatusSignalled:
		tr.Verdict = model.VerdictRuntimeError
	default:
		tr.Verdict = model.VerdictInternalError
	}

	return tr
}

const maxStderrBytes = 4096

func (w *Worker) failSubmission(ctx context.Context, id, owner uuid.UUID, verdict model.Verdict, stderr string, log *slog.Logger) error {
	stderr = db.Truncate(stderr, maxStderrBytes)

	// Detached context so the DB write completes even during graceful shutdown.
	writeCtx, writeCancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer writeCancel()

	if err := db.UpdateSubmissionVerdict(writeCtx, w.pool, id, model.StatusFailed, verdict, stderr, 0, 0, 0, 0, owner); err != nil {
		if strings.Contains(err.Error(), "verdict already written") {
			log.Warn("duplicate execution detected in failSubmission, verdict already persisted")
			return nil
		}
		return fmt.Errorf("worker: failSubmission update verdict: %w", err)
	}

	verdictData := map[string]any{
		"verdict":        verdict,
		"compile_stderr": stderr,
	}
	if err := w.publishVerdict(writeCtx, id, eventlog.New(id.String(), eventlog.EventVerdict, verdictData)); err != nil {
		log.Error("failed to publish VERDICT event for failed submission", "err", err)
	}

	metrics.JobsProcessedTotal.WithLabelValues(string(verdict)).Inc()

	log.Info("submission failed", "verdict", verdict)
	return nil
}

func (w *Worker) publishVerdict(ctx context.Context, id uuid.UUID, event eventlog.Event) error {
	if err := w.pubsub.PublishEvent(ctx, event); err != nil {
		return err
	}
	return db.MarkTerminalPublished(ctx, w.pool, id)
}

func (w *Worker) deliverTerminalEvents(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		delivery, err := db.ClaimTerminalDelivery(ctx, w.pool)
		if err != nil {
			slog.Warn("terminal delivery lookup failed", "err", err)
			continue
		}
		if delivery == nil {
			continue
		}
		id, err := uuid.Parse(delivery.Event.JobID)
		if err != nil {
			slog.Warn("terminal delivery has an invalid ID")
			continue
		}
		if delivery.Publish {
			notify, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := w.pubsub.PublishEvent(notify, delivery.Event)
			if err == nil {
				err = db.MarkTerminalPublished(notify, w.pool, id)
			}
			cancel()
			if err != nil {
				slog.Warn("terminal event publication failed", "submission_id", id, "err", err)
			}
		}
		if delivery.Callback == nil {
			continue
		}
		url, secret, err := w.pubsub.DecodeCallback(delivery.Callback)
		delivered := false
		if err == nil {
			payload := WebhookPayload{SubmissionID: id.String(), Timestamp: time.UnixMilli(delivery.Event.Timestamp)}
			data, encodeErr := json.Marshal(delivery.Event.Data)
			if encodeErr == nil && json.Unmarshal(data, &payload) == nil {
				delivered = dispatchWebhook(ctx, url, secret, payload, slog.With("submission_id", id), nil)
			}
		}
		if err := db.RecordCallbackAttempt(ctx, w.pool, id, delivered); err != nil {
			slog.Warn("could not record webhook attempt", "submission_id", id, "err", err)
		}
	}
}
