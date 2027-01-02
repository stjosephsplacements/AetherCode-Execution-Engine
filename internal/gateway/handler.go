package gateway

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/url"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	dto "github.com/prometheus/client_model/go"
	"github.com/redis/go-redis/v9"

	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/auth"
	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/db"
	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/eventlog"
	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/metrics"
	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/model"
	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/queue"
	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/ratelimit"
	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/sandbox"
)

const streamTokenTTL = 30 * time.Minute // matches sseMaxLifetime with margin
const streamTokenKeyPrefix = "ac:stoken:"

// newStreamToken generates a 20-byte cryptographically random token and stores
// it in Redis keyed to the job ID. Unauthenticated callers must present it to
// open the SSE stream, preventing UUIDv7-guessing attacks.
func newStreamToken(ctx context.Context, rdb *redis.Client, jobID string) (string, error) {
	token, err := generateStreamToken()
	if err != nil {
		return "", err
	}
	if err := rdb.Set(ctx, streamTokenKeyPrefix+jobID, token, streamTokenTTL).Err(); err != nil {
		return "", fmt.Errorf("stream token: store: %w", err)
	}
	return token, nil
}

func generateStreamToken() (string, error) {
	b := make([]byte, 20)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("stream token: generate: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

// verifyStreamToken checks that token matches the stored token for jobID.
// Returns true on match; false on mismatch, missing key, or Redis error (fail closed).
func verifyStreamToken(ctx context.Context, rdb *redis.Client, jobID, token string) bool {
	if token == "" {
		return false
	}
	stored, err := rdb.Get(ctx, streamTokenKeyPrefix+jobID).Result()
	if err != nil {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(stored), []byte(token)) == 1
}

func (h *Handler) verifyJobToken(ctx context.Context, id uuid.UUID, token string) bool {
	return token != "" && (verifyStreamToken(ctx, h.rdb, id.String(), token) ||
		h.pool != nil && db.VerifyExecutionToken(ctx, h.pool, id, token))
}

// checkOwnership verifies that the caller owns sub. For authenticated callers it
// checks tenant and user ID; for unauthenticated callers it verifies the stream_token.
// Writes the appropriate error response and returns false when access is denied.
func (h *Handler) checkOwnership(ctx context.Context, w http.ResponseWriter, sub *model.Submission, identity auth.Identity, hasAuth bool, streamToken string) bool {
	if hasAuth {
		if sub.TenantID != identity.TenantID || sub.UserID == nil || *sub.UserID != identity.UserID {
			jsonError(w, "not found", http.StatusNotFound)
			return false
		}
		return true
	}
	tokenCtx, tokenCancel := context.WithTimeout(context.Background(), 2*time.Second)
	valid := h.verifyJobToken(tokenCtx, sub.ID, streamToken)
	tokenCancel()
	if !valid {
		jsonError(w, "invalid or missing stream_token", http.StatusUnauthorized)
		return false
	}
	return true
}

// Version is set at build time via ldflags.
var Version = "dev"

type Handler struct {
	pool                   *pgxpool.Pool
	appPool                *pgxpool.Pool
	submitStream           *queue.Stream
	runStream              *queue.Stream
	bulkStream             *queue.Stream
	pubsub                 *queue.PubSub
	judge                  *sandbox.Client
	rdb                    *redis.Client
	rateLimiter            *ratelimit.Limiter
	unauthLimiter          *ratelimit.Limiter // nil when unauth rate limiting is disabled
	admissionMaxQueueDepth int
	ingestSem              chan struct{}
	startTime              time.Time
	workerCount            int
	trustedProxies         []*net.IPNet
	// wsOriginPatterns are the browser origins the WebSocket handshake accepts
	// in addition to the request host, as scheme://host[:port] patterns. Empty
	// keeps the library default: same-origin only. Set before serving.
	wsOriginPatterns []string
	// available is the last language probe: language id to whether its
	// executables exist in the sandbox. Nil until the first probe succeeds, in
	// which case every language is accepted.
	available                atomic.Pointer[map[string]bool]
	requireExecutionIdentity bool
	jobTimeout               time.Duration
}

// SetExecutionPolicy configures the execution route before serving.
func (h *Handler) SetExecutionPolicy(required bool, timeout time.Duration) {
	h.requireExecutionIdentity = required
	h.jobTimeout = timeout
}

func (h *Handler) SetAppPool(pool *pgxpool.Pool) {
	h.appPool = pool
}

func (h *Handler) publicSubmission(ctx context.Context, id uuid.UUID, identity auth.Identity, authenticated bool) (*model.Submission, error) {
	if authenticated && h.appPool != nil {
		return db.GetOwnedSubmission(ctx, h.appPool, id, identity.TenantID, identity.UserID)
	}
	return db.GetSubmission(ctx, h.pool, id)
}

func (h *Handler) publicTestResults(ctx context.Context, id uuid.UUID, identity auth.Identity, authenticated bool) ([]model.TestResult, error) {
	if !authenticated || h.appPool == nil {
		return db.GetTestResults(ctx, h.pool, id)
	}
	tx, err := db.CallerTransaction(ctx, h.appPool, identity.TenantID, identity.UserID)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	results, err := db.GetTestResults(ctx, tx, id)
	if err != nil {
		return nil, err
	}
	return results, tx.Commit(ctx)
}

func NewHandler(pool *pgxpool.Pool, submitStream, runStream *queue.Stream, pubsub *queue.PubSub, judge *sandbox.Client, rdb *redis.Client, rateLimiter *ratelimit.Limiter, unauthLimiter *ratelimit.Limiter, admissionMaxQueueDepth int, workerCount int, trustedProxies []*net.IPNet) *Handler {
	return NewTieredHandler(pool, submitStream, runStream, nil, pubsub, judge, rdb, rateLimiter, unauthLimiter, admissionMaxQueueDepth, workerCount, trustedProxies)
}

// NewTieredHandler creates a Handler with full 3-tier priority stream support.
func NewTieredHandler(pool *pgxpool.Pool, submitStream, runStream, bulkStream *queue.Stream, pubsub *queue.PubSub, judge *sandbox.Client, rdb *redis.Client, rateLimiter *ratelimit.Limiter, unauthLimiter *ratelimit.Limiter, admissionMaxQueueDepth int, workerCount int, trustedProxies []*net.IPNet) *Handler {
	return &Handler{
		pool:                   pool,
		submitStream:           submitStream,
		runStream:              runStream,
		bulkStream:             bulkStream,
		pubsub:                 pubsub,
		judge:                  judge,
		rdb:                    rdb,
		rateLimiter:            rateLimiter,
		unauthLimiter:          unauthLimiter,
		admissionMaxQueueDepth: admissionMaxQueueDepth,
		ingestSem:              make(chan struct{}, 512),
		startTime:              time.Now(),
		workerCount:            workerCount,
		jobTimeout:             90 * time.Second,
		trustedProxies:         trustedProxies,
	}
}

// SetWSCrossOriginPatterns sets the browser origins the /api/v1/ws handshake
// accepts, as scheme://host[:port] patterns (see CORSMiddleware.OriginPatterns). Call it
// before the server starts serving. Without it the handshake library accepts
// same-origin requests only, so a browser app on an origin that
// AC_CORS_ALLOWED_ORIGINS allows over HTTP is refused at the upgrade.
func (h *Handler) SetWSCrossOriginPatterns(patterns []string) {
	h.wsOriginPatterns = patterns
}

func (h *Handler) Register(mux *http.ServeMux) {
	mux.HandleFunc("POST /api/v1/execute", h.HandleExecute)
	mux.HandleFunc("GET /api/v1/stream", h.HandleStream)
	mux.HandleFunc("GET /api/v1/ws", h.HandleWS)
	mux.HandleFunc("GET /api/v1/health", h.HandleHealth)
	mux.HandleFunc("GET /api/v1/languages", h.HandleLanguages)
	mux.HandleFunc("GET /api/v1/submissions/{id}", h.HandleGetSubmission)
	mux.HandleFunc("DELETE /api/v1/submissions/{id}", h.HandleCancel)
}

type executeRequest struct {
	Language       string      `json:"language"`
	SourceCode     string      `json:"source_code"`
	IdempotencyKey *string     `json:"idempotency_key"`
	Tests          []testInput `json:"tests"`
	// Optional limits; omitted means the language defaults.
	TimeLimitMs   *uint64 `json:"time_limit_ms"`
	MemoryLimitKb *uint64 `json:"memory_limit_kb"`
	// Optional run controls: stack size (KB), process/thread count, and
	// command-line arguments passed to the program on every test.
	StackLimitKb *uint64  `json:"stack_limit_kb"`
	MaxProcesses *uint64  `json:"max_processes"`
	Args         []string `json:"args,omitempty"`
	// Optional output checker: exact (default), token, float, or custom.
	Checker string `json:"checker"`
	// Optional custom checker source code and language (e.g. "python", "cpp").
	CheckerCode     string `json:"checker_code,omitempty"`
	CheckerLanguage string `json:"checker_language,omitempty"`
	// Optional interactive interactor source code and language for interactive problems.
	InteractorCode     string `json:"interactor_code,omitempty"`
	InteractorLanguage string `json:"interactor_language,omitempty"`
	// Optional multi-file submission map: {"helper.h": "...", "solution.cpp": "..."}
	Files map[string]string `json:"files,omitempty"`
	// Optional whitelisted compiler flags: ["-O3", "-std=c++20"]
	CompilerFlags []string `json:"compiler_flags,omitempty"`
	// Optional env for every test's run: ["TZ=UTC"]. A test's own env
	// overrides entries with the same key.
	Env []string `json:"env,omitempty"`
	// Optional webhook notification URL and secret for offline or bulk submissions
	CallbackURL    string `json:"callback_url,omitempty"`
	CallbackSecret string `json:"callback_secret,omitempty"`
	// Optional priority tier: "run" (default / interactive), "submit" (contest / assessment), or "bulk" (batch re-judge).
	Priority string `json:"priority"`
	// Optional output mode: "full" (default), "preview" (256-byte previews only) or "none".
	Output string `json:"output"`

	// Mode and ProblemVersionID exist only to reject legacy submit-mode requests.
	Mode             string  `json:"mode"`
	ProblemVersionID *string `json:"problem_version_id"`
}

type testInput struct {
	Input          string   `json:"input"`
	ExpectedOutput string   `json:"expected_output"`
	Env            []string `json:"env,omitempty"`
}

type executeResponse struct {
	JobID       string `json:"job_id"`
	StreamToken string `json:"stream_token,omitempty"` // unauthenticated callers must present this to stream
}

const maxSourceSize = 64 * 1024 // 64KB
const maxTests = 100
const maxTestDataSize = 8 << 20  // 8MB per test input/output
const maxBodySize = 64 << 20     // whole request
const maxIdempotencyKeyLen = 255 // bytes; matches typical DB index page size
const maxCallbackSecretLen = 256 // bytes; cap to prevent DoS via oversized secrets

func (h *Handler) HandleExecute(w http.ResponseWriter, r *http.Request) {
	identity, hasAuth := auth.GetIdentity(r.Context())
	if h.requireExecutionIdentity && !hasAuth {
		jsonError(w, "authentication required", http.StatusUnauthorized)
		return
	}
	ct := r.Header.Get("Content-Type")
	if ct == "" || !strings.HasPrefix(ct, "application/json") {
		jsonError(w, "Content-Type must be application/json", http.StatusUnsupportedMediaType)
		return
	}

	// Limit concurrent handler goroutines to prevent PG pool exhaustion
	select {
	case h.ingestSem <- struct{}{}:
		defer func() { <-h.ingestSem }()
	default:
		w.Header().Set("Retry-After", "1")
		jsonError(w, "server is busy, try again later", http.StatusTooManyRequests)
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxBodySize)

	var req executeRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		jsonError(w, "invalid JSON", http.StatusBadRequest)
		return
	}

	if (req.Mode != "" && req.Mode != "run") || (req.ProblemVersionID != nil && *req.ProblemVersionID != "") {
		jsonError(w, "mode=submit and problem_version_id are no longer supported; send tests in the request body", http.StatusBadRequest)
		return
	}

	if _, ok := sandbox.Languages[req.Language]; !ok {
		jsonError(w, "unsupported language", http.StatusBadRequest)
		return
	}
	if !h.languageAvailable(req.Language) {
		jsonError(w, "language "+req.Language+" is not installed on this engine", http.StatusBadRequest)
		return
	}
	if len(req.SourceCode) == 0 {
		jsonError(w, "source_code is required", http.StatusBadRequest)
		return
	}
	if len(req.SourceCode) > maxSourceSize {
		jsonError(w, "source_code exceeds 64KB", http.StatusBadRequest)
		return
	}

	ctx := r.Context()

	if len(req.Tests) == 0 {
		jsonError(w, "at least one test is required", http.StatusBadRequest)
		return
	}
	if len(req.Tests) > maxTests {
		jsonError(w, "too many tests (max 100)", http.StatusBadRequest)
		return
	}
	for _, t := range req.Tests {
		if len(t.Input) > maxTestDataSize || len(t.ExpectedOutput) > maxTestDataSize {
			jsonError(w, "test input/output exceeds 8MB", http.StatusBadRequest)
			return
		}
	}
	if err := sandbox.ValidateEnv(req.Env); err != nil {
		jsonError(w, "env: "+err.Error(), http.StatusBadRequest)
		return
	}
	// Merge the submission-level env into each test once, here, so the queue
	// and worker only ever handle a single per-test list. The merged list is
	// re-validated because the caps apply to what actually reaches the sandbox.
	testEnvs := make([][]string, len(req.Tests))
	for i, t := range req.Tests {
		if err := sandbox.ValidateEnv(t.Env); err != nil {
			jsonError(w, fmt.Sprintf("tests[%d].env: %v", i, err), http.StatusBadRequest)
			return
		}
		merged := sandbox.MergeEnv(req.Env, t.Env)
		if err := sandbox.ValidateEnv(merged); err != nil {
			jsonError(w, fmt.Sprintf("tests[%d].env: %v", i, err), http.StatusBadRequest)
			return
		}
		testEnvs[i] = merged
	}
	if !model.ValidChecker(req.Checker) {
		jsonError(w, "checker must be one of: exact, token, float, custom", http.StatusBadRequest)
		return
	}
	if req.Checker == "custom" || req.CheckerCode != "" {
		if req.CheckerCode == "" {
			jsonError(w, "checker_code is required when checker is custom", http.StatusBadRequest)
			return
		}
		if len(req.CheckerCode) > maxSourceSize {
			jsonError(w, "checker_code exceeds 64KB", http.StatusBadRequest)
			return
		}
		if req.CheckerLanguage == "" {
			req.CheckerLanguage = "python" // default checker language
		}
		if _, ok := sandbox.Languages[req.CheckerLanguage]; !ok {
			jsonError(w, "unsupported checker_language", http.StatusBadRequest)
			return
		}
		if !h.languageAvailable(req.CheckerLanguage) {
			jsonError(w, "checker_language "+req.CheckerLanguage+" is not installed on this engine", http.StatusBadRequest)
			return
		}
		req.Checker = "custom"
	}
	if req.InteractorCode != "" {
		if len(req.InteractorCode) > maxSourceSize {
			jsonError(w, "interactor_code exceeds 64KB", http.StatusBadRequest)
			return
		}
		if req.InteractorLanguage == "" {
			req.InteractorLanguage = "python"
		}
		if _, ok := sandbox.Languages[req.InteractorLanguage]; !ok {
			jsonError(w, "unsupported interactor_language", http.StatusBadRequest)
			return
		}
		if !h.languageAvailable(req.InteractorLanguage) {
			jsonError(w, "interactor_language "+req.InteractorLanguage+" is not installed on this engine", http.StatusBadRequest)
			return
		}
	}
	if len(req.Files) > 0 {
		if err := sandbox.ValidateFiles(req.Files, 10, 128<<10); err != nil {
			jsonError(w, err.Error(), http.StatusBadRequest)
			return
		}
	}
	if len(req.CompilerFlags) > 0 {
		if err := sandbox.ValidateCompilerFlags(req.Language, req.CompilerFlags); err != nil {
			jsonError(w, err.Error(), http.StatusBadRequest)
			return
		}
	}
	if req.CallbackURL != "" {
		parsedURL, err := url.ParseRequestURI(req.CallbackURL)
		if err != nil || (parsedURL.Scheme != "http" && parsedURL.Scheme != "https") {
			jsonError(w, "invalid callback_url", http.StatusBadRequest)
			return
		}
		if req.CallbackSecret == "" {
			slog.Warn("callback_url set without callback_secret; webhook deliveries will be unsigned")
		}
	}
	if len(req.CallbackSecret) > maxCallbackSecretLen {
		jsonError(w, "callback_secret exceeds 256 bytes", http.StatusBadRequest)
		return
	}
	if !model.ValidOutputMode(req.Output) {
		jsonError(w, "output must be one of: full, preview, none", http.StatusBadRequest)
		return
	}
	if !model.ValidPriority(req.Priority) {
		jsonError(w, "priority must be one of: run, submit, bulk", http.StatusBadRequest)
		return
	}

	var limits sandbox.RunLimits
	if req.TimeLimitMs != nil {
		limits.CPU = *req.TimeLimitMs * 1_000_000
		if limits.CPU < sandbox.MinRunCPU || limits.CPU > sandbox.MaxRunCPU {
			jsonError(w, "time_limit_ms must be between 100 and 20000", http.StatusBadRequest)
			return
		}
	}
	if req.MemoryLimitKb != nil {
		limits.Memory = *req.MemoryLimitKb * 1024
		if limits.Memory < sandbox.MinRunMem || limits.Memory > sandbox.MaxRunMem {
			jsonError(w, "memory_limit_kb must be between 16384 and 2097152", http.StatusBadRequest)
			return
		}
	}

	if req.StackLimitKb != nil {
		limits.Stack = *req.StackLimitKb * 1024
		if limits.Stack < sandbox.MinRunStack || limits.Stack > sandbox.MaxRunStack {
			jsonError(w, "stack_limit_kb must be between 1024 and 1048576", http.StatusBadRequest)
			return
		}
	}
	if req.MaxProcesses != nil {
		limits.Procs = *req.MaxProcesses
		if limits.Procs < sandbox.MinRunProcs || limits.Procs > sandbox.MaxRunProcs {
			jsonError(w, "max_processes must be between 1 and 512", http.StatusBadRequest)
			return
		}
	}
	if err := sandbox.ValidateArgs(req.Args); err != nil {
		jsonError(w, "args: "+err.Error(), http.StatusBadRequest)
		return
	}
	if len(req.Args) > 0 && sandbox.Languages[req.Language].StdinIsSource {
		jsonError(w, "args are not supported for "+req.Language, http.StatusBadRequest)
		return
	}
	limits.Args = req.Args

	// Per-user rate limiting for authenticated callers.
	if hasAuth {
		if rlResult := h.rateLimiter.Check(ctx, identity.UserID); !rlResult.Allowed {
			metrics.RateLimitRejections.WithLabelValues("user").Inc()
			retryAfter := int(math.Ceil(rlResult.RetryAfter.Seconds()))
			w.Header().Set("Retry-After", strconv.Itoa(retryAfter))
			jsonError(w, "rate limit exceeded", http.StatusTooManyRequests)
			return
		}
	}

	// Per-IP rate limiting for unauthenticated callers (when enabled via AC_RATE_LIMIT_UNAUTH_PER_MINUTE).
	// Disabled by default (perMinute=0) to preserve the existing trusted-backend behaviour.
	if !hasAuth && h.unauthLimiter != nil {
		if rlResult := h.unauthLimiter.CheckIP(ctx, remoteIP(r, h.trustedProxies)); !rlResult.Allowed {
			metrics.RateLimitRejections.WithLabelValues("ip").Inc()
			retryAfter := int(math.Ceil(rlResult.RetryAfter.Seconds()))
			w.Header().Set("Retry-After", strconv.Itoa(retryAfter))
			jsonError(w, "rate limit exceeded", http.StatusTooManyRequests)
			return
		}
	}

	targetStream := h.runStream
	switch req.Priority {
	case model.PriorityContest:
		if h.submitStream != nil {
			targetStream = h.submitStream
		}
	case model.PriorityBulk:
		if h.bulkStream != nil {
			targetStream = h.bulkStream
		}
	}

	// Admission control — reject if queue is too deep
	admitted, err := ratelimit.AdmissionCheck(ctx, h.rdb, targetStream.StreamName(), targetStream.GroupName(), h.admissionMaxQueueDepth)
	if err != nil {
		slog.Error("admission check failed, allowing", "err", err)
	} else if !admitted {
		w.Header().Set("Retry-After", strconv.Itoa(h.busyRetryAfter(ctx, targetStream)))
		jsonError(w, "server is busy, try again later", http.StatusTooManyRequests)
		return
	}

	id, err := uuid.NewV7()
	if err != nil {
		slog.Error("uuid generation failed", "err", err)
		jsonError(w, "internal error", http.StatusInternalServerError)
		return
	}

	sub := &model.Submission{
		ID:         id,
		TenantID:   model.DefaultTenantID,
		Language:   req.Language,
		SourceCode: req.SourceCode,
		Status:     model.StatusQueued,
	}

	if hasAuth {
		sub.TenantID = identity.TenantID
		sub.UserID = &identity.UserID
	}
	if req.IdempotencyKey != nil && *req.IdempotencyKey != "" {
		if len(*req.IdempotencyKey) > maxIdempotencyKeyLen {
			jsonError(w, "idempotency_key exceeds 255 bytes", http.StatusBadRequest)
			return
		}
		sub.IdempotencyKey = req.IdempotencyKey
	}

	tests := make([]queue.TestData, len(req.Tests))
	for i, t := range req.Tests {
		tests[i] = queue.TestData{Input: t.Input, ExpectedOutput: t.ExpectedOutput, Env: testEnvs[i]}
	}

	testSet := queue.TestSet{
		Tests:              tests,
		Limits:             limits,
		Checker:            req.Checker,
		CheckerCode:        req.CheckerCode,
		CheckerLanguage:    req.CheckerLanguage,
		InteractorCode:     req.InteractorCode,
		InteractorLanguage: req.InteractorLanguage,
		Files:              req.Files,
		CompilerFlags:      req.CompilerFlags,
		CallbackURL:        req.CallbackURL,
		// CallbackSecret is validated above (length cap). Encryption at rest
		// before writing to Redis is handled by the pubsub layer (F18/F8).
		CallbackSecret: req.CallbackSecret,
		Output:         req.Output,
	}
	payload, callback, err := h.pubsub.EncodeExecutionInput(testSet)
	if err != nil {
		slog.Error("encode execution input failed", "err", err)
		jsonError(w, "internal error", http.StatusInternalServerError)
		return
	}
	token, err := generateStreamToken()
	if err != nil {
		jsonError(w, "internal error", http.StatusInternalServerError)
		return
	}
	expiresAt := time.Now().Add(h.jobTimeout).UnixMilli()
	jobID, inserted, err := db.AcceptExecution(ctx, h.pool, sub, payload, callback, targetStream.StreamName(), expiresAt, token)
	if err != nil {
		slog.Error("accept execution failed", "err", err)
		jsonError(w, "internal error", http.StatusInternalServerError)
		return
	}
	if !inserted {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(executeResponse{JobID: jobID.String()}) //nolint:errcheck
		return
	}
	queuedEvt := eventlog.New(jobID.String(), eventlog.EventQueued, nil)
	notifyCtx, notifyCancel := context.WithTimeout(ctx, 3*time.Second)
	defer notifyCancel()
	if err := h.pubsub.PrepareAndEnqueue(notifyCtx, jobID.String(), testSet, queuedEvt, targetStream.StreamName()); err != nil {
		slog.Warn("Redis notification failed; durable dispatch will retry", "submission_id", jobID, "err", err)
	}
	if err := h.rdb.Set(notifyCtx, streamTokenKeyPrefix+jobID.String(), token, streamTokenTTL).Err(); err != nil {
		slog.Warn("could not cache stream token", "submission_id", jobID, "err", err)
	}
	resp := executeResponse{JobID: jobID.String(), StreamToken: token}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(resp) //nolint:errcheck // best-effort: write the submission response
}

type healthResponse struct {
	Status         string            `json:"status"`
	Version        string            `json:"version"`
	GoVersion      string            `json:"go_version"`
	UptimeSeconds  int               `json:"uptime_seconds"`
	Checks         map[string]string `json:"checks"`
	SandboxVersion string            `json:"sandbox_version,omitempty"`
	Workers        workerInfo        `json:"workers"`
	Queues         map[string]int64  `json:"queues"`
}

type workerInfo struct {
	Active     int `json:"active"`
	Configured int `json:"configured"`
}

func (h *Handler) HandleHealth(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	checks := map[string]string{}
	dbOK, sandboxOK, redisOK := true, true, true

	if err := h.pool.Ping(ctx); err != nil {
		slog.Error("health: database check failed", "err", err)
		checks["database"] = "error"
		dbOK = false
	} else {
		checks["database"] = "ok"
	}

	var sandboxVersion string
	if ver, err := h.judge.Version(ctx); err != nil {
		slog.Error("health: sandbox check failed", "err", err)
		checks["sandbox"] = "error"
		sandboxOK = false
	} else {
		checks["sandbox"] = "ok"
		sandboxVersion = ver
	}

	if err := h.rdb.Ping(ctx).Err(); err != nil {
		slog.Error("health: redis check failed", "err", err)
		checks["redis"] = "error"
		redisOK = false
	} else {
		checks["redis"] = "ok"
	}

	queues := map[string]int64{}
	streamsToCheck := []*queue.Stream{h.submitStream, h.runStream}
	if h.bulkStream != nil {
		streamsToCheck = append(streamsToCheck, h.bulkStream)
	}
	for _, s := range streamsToCheck {
		if s == nil {
			continue
		}
		name := s.StreamName()
		length, err := h.rdb.XLen(ctx, name).Result()
		if err == nil {
			queues[name] = length
		}
	}

	overall := "healthy"
	httpStatus := http.StatusOK
	if !dbOK {
		overall = "unhealthy"
		httpStatus = http.StatusServiceUnavailable
	} else if !sandboxOK || !redisOK {
		overall = "degraded"
	}

	var activeWorkers int
	var m dto.Metric
	if err := metrics.ActiveWorkers.Write(&m); err == nil {
		activeWorkers = int(m.GetGauge().GetValue())
	}

	resp := healthResponse{
		Status:         overall,
		Version:        Version,
		GoVersion:      runtime.Version(),
		UptimeSeconds:  int(time.Since(h.startTime).Seconds()),
		Checks:         checks,
		SandboxVersion: sandboxVersion,
		Workers: workerInfo{
			Active:     activeWorkers,
			Configured: h.workerCount,
		},
		Queues: queues,
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(httpStatus)
	json.NewEncoder(w).Encode(resp) //nolint:errcheck // best-effort: write the health status
}

func jsonError(w http.ResponseWriter, msg string, code int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(map[string]string{"error": msg}) //nolint:errcheck // best-effort: write the error body
}

type languageInfo struct {
	ID                   string `json:"id"`
	Compiled             bool   `json:"compiled"`
	DefaultCPULimitMs    uint64 `json:"default_cpu_limit_ms"`
	DefaultMemoryLimitKb uint64 `json:"default_memory_limit_kb"`
	RunProcLimit         uint64 `json:"run_proc_limit"`
	// Available is false when the sandbox is missing one of the language's
	// executables; true while no probe has completed.
	Available bool `json:"available"`
}

func (h *Handler) HandleLanguages(w http.ResponseWriter, r *http.Request) {
	ids := make([]string, 0, len(sandbox.Languages))
	for id := range sandbox.Languages {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	langs := make([]languageInfo, len(ids))
	for i, id := range ids {
		l := sandbox.Languages[id]
		langs[i] = languageInfo{
			ID:                   id,
			Compiled:             l.Compiled,
			DefaultCPULimitMs:    l.RunCPU / 1_000_000,
			DefaultMemoryLimitKb: l.RunMem / 1024,
			RunProcLimit:         l.RunProc,
			Available:            h.languageAvailable(id),
		}
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(langs) //nolint:errcheck
}

// HandleCancel cancels a queued submission. Only the submission owner (authenticated)
// or an unauthenticated caller presenting the job's stream_token may cancel.
func (h *Handler) HandleCancel(w http.ResponseWriter, r *http.Request) {
	rawID := r.PathValue("id")
	parsedID, err := uuid.Parse(rawID)
	if err != nil {
		jsonError(w, "invalid submission id", http.StatusBadRequest)
		return
	}

	ctx := r.Context()
	identity, hasAuth := auth.GetIdentity(ctx)

	sub, err := h.publicSubmission(ctx, parsedID, identity, hasAuth)
	if err != nil {
		jsonError(w, "not found", http.StatusNotFound)
		return
	}

	if !h.checkOwnership(ctx, w, sub, identity, hasAuth, r.URL.Query().Get("stream_token")) {
		return
	}

	if hasAuth && h.appPool != nil {
		err = db.CancelOwnedSubmission(ctx, h.appPool, parsedID, identity.TenantID, identity.UserID)
	} else {
		err = db.CancelSubmission(ctx, h.pool, parsedID)
	}
	if err != nil {
		// Already terminal — return 409 Conflict
		jsonError(w, "submission is not cancellable (already terminal or not found)", http.StatusConflict)
		return
	}

	if h.pubsub != nil {
		verdictData := map[string]any{
			"verdict": model.VerdictCancelled,
		}
		pubCtx, pubCancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		if err := h.pubsub.PublishEvent(pubCtx, eventlog.New(parsedID.String(), eventlog.EventVerdict, verdictData)); err != nil {
			slog.Warn("failed to publish VERDICT event for cancelled submission", "submission_id", parsedID, "err", err)
		}
		pubCancel()
	}
	metrics.JobsProcessedTotal.WithLabelValues(string(model.VerdictCancelled)).Inc()

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]bool{"cancelled": true}) //nolint:errcheck
}

type getSubmissionResponse struct {
	JobID         string             `json:"job_id"`
	Status        string             `json:"status"`
	Verdict       string             `json:"verdict,omitempty"`
	CompileStderr string             `json:"compile_stderr,omitempty"`
	Language      string             `json:"language"`
	CPUTimeNs     int64              `json:"cpu_time_ns"`
	MemoryBytes   int64              `json:"memory_bytes"`
	TestCount     int                `json:"test_count"`
	TestsPassed   int                `json:"tests_passed"`
	CreatedAt     time.Time          `json:"created_at"`
	Results       []testResultOutput `json:"results,omitempty"`
}

type testResultOutput struct {
	TestIndex     int    `json:"test_index"`
	Verdict       string `json:"verdict"`
	CPUTimeNs     int64  `json:"cpu_time_ns"`
	MemoryBytes   int64  `json:"memory_bytes"`
	StdoutPreview string `json:"stdout_preview"`
	StderrPreview string `json:"stderr_preview"`
}

// HandleGetSubmission retrieves a submission's status and test results.
func (h *Handler) HandleGetSubmission(w http.ResponseWriter, r *http.Request) {
	idStr := r.PathValue("id")
	parsedID, err := uuid.Parse(idStr)
	if err != nil {
		jsonError(w, "invalid submission id", http.StatusBadRequest)
		return
	}

	ctx := r.Context()
	identity, hasAuth := auth.GetIdentity(ctx)

	sub, err := h.publicSubmission(ctx, parsedID, identity, hasAuth)
	if err != nil {
		writeSubmissionReadError(w, err)
		return
	}

	if !h.checkOwnership(ctx, w, sub, identity, hasAuth, r.URL.Query().Get("stream_token")) {
		return
	}

	resp := getSubmissionResponse{
		JobID:         sub.ID.String(),
		Status:        string(sub.Status),
		Verdict:       string(sub.Verdict),
		CompileStderr: sub.CompileStderr,
		Language:      sub.Language,
		CPUTimeNs:     sub.CPUTimeNs,
		MemoryBytes:   sub.MemoryBytes,
		TestCount:     sub.TestCount,
		TestsPassed:   sub.TestsPassed,
		CreatedAt:     sub.CreatedAt,
	}

	if (sub.Status == model.StatusCompleted || sub.Status == model.StatusFailed) && sub.TestCount > 0 {
		testResults, err := h.publicTestResults(ctx, parsedID, identity, hasAuth)
		if err == nil && len(testResults) == 0 {
			_, err = h.publicSubmission(ctx, parsedID, identity, hasAuth)
		}
		if err != nil {
			writeSubmissionReadError(w, err)
			return
		}
		resp.Results = make([]testResultOutput, len(testResults))
		for i, tr := range testResults {
			resp.Results[i] = testResultOutput{
				TestIndex:     tr.TestIndex,
				Verdict:       string(tr.Verdict),
				CPUTimeNs:     tr.CPUTimeNs,
				MemoryBytes:   tr.MemoryBytes,
				StdoutPreview: tr.StdoutPreview,
				StderrPreview: tr.StderrPreview,
			}
		}
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(resp) //nolint:errcheck
}

func writeSubmissionReadError(w http.ResponseWriter, err error) {
	if errors.Is(err, pgx.ErrNoRows) {
		jsonError(w, "not found", http.StatusNotFound)
		return
	}
	slog.Warn("submission lookup failed", "err", err)
	jsonError(w, "internal error", http.StatusInternalServerError)
}

// languageAvailable reports whether the last probe found the language's
// executables in the sandbox. Before any probe it is true, so a slow or failing
// probe never blocks submissions.
func (h *Handler) languageAvailable(id string) bool {
	probed := h.available.Load()
	if probed == nil {
		return true
	}
	ok, known := (*probed)[id]
	return ok || !known
}

// ProbeLanguages asks the sandbox which languages are installed and remembers
// the answer. A failed probe keeps the previous answer.
func (h *Handler) ProbeLanguages(ctx context.Context) error {
	probeCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	available, err := h.judge.ProbeLanguages(probeCtx)
	if err != nil {
		return err
	}
	h.available.Store(&available)
	return nil
}

// StartLanguageProbe probes now and then every interval until ctx ends, logging
// each language that is registered but missing from the sandbox.
func (h *Handler) StartLanguageProbe(ctx context.Context, interval time.Duration) {
	probe := func() {
		if err := h.ProbeLanguages(ctx); err != nil {
			slog.Warn("language probe failed; keeping the last answer", "err", err)
			return
		}
		for id, ok := range *h.available.Load() {
			if !ok {
				slog.Warn("language is registered but not installed in the sandbox", "language", id)
			}
		}
	}
	probe()
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				probe()
			}
		}
	}()
}

// busyRetryAfter is how long a rejected caller should wait: the time for the
// queue to fall back under the admission limit at the rate jobs are finishing,
// between 1 and 60 seconds. Without a measured rate it is the old fixed 10. The depth is the one
// admission counted (the group's lag plus pending), not XLEN, which includes acknowledged history.
func (h *Handler) busyRetryAfter(ctx context.Context, stream *queue.Stream) int {
	if metrics.JobsDrain.Rate() <= 0 {
		return 10
	}
	depth, err := ratelimit.QueueDepth(ctx, h.rdb, stream.StreamName(), stream.GroupName())
	if err != nil {
		return 10
	}
	return metrics.JobsDrain.RetryAfter(depth-int64(h.admissionMaxQueueDepth)+1, 1, 60)
}
