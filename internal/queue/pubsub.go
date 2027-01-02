package queue

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/eventlog"
	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/sandbox"
)

// encSentinel is the marker prepended to AES-GCM ciphertexts stored in Redis.
// The NUL byte (0x00) is never valid base64, so a plaintext value that starts
// with "enc:" is never misidentified as encrypted.
const encSentinel = "enc:\x00"

// encryptSecret encrypts plaintext with AES-256-GCM and returns a sentinel-prefixed
// base64-encoded nonce||ciphertext||tag blob.
func encryptSecret(key []byte, plaintext string) (string, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", fmt.Errorf("pubsub: aes cipher: %w", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", fmt.Errorf("pubsub: gcm: %w", err)
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return "", fmt.Errorf("pubsub: nonce: %w", err)
	}
	ct := gcm.Seal(nonce, nonce, []byte(plaintext), nil)
	return encSentinel + base64.StdEncoding.EncodeToString(ct), nil
}

// decryptSecret reverses encryptSecret.  If the value does not carry the encSentinel
// it is returned as-is (backwards-compatible with plaintext values written before the
// key was configured).
func decryptSecret(key []byte, stored string) (string, error) {
	if len(stored) < len(encSentinel) || stored[:len(encSentinel)] != encSentinel {
		// Legacy plaintext: return unchanged.
		return stored, nil
	}
	raw, err := base64.StdEncoding.DecodeString(stored[len(encSentinel):])
	if err != nil {
		return "", fmt.Errorf("pubsub: base64 decode secret: %w", err)
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", fmt.Errorf("pubsub: aes cipher: %w", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", fmt.Errorf("pubsub: gcm: %w", err)
	}
	ns := gcm.NonceSize()
	if len(raw) < ns {
		return "", fmt.Errorf("pubsub: ciphertext too short")
	}
	pt, err := gcm.Open(nil, raw[:ns], raw[ns:], nil)
	if err != nil {
		return "", fmt.Errorf("pubsub: gcm decrypt: %w", err)
	}
	return string(pt), nil
}

// PrepareAndEnqueue stores tests, publishes the QUEUED event, and enqueues
// the submission in a single Redis pipeline (1 round trip instead of 3).
func (p *PubSub) PrepareAndEnqueue(ctx context.Context, jobID string, set TestSet, evt eventlog.Event, streamKey string) error {
	data, err := json.Marshal(evt)
	if err != nil {
		return fmt.Errorf("pubsub: marshal event: %w", err)
	}

	pipe := p.rdb.Pipeline()

	if len(set.Tests) > 0 {
		key := "ac:tests:" + jobID
		fields := make([]any, 0, 10+2*len(set.Tests))
		callbackSecretField := set.CallbackSecret
		if set.CallbackSecret != "" && len(p.webhookMasterKey) > 0 {
			encrypted, encErr := encryptSecret(p.webhookMasterKey, set.CallbackSecret)
			if encErr != nil {
				return fmt.Errorf("pubsub: encrypt callback_secret: %w", encErr)
			}
			callbackSecretField = encrypted
		}
		fields = append(fields,
			"count", len(set.Tests),
			"cpu_ns", set.Limits.CPU,
			"mem_bytes", set.Limits.Memory,
			"stack_bytes", set.Limits.Stack,
			"procs", set.Limits.Procs,
			"checker", set.Checker,
			"checker_code", set.CheckerCode,
			"checker_language", set.CheckerLanguage,
			"interactor_code", set.InteractorCode,
			"interactor_language", set.InteractorLanguage,
			"callback_url", set.CallbackURL,
			"callback_secret", callbackSecretField,
			"output_mode", set.Output,
		)
		if len(set.Files) > 0 {
			if filesJSON, err := json.Marshal(set.Files); err == nil {
				fields = append(fields, "files_json", string(filesJSON))
			}
		}
		if len(set.Limits.Args) > 0 {
			argsJSON, err := json.Marshal(set.Limits.Args)
			if err != nil {
				return fmt.Errorf("pubsub: marshal args: %w", err)
			}
			fields = append(fields, "args_json", string(argsJSON))
		}
		if len(set.CompilerFlags) > 0 {
			if flagsJSON, err := json.Marshal(set.CompilerFlags); err == nil {
				fields = append(fields, "compiler_flags_json", string(flagsJSON))
			}
		}
		for i, t := range set.Tests {
			prefix := strconv.Itoa(i)
			fields = append(fields, prefix+":input", t.Input, prefix+":expected", t.ExpectedOutput)
			if len(t.Env) > 0 {
				envJSON, err := json.Marshal(t.Env)
				if err != nil {
					return fmt.Errorf("pubsub: marshal env for test %d: %w", i, err)
				}
				fields = append(fields, prefix+":env_json", string(envJSON))
			}
		}
		pipe.HSet(ctx, key, fields...)
		pipe.Expire(ctx, key, testDataTTL)
	}

	pipe.RPush(ctx, logKey(evt.JobID), data)
	pipe.LTrim(ctx, logKey(evt.JobID), -500, -1) // keep last 500 entries
	pipe.Expire(ctx, logKey(evt.JobID), eventLogTTL)
	pipe.Publish(ctx, channelName(evt.JobID), data)

	pipe.XAdd(ctx, &redis.XAddArgs{
		Stream: streamKey,
		MaxLen: 100_000,
		Approx: true,
		Values: map[string]interface{}{"submission_id": jobID},
	})

	_, err = pipe.Exec(ctx)
	if err != nil {
		return fmt.Errorf("pubsub: prepare and enqueue: %w", err)
	}
	return nil
}

const eventLogTTL = 10 * time.Minute
const testDataTTL = 1 * time.Hour

type PubSub struct {
	rdb              *redis.Client
	wg               sync.WaitGroup
	webhookMasterKey []byte // nil means no encryption

	hubMu sync.Mutex
	hub   *hub // the shared event subscription, started by the first Subscribe
}

// NewPubSub creates a PubSub with no webhook secret encryption (legacy / no key).
func NewPubSub(rdb *redis.Client) *PubSub {
	return &PubSub{rdb: rdb}
}

// NewPubSubWithKey creates a PubSub that encrypts/decrypts callback_secret using the
// supplied AES-256 master key (must be exactly 32 bytes).  Pass nil to disable encryption.
func NewPubSubWithKey(rdb *redis.Client, webhookMasterKey []byte) *PubSub {
	return &PubSub{rdb: rdb, webhookMasterKey: webhookMasterKey}
}

// Wait stops the shared event subscription and blocks until every Subscribe
// goroutine has exited. Call after srv.Shutdown so the subscription is closed
// before rdb.Close().
func (p *PubSub) Wait() {
	p.stopHub()
	p.wg.Wait()
}

func channelName(jobID string) string {
	return "ac:events:" + jobID
}

func logKey(jobID string) string {
	return "ac:events:" + jobID + ":log"
}

// PublishEvent publishes an event to the job's channel and appends it to the event log.
func (p *PubSub) PublishEvent(ctx context.Context, evt eventlog.Event) error {
	data, err := json.Marshal(evt)
	if err != nil {
		return fmt.Errorf("pubsub: marshal event: %w", err)
	}

	pipe := p.rdb.Pipeline()
	pipe.RPush(ctx, logKey(evt.JobID), data)
	pipe.LTrim(ctx, logKey(evt.JobID), -500, -1) // keep last 500 entries
	pipe.Expire(ctx, logKey(evt.JobID), eventLogTTL)
	pipe.Publish(ctx, channelName(evt.JobID), data)
	_, err = pipe.Exec(ctx)
	if err != nil {
		return fmt.Errorf("pubsub: publish event: %w", err)
	}
	return nil
}

// GetEventLog returns all stored events for a job (for SSE replay).
func (p *PubSub) GetEventLog(ctx context.Context, jobID string) ([]eventlog.Event, error) {
	vals, err := p.rdb.LRange(ctx, logKey(jobID), 0, -1).Result()
	if err != nil {
		return nil, fmt.Errorf("pubsub: get log: %w", err)
	}

	events := make([]eventlog.Event, 0, len(vals))
	for _, v := range vals {
		var evt eventlog.Event
		if err := json.Unmarshal([]byte(v), &evt); err != nil {
			continue
		}
		events = append(events, evt)
	}
	return events, nil
}

// Subscribe returns a channel that receives events for the given job. It is
// registered with the process-wide hub before Subscribe returns, so events
// published after the call are never missed. Cancel ctx to unsubscribe. The
// channel is closed when Redis is unreachable, when the client falls behind, or
// when the PubSub is stopped; callers treat that as "reconnect and replay".
func (p *PubSub) Subscribe(ctx context.Context, jobID string) <-chan eventlog.Event {
	ch := make(chan eventlog.Event, subscriberBuffer)
	h, err := p.getHub()
	if err != nil {
		slog.Error("pubsub: could not open the shared subscription", "err", err)
		close(ch)
		return ch
	}
	h.add(jobID, ch)
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		select {
		case <-ctx.Done():
			if h.remove(jobID, ch) {
				close(ch)
			}
		case <-h.done:
			// The hub has closed every client channel.
		}
	}()
	return ch
}

// GetTests retrieves test cases, run limits and checker from Redis in a single round trip.
func (p *PubSub) GetTests(ctx context.Context, jobID string) (TestSet, error) {
	key := "ac:tests:" + jobID
	fields, err := p.rdb.HGetAll(ctx, key).Result()
	if err != nil {
		return TestSet{}, fmt.Errorf("pubsub: get tests: %w", err)
	}

	countStr, ok := fields["count"]
	if !ok {
		return TestSet{}, fmt.Errorf("pubsub: no test count in %s", key)
	}

	count, err := strconv.Atoi(countStr)
	if err != nil {
		return TestSet{}, fmt.Errorf("pubsub: corrupt test count %q in %s", countStr, key)
	}
	if count < 0 || count > 10000 {
		return TestSet{}, fmt.Errorf("pubsub: invalid test count %d in %s", count, key)
	}

	tests := make([]TestData, count)
	for i := range count {
		prefix := strconv.Itoa(i)
		tests[i] = TestData{
			Input:          fields[prefix+":input"],
			ExpectedOutput: fields[prefix+":expected"],
		}
		// Absent on tests without env and on jobs enqueued before env existed.
		// The writer never stores an empty list, so a present field must decode
		// to a non-empty, valid env; anything else ("", null, [], a denied key)
		// fails the job rather than running without a required variable.
		if ej, ok := fields[prefix+":env_json"]; ok {
			var env []string
			err := json.Unmarshal([]byte(ej), &env)
			if err == nil && len(env) == 0 {
				err = errors.New("empty env")
			}
			if err == nil {
				err = sandbox.ValidateEnv(env)
			}
			if err != nil {
				return TestSet{}, fmt.Errorf("pubsub: corrupt env for test %d in %s: %w", i, key, err)
			}
			tests[i].Env = env
		}
	}
	var limits sandbox.RunLimits
	// Absent on jobs enqueued before limits existed: zero keeps language defaults.
	if v := fields["cpu_ns"]; v != "" {
		limits.CPU, _ = strconv.ParseUint(v, 10, 64)
	}
	if v := fields["mem_bytes"]; v != "" {
		limits.Memory, _ = strconv.ParseUint(v, 10, 64)
	}
	// Absent on jobs enqueued before stack, process and argument controls existed.
	if v := fields["stack_bytes"]; v != "" {
		limits.Stack, _ = strconv.ParseUint(v, 10, 64)
	}
	if v := fields["procs"]; v != "" {
		limits.Procs, _ = strconv.ParseUint(v, 10, 64)
	}
	if aj, ok := fields["args_json"]; ok {
		var args []string
		err := json.Unmarshal([]byte(aj), &args)
		if err == nil {
			err = sandbox.ValidateArgs(args)
		}
		if err != nil {
			return TestSet{}, fmt.Errorf("pubsub: corrupt args in %s: %w", key, err)
		}
		limits.Args = args
	}
	var files map[string]string
	if fj := fields["files_json"]; fj != "" {
		_ = json.Unmarshal([]byte(fj), &files)
	}
	var compilerFlags []string
	if cfj := fields["compiler_flags_json"]; cfj != "" {
		_ = json.Unmarshal([]byte(cfj), &compilerFlags)
	}

	callbackSecret := fields["callback_secret"]
	if callbackSecret != "" {
		if len(callbackSecret) >= len(encSentinel) && callbackSecret[:len(encSentinel)] == encSentinel {
			if len(p.webhookMasterKey) == 0 {
				return TestSet{}, fmt.Errorf("pubsub: callback_secret is encrypted but AC_WEBHOOK_MASTER_KEY is not configured")
			}
			decrypted, decErr := decryptSecret(p.webhookMasterKey, callbackSecret)
			if decErr != nil {
				return TestSet{}, fmt.Errorf("pubsub: decrypt callback_secret: %w", decErr)
			}
			callbackSecret = decrypted
		} else if len(p.webhookMasterKey) > 0 {
			// Plaintext legacy value — pass through unchanged.
			_ = callbackSecret
		}
	}

	// Absent on jobs enqueued before the checker existed: empty means exact.
	return TestSet{
		Tests:              tests,
		Limits:             limits,
		Checker:            fields["checker"],
		CheckerCode:        fields["checker_code"],
		CheckerLanguage:    fields["checker_language"],
		InteractorCode:     fields["interactor_code"],
		InteractorLanguage: fields["interactor_language"],
		Files:              files,
		CompilerFlags:      compilerFlags,
		CallbackURL:        fields["callback_url"],
		CallbackSecret:     callbackSecret,
		Output:             fields["output_mode"], // absent on jobs enqueued before output modes: empty means full
	}, nil
}

type TestData struct {
	Input          string   `json:"input"`
	ExpectedOutput string   `json:"expected_output"`
	Env            []string `json:"env,omitempty"` // optional KEY=VALUE entries for this test's run, validated by the gateway
}

// TestSet is everything a job needs besides its source: the tests,
// the per-job resource limits and the output checker.
type TestSet struct {
	Tests              []TestData        `json:"tests"`
	Limits             sandbox.RunLimits `json:"-"`
	Checker            string            `json:"-"`                        // empty means exact
	CheckerCode        string            `json:"checker_code"`             // optional custom checker source code
	CheckerLanguage    string            `json:"checker_language"`         // optional custom checker language ("cpp", "python")
	InteractorCode     string            `json:"interactor_code"`          // optional interactive interactor source code
	InteractorLanguage string            `json:"interactor_language"`      // optional interactive interactor language ("cpp", "python")
	Files              map[string]string `json:"files,omitempty"`          // optional multi-file sources/headers
	CompilerFlags      []string          `json:"compiler_flags,omitempty"` // optional whitelisted compiler flags
	CallbackURL        string            `json:"callback_url"`             // optional webhook notification callback URL
	CallbackSecret     string            `json:"callback_secret"`          // optional HMAC signing secret for webhook
	Output             string            `json:"output_mode"`              // how much output the verdict event carries: full (empty), preview or none
}

// executionInput uses the same wire field names as Rust's JobSpec.
type executionInput struct {
	Limits  sandbox.RunLimits `json:"limits"`
	Checker string            `json:"checker"`
	Set     TestSet           `json:"set"`
}

func (p *PubSub) EncodeExecutionInput(set TestSet) (payload, callback []byte, err error) {
	if len(p.webhookMasterKey) != 0 && set.CallbackSecret != "" {
		set.CallbackSecret, err = encryptSecret(p.webhookMasterKey, set.CallbackSecret)
		if err != nil {
			return nil, nil, err
		}
	}
	checker := set.Checker
	if checker == "" || checker == "custom" {
		checker = "exact"
	}
	payload, err = json.Marshal(executionInput{Limits: set.Limits, Checker: checker, Set: set})
	if err != nil || set.CallbackURL == "" {
		return payload, nil, err
	}
	secret := make([]int, len(set.CallbackSecret))
	for i := range len(set.CallbackSecret) {
		secret[i] = int(set.CallbackSecret[i])
	}
	callback, err = json.Marshal(struct {
		URL    string `json:"url"`
		Secret []int  `json:"secret"`
	}{set.CallbackURL, secret})
	return payload, callback, err
}

func (p *PubSub) DecodeExecutionInput(payload []byte) (TestSet, error) {
	var job executionInput
	if err := json.Unmarshal(payload, &job); err != nil {
		return TestSet{}, err
	}
	if strings.HasPrefix(job.Set.CallbackSecret, encSentinel) {
		secret, err := decryptSecret(p.webhookMasterKey, job.Set.CallbackSecret)
		if err != nil {
			return TestSet{}, err
		}
		job.Set.CallbackSecret = secret
	}
	job.Set.Limits = job.Limits
	job.Set.Checker = job.Checker
	if job.Set.CheckerCode != "" {
		job.Set.Checker = "custom"
	}
	return job.Set, nil
}

func (p *PubSub) DecodeCallback(payload []byte) (string, string, error) {
	var callback struct {
		URL    string  `json:"url"`
		Secret []uint8 `json:"secret"`
	}
	if err := json.Unmarshal(payload, &callback); err != nil {
		return "", "", err
	}
	secret, err := decryptSecret(p.webhookMasterKey, string(callback.Secret))
	return callback.URL, secret, err
}
