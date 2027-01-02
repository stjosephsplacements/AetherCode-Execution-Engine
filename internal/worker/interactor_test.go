package worker

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/model"
	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/sandbox"
)

func TestInteractiveVerdicts(t *testing.T) {
	for _, tc := range []struct {
		name       string
		student    string
		interactor sandbox.Result
		want       model.Verdict
	}{
		{"judge failure", sandbox.StatusAccepted, sandbox.Result{Status: sandbox.StatusInternalErr}, model.VerdictInternalError},
		{"interactor timeout", sandbox.StatusAccepted, sandbox.Result{Status: sandbox.StatusTimeLimitEx}, model.VerdictInternalError},
		{"interactor killed on the closed pipe", sandbox.StatusAccepted, sandbox.Result{Status: sandbox.StatusSignalled, ExitStatus: 13}, model.VerdictWrongAnswer},
		{"interactor crashed on its own", sandbox.StatusAccepted, sandbox.Result{Status: sandbox.StatusSignalled, ExitStatus: 11}, model.VerdictInternalError},
		{"accepted with a non-zero exit", sandbox.StatusAccepted, sandbox.Result{Status: sandbox.StatusAccepted, ExitStatus: 1}, model.VerdictWrongAnswer},
		{"rejection", sandbox.StatusAccepted, sandbox.Result{Status: sandbox.StatusNonzeroExit, ExitStatus: 1}, model.VerdictWrongAnswer},
		{"student timeout takes precedence", sandbox.StatusTimeLimitEx, sandbox.Result{Status: sandbox.StatusInternalErr}, model.VerdictTimeLimitEx},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.interactor.Files = map[string]string{"stderr": "judge diagnostic"}
			srv := interactiveJudge(sandbox.Result{Status: tc.student}, tc.interactor)
			defer srv.Close()

			w := New(nil, sandbox.NewClient(srv.URL, "dummy"), nil, nil, 10*time.Second, 1, 5*time.Minute)
			tests := []testData{{InteractorCode: "code", InteractorLanguage: "cpp"}}
			results, _, _, passed, verdict, err := w.runTestsBatched(
				t.Context(), "job", sandbox.Languages["python"], "print(42)", tests, "", sandbox.RunLimits{}, nil, slog.Default(),
			)
			if err != nil {
				t.Fatal(err)
			}
			if len(results) != 1 || results[0].Verdict != tc.want || verdict != tc.want || passed != 0 {
				t.Fatalf("want %v and no passes, got results=%+v, verdict=%v, passed=%d", tc.want, results, verdict, passed)
			}
			wantStderr := ""
			if tc.student == sandbox.StatusAccepted {
				wantStderr = "judge diagnostic"
			}
			if results[0].StderrPreview != wantStderr {
				t.Errorf("stderr = %q, want %q", results[0].StderrPreview, wantStderr)
			}
			wantMessage := ""
			if tc.want == model.VerdictInternalError {
				wantMessage = "interactor failed: " + tc.interactor.Status
			}
			if results[0].Message != wantMessage {
				t.Errorf("message = %q, want %q", results[0].Message, wantMessage)
			}
		})
	}
}

func interactiveJudge(student, interactor sandbox.Result) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			w.WriteHeader(http.StatusOK)
			return
		}
		var req sandbox.Request
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}

		res := make([]sandbox.Result, len(req.Cmd))
		// Check if it's the interactor compile step
		if len(req.Cmd) == 1 && len(req.Cmd[0].CopyOutCached) > 0 {
			res[0] = sandbox.Result{
				Status:  sandbox.StatusAccepted,
				FileIDs: map[string]string{"/w/a.out": "mock-cached-interactor-id"},
			}
			_ = json.NewEncoder(w).Encode(res)
			return
		}

		// Interactive execution: should receive 2 Cmds and 2 PipeMappings
		if len(req.Cmd) == 2 && len(req.PipeMapping) == 2 {
			res[0], res[1] = student, interactor
			_ = json.NewEncoder(w).Encode(res)
			return
		}

		// Fallback for any other call
		for i := range res {
			res[i] = sandbox.Result{Status: sandbox.StatusAccepted}
		}
		_ = json.NewEncoder(w).Encode(res)
	}))
}

func TestInteractiveProblems_Workflow(t *testing.T) {
	srv := interactiveJudge(
		sandbox.Result{Status: sandbox.StatusAccepted, Time: 1000000, Memory: 1024},
		sandbox.Result{Status: sandbox.StatusAccepted, Files: map[string]string{"stderr": "interactor: all 5 queries answered correctly"}},
	)
	defer srv.Close()

	judgeClient := sandbox.NewClient(srv.URL, "dummy")
	w := New(nil, judgeClient, nil, nil, 10*time.Second, 1, 5*time.Minute)

	ctx := context.Background()

	// 1. Prepare interactor
	it, err := prepareSandboxProgram(ctx, "interactor", "cpp", "#include <iostream> ...", w.cc, w.judge, slog.Default())
	if err != nil {
		t.Fatalf("prepareInteractor: %v", err)
	}
	if it.fileID != "mock-cached-interactor-id" {
		t.Errorf("expected cached fileID, got %q", it.fileID)
	}

	// 2. Build interactive cmds and verify pipe mappings
	lang := sandbox.Languages["python"]
	cmds, pipes := buildInteractiveCmds(lang, "print('interactive')", "", sandbox.RunLimits{}, nil, nil, it, "input_secret\n", "answer\n")
	if len(cmds) != 2 {
		t.Fatalf("expected 2 cmds, got %d", len(cmds))
	}
	if len(pipes) != 2 {
		t.Fatalf("expected 2 pipe mappings, got %d", len(pipes))
	}
	if pipes[0].In.Index != 0 || pipes[0].In.Fd != 1 || pipes[0].Out.Index != 1 || pipes[0].Out.Fd != 0 {
		t.Errorf("pipe 0 mapping mismatch: %+v", pipes[0])
	}
	if pipes[1].In.Index != 1 || pipes[1].In.Fd != 1 || pipes[1].Out.Index != 0 || pipes[1].Out.Fd != 0 {
		t.Errorf("pipe 1 mapping mismatch: %+v", pipes[1])
	}

	// 3. Test runTestsBatched with interactive interactor
	tests := []testData{
		{
			Input:              "10",
			ExpectedOutput:     "42",
			InteractorCode:     "code",
			InteractorLanguage: "cpp",
		},
	}
	results, _, _, passed, overallVerdict, err := w.runTestsBatched(ctx, "job-interact", lang, "print(42)", tests, "", sandbox.RunLimits{}, nil, nil)
	if err != nil {
		t.Fatalf("runTestsBatched failed: %v", err)
	}
	if passed != 1 || overallVerdict != model.VerdictAccepted {
		t.Errorf("expected passed=1 and Accepted, got passed=%d, verdict=%v", passed, overallVerdict)
	}
	if len(results) != 1 || results[0].Verdict != model.VerdictAccepted {
		t.Errorf("unexpected test results: %+v", results)
	}
}
