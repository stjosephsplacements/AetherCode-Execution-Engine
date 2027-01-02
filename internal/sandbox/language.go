package sandbox

import (
	"slices"
	"strings"
)

// StdoutMax and StderrMax are the per-test output caps sent to go-judge.
// They default to 8 MiB and 1 MiB respectively and can be overridden at
// startup via AC_SANDBOX_STDOUT_MAX_BYTES / AC_SANDBOX_STDERR_MAX_BYTES.
var (
	StdoutMax int64 = 8 << 20
	StderrMax int64 = 1 << 20
)

const (
	// Compiler diagnostics stay small — not configurable.
	compileOutMax int64 = 64 << 10
)

// Bounds for per-request run limits (RunLimits); requests outside them are rejected.
const (
	MinRunCPU = 100_000_000    // 100ms
	MaxRunCPU = 20_000_000_000 // 20s
	MinRunMem = 16 << 20       // 16MB
	MaxRunMem = 2 << 30        // 2GB
	// Bounds for the optional stack and process limits.
	MinRunStack = 1 << 20 // 1MB
	MaxRunStack = 1 << 30 // 1GB
	MinRunProcs = 1
	MaxRunProcs = 512
)

// RunLimits overrides a language's default CPU time (ns) and memory (bytes)
// limits for one job. Zero fields keep the language default.
type RunLimits struct {
	CPU    uint64 `json:"cpu_ns"`
	Memory uint64 `json:"mem_bytes"`
	// Stack is the stack size limit in bytes; zero keeps the sandbox default.
	Stack uint64 `json:"stack_bytes"`
	// Procs is the process/thread limit; zero keeps the language default.
	Procs uint64 `json:"procs"`
	// Args are command-line arguments passed to the program after its own
	// arguments (validated by ValidateArgs). They travel with the limits
	// because both are per-job run settings.
	Args []string `json:"args,omitempty"`
}

// Effective returns the CPU and memory limits a run uses. Memory never drops
// below the language's MinRunMem: a JVM cannot start in a small question limit.
func (lang LangConfig) Effective(limits RunLimits) (cpu, memory uint64) {
	cpu, memory = lang.RunCPU, lang.RunMem
	if limits.CPU != 0 {
		cpu = limits.CPU
	}
	if limits.Memory != 0 {
		memory = max(limits.Memory, lang.MinRunMem)
	}
	return cpu, memory
}

// ClockLimit is the wall-clock limit for a run: twice the CPU limit plus a
// second, so a program blocked on sleep or I/O cannot hold a worker forever.
func ClockLimit(cpu uint64) uint64 {
	return 2*cpu + 1_000_000_000
}

type LangConfig struct {
	Compiled bool
	// ProbeArgs is the command the startup availability probe runs for this
	// language. It is not always the compile command: java compiles through a
	// shell wrapper, so probing CompileArgs[0] would test /bin/sh instead of javac.
	ProbeArgs   []string
	CompileArgs []string
	// CompileDefaults are flags appended after CompileArgs unless a caller
	// flag has the same name (the text before '='), which then replaces it.
	// rustc rejects an option given twice, so a caller's --edition=2018 must
	// replace the default edition, not follow it.
	CompileDefaults []string
	CompileEnv      []string
	CompileCPU      uint64 // nanoseconds
	CompileMem      uint64 // bytes
	CompileProc     uint64
	SourcePath      string
	BinaryPath      string // output path for compiled languages

	RunArgs []string
	RunEnv  []string
	RunCPU  uint64
	RunMem  uint64
	RunProc uint64
	// MinRunMem is the floor for a per-request memory limit (JVM heap + metaspace).
	MinRunMem uint64

	// StdinIsSource means the source is delivered via stdin (files[0])
	// instead of via copyIn. Used by SQLite.
	StdinIsSource bool
}

// BuildCompileCmd builds the go-judge Cmd for the compilation step.
func BuildCompileCmd(lang LangConfig, sourceCode string) Cmd {
	return BuildCompileCmdWithOptions(lang, sourceCode, nil, nil)
}

// BuildCompileCmdWithOptions builds the go-judge Cmd for compilation supporting extra files and compiler flags.
func BuildCompileCmdWithOptions(lang LangConfig, sourceCode string, extraFiles map[string]string, compilerFlags []string) Cmd {
	args := compileArgs(lang, compilerFlags)

	copyIn := make(map[string]CopyIn, 1+len(extraFiles))
	copyIn[lang.SourcePath] = FileContent(sourceCode)
	for fname, content := range extraFiles {
		// Place extra files relative to /w/
		targetPath := "/w/" + fname
		copyIn[targetPath] = FileContent(content)
	}

	return Cmd{
		Args:          args,
		Env:           lang.CompileEnv,
		Files:         []CmdFile{Stdin(""), Collector("stdout", compileOutMax), Collector("stderr", compileOutMax)},
		CPULimit:      lang.CompileCPU,
		ClockLimit:    ClockLimit(lang.CompileCPU),
		MemoryLimit:   lang.CompileMem,
		ProcLimit:     lang.CompileProc,
		CopyIn:        copyIn,
		CopyOut:       []string{"stdout", "stderr"},
		CopyOutCached: []string{lang.BinaryPath},
	}
}

// compileArgs returns CompileArgs, then each CompileDefaults flag the caller
// did not override, then the caller's flags.
func compileArgs(lang LangConfig, compilerFlags []string) []string {
	args := make([]string, 0, len(lang.CompileArgs)+len(lang.CompileDefaults)+len(compilerFlags))
	args = append(args, lang.CompileArgs...)
	for _, def := range lang.CompileDefaults {
		name := flagName(def)
		if !slices.ContainsFunc(compilerFlags, func(f string) bool { return flagName(f) == name }) {
			args = append(args, def)
		}
	}
	return append(args, compilerFlags...)
}

// flagName is a flag without its "=value" part: "--edition=2021" → "--edition".
func flagName(flag string) string {
	name, _, _ := strings.Cut(flag, "=")
	return name
}

// BuildCacheSourceCmd builds a no-op go-judge Cmd that uploads interpreted source
// into the file cache. The returned fileID can then be used in BuildRunCmd to avoid
// sending the full source text in every test Cmd of a batch.
func BuildCacheSourceCmd(lang LangConfig, sourceCode string) Cmd {
	return Cmd{
		Args:          []string{"/bin/true"},
		Env:           []string{},
		Files:         []CmdFile{Stdin(""), Collector("stdout", 0), Collector("stderr", 0)},
		CPULimit:      1_000_000_000,
		ClockLimit:    2_000_000_000,
		MemoryLimit:   4 << 20,
		ProcLimit:     1,
		CopyIn:        map[string]CopyIn{lang.SourcePath: FileContent(sourceCode)},
		CopyOutCached: []string{lang.SourcePath},
	}
}

// BuildRunCmd builds the go-judge Cmd for a single test execution.
// For compiled languages, pass the fileID from the compile step.
// For interpreted languages with a cached source fileID, pass it to avoid
// embedding source in every Cmd; pass empty string to inline the source.
func BuildRunCmd(lang LangConfig, sourceCode, stdinData, fileID string, limits RunLimits) Cmd {
	return BuildRunCmdWithOptions(lang, sourceCode, stdinData, fileID, limits, nil, nil)
}

// BuildRunCmdWithOptions builds the go-judge Cmd supporting extra files for
// interpreted runs and a caller-supplied env (validated by ValidateEnv)
// appended after the language's own RunEnv.
func BuildRunCmdWithOptions(lang LangConfig, sourceCode, stdinData, fileID string, limits RunLimits, extraFiles map[string]string, env []string) Cmd {
	cpu, memory := lang.Effective(limits)
	cmd := Cmd{
		Args:        runArgs(lang.RunArgs, limits.Args),
		Env:         runEnv(lang.RunEnv, env),
		Files:       []CmdFile{Stdin(stdinData), Collector("stdout", StdoutMax), Collector("stderr", StderrMax)},
		CPULimit:    cpu,
		ClockLimit:  ClockLimit(cpu),
		MemoryLimit: memory,
		ProcLimit:   lang.RunProc,
		StackLimit:  limits.Stack,
		CopyOut:     []string{"stdout", "stderr"},
	}
	if limits.Procs != 0 {
		cmd.ProcLimit = limits.Procs
	}

	copyIn := make(map[string]CopyIn)
	if fileID != "" {
		target := lang.BinaryPath
		if !lang.Compiled {
			target = lang.SourcePath
		}
		copyIn[target] = CachedFile(fileID)
	} else if lang.StdinIsSource {
		cmd.Files[0] = Stdin(sourceCode)
	} else if !lang.Compiled {
		copyIn[lang.SourcePath] = FileContent(sourceCode)
	}

	for fname, content := range extraFiles {
		targetPath := "/w/" + fname
		copyIn[targetPath] = FileContent(content)
	}
	if len(copyIn) > 0 {
		cmd.CopyIn = copyIn
	}

	return cmd
}
