// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package uniharness

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/google/ax/pkg/apis/v1alpha1"
)

const (
	maxLineBytes    = 16 << 20
	stderrTailBytes = 4 << 10
)

var waitDelay = 10 * time.Second

// RunRequest describes one input (or compaction) sent to a coding agent CLI.
type RunRequest struct {
	Prompt          string
	WorkDir         string
	PermissionMode  v1alpha1.PermissionMode
	NativeSessionID string
	Compact         bool
}

// EmitEvent is what a Runner reports while it processes an input.
type EmitEvent struct {
	// Event is the session event to publish: output, thinking, tool use, tool
	// result, or error. Nil when only NativeID or Usage is reported.
	Event *v1alpha1.Event
	// NativeID is the agent's own ID of the conversation, which a later run
	// resumes.
	NativeID string
	// Usage is token usage the agent reported, with cached tokens counted in
	// the input tokens.
	Usage *v1alpha1.Usage
	// Cumulative says that Usage is the input's total so far rather than the
	// usage of one model turn.
	Cumulative bool
}

// RunResult summarizes a completed harness invocation.
type RunResult struct {
	NativeSessionID string
	Text            string
	Usage           *v1alpha1.Usage
	IsError         bool
}

// Runner drives one coding agent CLI (Claude Code or Codex).
type Runner interface {
	Name() string
	Binary() (string, error)
	Run(ctx context.Context, req RunRequest, emit func(EmitEvent)) (RunResult, error)
	Close()
}

func lookBinary(override, fallback string) (string, error) {
	if override != "" {
		return exec.LookPath(override)
	}
	return exec.LookPath(fallback)
}

// ---- Claude Code runner (persistent stream-json process) --------------------

// Claude wraps Anthropic's Claude Code CLI in headless streaming mode:
//
//	claude -p --output-format stream-json --verbose --input-format stream-json
//
// One subprocess is kept alive across inputs and restarted automatically on
// cancellation, crash, or permission-mode change (resuming NativeSessionID).
type Claude struct {
	Path string

	mu   sync.Mutex
	proc *claudeProc
}

func (c *Claude) Name() string            { return "claude" }
func (c *Claude) Binary() (string, error) { return lookBinary(c.Path, "claude") }

func (c *Claude) args(req RunRequest) []string {
	args := []string{
		"-p", "--output-format", "stream-json", "--verbose",
		"--input-format", "stream-json", "--thinking-display", "summarized",
	}
	if req.NativeSessionID != "" {
		args = append(args, "--resume", req.NativeSessionID)
	}
	switch req.PermissionMode {
	case v1alpha1.PermissionMode_PERMISSION_MODE_ACCEPT_EDITS:
		args = append(args, "--permission-mode", "acceptEdits")
	case v1alpha1.PermissionMode_PERMISSION_MODE_BYPASS:
		args = append(args, "--dangerously-skip-permissions")
	}
	return args
}

func (c *Claude) Close() {
	c.mu.Lock()
	p := c.proc
	c.proc = nil
	c.mu.Unlock()
	if p != nil {
		p.close()
	}
}

func (c *Claude) Run(ctx context.Context, req RunRequest, emit func(EmitEvent)) (RunResult, error) {
	p, err := c.ensureProc(req)
	if err != nil {
		return RunResult{}, err
	}
	res, err := p.send(ctx, req, emit)
	if err != nil || p.hasExited() {
		c.mu.Lock()
		if c.proc == p {
			c.proc = nil
		}
		c.mu.Unlock()
		p.close()
	}
	return res, err
}

func (c *Claude) ensureProc(req RunRequest) (*claudeProc, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.proc != nil && !c.proc.hasExited() && c.proc.permMode == req.PermissionMode && c.proc.workDir == req.WorkDir {
		return c.proc, nil
	}
	if c.proc != nil {
		old := c.proc
		c.proc = nil
		c.mu.Unlock()
		old.close()
		c.mu.Lock()
	}
	bin, err := c.Binary()
	if err != nil {
		return nil, err
	}
	p, err := startClaudeProc(bin, c.args(req), req.WorkDir, req.PermissionMode, req.NativeSessionID)
	if err != nil {
		return nil, err
	}
	c.proc = p
	return p, nil
}

type claudeProc struct {
	bin      string
	workDir  string
	permMode v1alpha1.PermissionMode
	cmd      *exec.Cmd
	stdin    io.WriteCloser
	stderr   *tailBuffer
	parser   claudeParser

	lines     chan []byte
	stop      chan struct{}
	exited    chan struct{}
	waitErr   error
	scanErr   error
	closeOnce sync.Once
}

func startClaudeProc(bin string, args []string, dir string, perm v1alpha1.PermissionMode, nativeID string) (*claudeProc, error) {
	cmd := exec.Command(bin, args...)
	cmd.Dir = dir
	setProcessGroup(cmd)
	cmd.WaitDelay = waitDelay

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	pr, pw := io.Pipe()
	cmd.Stdout = pw
	stderr := &tailBuffer{max: stderrTailBytes}
	cmd.Stderr = stderr

	if err := cmd.Start(); err != nil {
		stdin.Close()
		pr.Close()
		pw.Close()
		return nil, fmt.Errorf("starting %s: %w", bin, err)
	}

	p := &claudeProc{
		bin:      bin,
		workDir:  dir,
		permMode: perm,
		cmd:      cmd,
		stdin:    stdin,
		stderr:   stderr,
		parser:   claudeParser{nativeID: nativeID},
		lines:    make(chan []byte, 64),
		stop:     make(chan struct{}),
		exited:   make(chan struct{}),
	}

	reaped := make(chan struct{})
	go func() {
		p.waitErr = cmd.Wait()
		killProcessGroup(cmd)
		pw.Close()
		close(reaped)
	}()

	go func() {
		defer close(p.exited)
		defer close(p.lines)
		sc := bufio.NewScanner(pr)
		sc.Buffer(make([]byte, 0, 64<<10), maxLineBytes)
		for sc.Scan() {
			line := bytes.TrimSpace(sc.Bytes())
			if len(line) == 0 || line[0] != '{' {
				continue
			}
			cp := append([]byte(nil), line...)
			select {
			case p.lines <- cp:
			case <-p.stop:
				_, _ = io.Copy(io.Discard, pr)
				<-reaped
				return
			}
		}
		p.scanErr = sc.Err()
		if p.scanErr != nil {
			_, _ = io.Copy(io.Discard, pr)
		}
		<-reaped
	}()

	return p, nil
}

func (p *claudeProc) hasExited() bool {
	select {
	case <-p.exited:
		return true
	default:
		return false
	}
}

func (p *claudeProc) close() {
	p.closeOnce.Do(func() {
		close(p.stop)
		_ = p.stdin.Close()
		_ = interruptProcess(p.cmd)
		select {
		case <-p.exited:
		case <-time.After(waitDelay):
			killProcessGroup(p.cmd)
			<-p.exited
		}
	})
}

func (p *claudeProc) send(ctx context.Context, req RunRequest, emit func(EmitEvent)) (RunResult, error) {
	if err := ctx.Err(); err != nil {
		return RunResult{}, err
	}
	prompt := req.Prompt
	if req.Compact {
		prompt = "/compact"
	}
	p.parser.resetTurn()
	msg, err := json.Marshal(map[string]any{
		"type":               "user",
		"message":            map[string]any{"role": "user", "content": prompt},
		"parent_tool_use_id": nil,
		"session_id":         "default",
	})
	if err != nil {
		return RunResult{}, err
	}
	if _, err := p.stdin.Write(append(msg, '\n')); err != nil {
		p.close()
		return RunResult{}, fmt.Errorf("writing to %s: %w", p.bin, err)
	}

	for {
		select {
		case <-ctx.Done():
			p.close()
			return p.parser.result(), ctx.Err()
		case line, ok := <-p.lines:
			if !ok {
				<-p.exited
				res := p.parser.result()
				if p.parser.done() {
					return res, nil
				}
				if p.scanErr != nil {
					return res, fmt.Errorf("reading agent output: %w", p.scanErr)
				}
				if p.waitErr != nil && !errors.Is(p.waitErr, exec.ErrWaitDelay) {
					var ee *exec.ExitError
					if errors.As(p.waitErr, &ee) {
						return res, fmt.Errorf("%s exited with code %d: %s", p.bin, ee.ExitCode(), strings.TrimSpace(p.stderr.String()))
					}
					return res, p.waitErr
				}
				return res, fmt.Errorf("%s exited without a result: %s", p.bin, strings.TrimSpace(p.stderr.String()))
			}
			for _, ev := range p.parser.parseLine(line) {
				emit(ev)
			}
			if p.parser.done() {
				return p.parser.result(), nil
			}
		}
	}
}

// claudeUsage captures Anthropic's split cache counters on assistant turns and
// terminal result lines.
type claudeUsage struct {
	InputTokens         int64 `json:"input_tokens"`
	OutputTokens        int64 `json:"output_tokens"`
	CacheReadTokens     int64 `json:"cache_read_input_tokens"`
	CacheCreationTokens int64 `json:"cache_creation_input_tokens"`
}

// normalizeClaudeUsage converts Claude's usage, which counts cached tokens
// apart from the input tokens, to a Usage, which counts them in: InputTokens
// is input plus cache reads plus cache creation, CachedTokens is the cache
// reads, and TotalTokens is InputTokens plus OutputTokens.
func normalizeClaudeUsage(u *claudeUsage) *v1alpha1.Usage {
	if u == nil {
		return nil
	}
	input := max(0, u.InputTokens) + max(0, u.CacheReadTokens) + max(0, u.CacheCreationTokens)
	cached := max(0, u.CacheReadTokens)
	output := max(0, u.OutputTokens)
	if input == 0 && output == 0 && cached == 0 {
		return nil
	}
	return &v1alpha1.Usage{
		InputTokens:  input,
		OutputTokens: output,
		CachedTokens: cached,
		TotalTokens:  input + output,
	}
}

// tokenCounts is token usage, in the fields of v1alpha1.Usage.
type tokenCounts struct {
	input  int64
	output int64
	cached int64
	total  int64
}

// add counts the usage u that the agent reported. Cumulative usage is the
// input's total so far, so it replaces smaller counts; other usage is that of
// one more model turn, so it is added. The total is at least input plus
// output.
func (c *tokenCounts) add(u *v1alpha1.Usage, cumulative bool) {
	if u == nil {
		return
	}
	in := max(0, u.GetInputTokens())
	out := max(0, u.GetOutputTokens())
	cached := max(0, u.GetCachedTokens())
	total := max(0, u.GetTotalTokens())
	if total == 0 {
		total = in + out
	}
	if cumulative {
		c.input = max(c.input, in)
		c.output = max(c.output, out)
		c.cached = max(c.cached, cached)
		c.total = max(c.total, total)
	} else {
		c.input += in
		c.output += out
		c.cached += cached
		c.total += total
	}
	c.total = max(c.total, c.input+c.output)
}

// usage returns c as a Usage, or nil when nothing was counted.
func (c tokenCounts) usage() *v1alpha1.Usage {
	if c == (tokenCounts{}) {
		return nil
	}
	return &v1alpha1.Usage{
		InputTokens:  c.input,
		OutputTokens: c.output,
		CachedTokens: c.cached,
		TotalTokens:  c.total,
	}
}

type claudeParser struct {
	nativeID     string
	tools        map[string]string
	texts        []string
	final        *RunResult
	seenMsgUsage map[string]tokenCounts
}

func (p *claudeParser) resetTurn() {
	p.tools = nil
	p.texts = nil
	p.final = nil
	p.seenMsgUsage = nil
}

func (p *claudeParser) done() bool { return p.final != nil }

func (p *claudeParser) result() RunResult {
	if p.final != nil {
		return *p.final
	}
	return RunResult{NativeSessionID: p.nativeID, Text: strings.Join(p.texts, "\n")}
}

// msgUsageDelta deduplicates repeated usage across split assistant lines that
// share the same message.id while still streaming every per-turn delta.
func (p *claudeParser) msgUsageDelta(msgID string, u *v1alpha1.Usage) *v1alpha1.Usage {
	if u == nil {
		return nil
	}
	if msgID == "" {
		return u
	}
	if p.seenMsgUsage == nil {
		p.seenMsgUsage = make(map[string]tokenCounts)
	}
	prev := p.seenMsgUsage[msgID]
	deltaIn := max(0, u.InputTokens-prev.input)
	deltaOut := max(0, u.OutputTokens-prev.output)
	deltaCached := max(0, u.CachedTokens-prev.cached)
	deltaTot := deltaIn + deltaOut
	p.seenMsgUsage[msgID] = tokenCounts{
		input:  max(prev.input, u.InputTokens),
		output: max(prev.output, u.OutputTokens),
		cached: max(prev.cached, u.CachedTokens),
		total:  max(prev.total, u.TotalTokens),
	}
	if deltaIn == 0 && deltaOut == 0 && deltaCached == 0 && deltaTot == 0 {
		return nil
	}
	return &v1alpha1.Usage{
		InputTokens:  deltaIn,
		OutputTokens: deltaOut,
		CachedTokens: deltaCached,
		TotalTokens:  deltaTot,
	}
}

type claudeLine struct {
	Type      string `json:"type"`
	Subtype   string `json:"subtype"`
	SessionID string `json:"session_id"`
	Message   struct {
		ID      string `json:"id"`
		Content []struct {
			Type      string          `json:"type"`
			ID        string          `json:"id"`
			ToolUseID string          `json:"tool_use_id"`
			IsError   bool            `json:"is_error"`
			Text      string          `json:"text"`
			Thinking  string          `json:"thinking"`
			Name      string          `json:"name"`
			Input     json.RawMessage `json:"input"`
		} `json:"content"`
		Usage *claudeUsage `json:"usage"`
	} `json:"message"`
	Result  string       `json:"result"`
	IsError bool         `json:"is_error"`
	Usage   *claudeUsage `json:"usage"`
}

func (p *claudeParser) parseLine(line []byte) []EmitEvent {
	var l claudeLine
	if err := json.Unmarshal(line, &l); err != nil {
		return nil
	}
	var out []EmitEvent
	if l.SessionID != "" && l.SessionID != p.nativeID {
		p.nativeID = l.SessionID
		out = append(out, EmitEvent{NativeID: l.SessionID})
	}
	switch l.Type {
	case "assistant":
		lastToolUseIdx := -1
		for _, c := range l.Message.Content {
			switch c.Type {
			case "text":
				p.texts = append(p.texts, c.Text)
				out = append(out, EmitEvent{Event: &v1alpha1.Event{
					Type: &v1alpha1.Event_Output{Output: &v1alpha1.OutputEvent{Text: c.Text}},
				}})
			case "thinking":
				if c.Thinking != "" {
					out = append(out, EmitEvent{Event: &v1alpha1.Event{
						Type: &v1alpha1.Event_Thinking{Thinking: &v1alpha1.ThinkingEvent{Text: c.Thinking}},
					}})
				}
			case "tool_use":
				if c.ID != "" {
					if p.tools == nil {
						p.tools = make(map[string]string)
					}
					p.tools[c.ID] = c.Name
				}
				lastToolUseIdx = len(out)
				out = append(out, EmitEvent{Event: &v1alpha1.Event{
					Type: &v1alpha1.Event_ToolUse{ToolUse: &v1alpha1.ToolUseEvent{
						CallId: c.ID,
						Tool:   c.Name,
						Text:   toolSummary(c.Input),
					}},
				}})
			}
		}
		if u := p.msgUsageDelta(l.Message.ID, normalizeClaudeUsage(l.Message.Usage)); u != nil {
			if lastToolUseIdx >= 0 {
				// Report the turn's usage with its last tool use, so that the
				// two are counted together.
				out[lastToolUseIdx].Usage = u
			} else {
				out = append(out, EmitEvent{Usage: u})
			}
		}
	case "user":
		for _, c := range l.Message.Content {
			if c.Type == "tool_result" {
				tool := p.tools[c.ToolUseID]
				delete(p.tools, c.ToolUseID)
				out = append(out, EmitEvent{Event: &v1alpha1.Event{
					Type: &v1alpha1.Event_ToolResult{ToolResult: &v1alpha1.ToolResultEvent{
						CallId:  c.ToolUseID,
						Tool:    tool,
						IsError: c.IsError,
					}},
				}})
			}
		}
	case "result":
		r := RunResult{
			NativeSessionID: p.nativeID,
			Text:            l.Result,
			IsError:         l.IsError || l.Subtype != "success",
			Usage:           normalizeClaudeUsage(l.Usage),
		}
		p.final = &r
	}
	return out
}

// ---- Codex runner (single-shot exec --json per input) -----------------------

// Codex wraps OpenAI's Codex CLI in non-interactive `exec --json` mode.
type Codex struct {
	Path string
}

func (c *Codex) Name() string            { return "codex" }
func (c *Codex) Binary() (string, error) { return lookBinary(c.Path, "codex") }
func (c *Codex) Close()                  {}

func (c *Codex) args(req RunRequest) []string {
	args := []string{"exec", "--json", "--skip-git-repo-check"}
	switch req.PermissionMode {
	case v1alpha1.PermissionMode_PERMISSION_MODE_ACCEPT_EDITS:
		args = append(args, "--sandbox", "workspace-write")
	case v1alpha1.PermissionMode_PERMISSION_MODE_BYPASS:
		args = append(args, "--dangerously-bypass-approvals-and-sandbox")
	}
	if req.WorkDir != "" {
		args = append(args, "-C", req.WorkDir)
	}
	if req.NativeSessionID != "" {
		args = append(args, "resume", req.NativeSessionID)
	}
	return append(args, "--", req.Prompt)
}

func (c *Codex) Run(ctx context.Context, req RunRequest, emit func(EmitEvent)) (RunResult, error) {
	if req.Compact {
		return RunResult{}, errors.New("codex exec does not support session compaction")
	}
	bin, err := c.Binary()
	if err != nil {
		return RunResult{}, err
	}
	return runCommand(ctx, bin, c.args(req), req.WorkDir, &codexParser{nativeID: req.NativeSessionID}, emit)
}

func codexItemFailed(status string, exitCode *int, errRaw json.RawMessage) bool {
	return status == "failed" || (exitCode != nil && *exitCode != 0) || (len(errRaw) > 0 && string(errRaw) != "null")
}

type codexParser struct {
	nativeID string
	lastMsg  string
	usage    *v1alpha1.Usage
	failed   bool
}

type codexLine struct {
	Type     string `json:"type"`
	ThreadID string `json:"thread_id"`
	Message  string `json:"message"`
	Item     *struct {
		ID       string          `json:"id"`
		Type     string          `json:"type"`
		Status   string          `json:"status"`
		ExitCode *int            `json:"exit_code"`
		Error    json.RawMessage `json:"error"`
		Text     string          `json:"text"`
		Command  string          `json:"command"`
		Tool     string          `json:"tool"`
		Server   string          `json:"server"`
		Query    string          `json:"query"`
		Message  string          `json:"message"`
	} `json:"item"`
	Usage *struct {
		InputTokens       int64 `json:"input_tokens"`
		CachedInputTokens int64 `json:"cached_input_tokens"`
		OutputTokens      int64 `json:"output_tokens"`
	} `json:"usage"`
	Error *struct {
		Message string `json:"message"`
	} `json:"error"`
}

func (p *codexParser) parseLine(line []byte) []EmitEvent {
	var l codexLine
	if err := json.Unmarshal(line, &l); err != nil {
		return nil
	}
	switch l.Type {
	case "thread.started":
		if l.ThreadID != "" {
			p.nativeID = l.ThreadID
			return []EmitEvent{{NativeID: l.ThreadID}}
		}
	case "item.started":
		if l.Item == nil {
			return nil
		}
		switch l.Item.Type {
		case "command_execution":
			return []EmitEvent{{Event: &v1alpha1.Event{Type: &v1alpha1.Event_ToolUse{ToolUse: &v1alpha1.ToolUseEvent{CallId: l.Item.ID, Tool: "shell", Text: l.Item.Command}}}}}
		case "mcp_tool_call":
			return []EmitEvent{{Event: &v1alpha1.Event{Type: &v1alpha1.Event_ToolUse{ToolUse: &v1alpha1.ToolUseEvent{CallId: l.Item.ID, Tool: l.Item.Server + "." + l.Item.Tool}}}}}
		case "web_search":
			return []EmitEvent{{Event: &v1alpha1.Event{Type: &v1alpha1.Event_ToolUse{ToolUse: &v1alpha1.ToolUseEvent{CallId: l.Item.ID, Tool: "web_search", Text: l.Item.Query}}}}}
		}
	case "item.completed":
		if l.Item == nil {
			return nil
		}
		isErr := codexItemFailed(l.Item.Status, l.Item.ExitCode, l.Item.Error)
		switch l.Item.Type {
		case "agent_message":
			p.lastMsg = l.Item.Text
			return []EmitEvent{{Event: &v1alpha1.Event{Type: &v1alpha1.Event_Output{Output: &v1alpha1.OutputEvent{Text: l.Item.Text}}}}}
		case "reasoning":
			return []EmitEvent{{Event: &v1alpha1.Event{Type: &v1alpha1.Event_Thinking{Thinking: &v1alpha1.ThinkingEvent{Text: l.Item.Text}}}}}
		case "command_execution":
			return []EmitEvent{{Event: &v1alpha1.Event{Type: &v1alpha1.Event_ToolResult{ToolResult: &v1alpha1.ToolResultEvent{CallId: l.Item.ID, Tool: "shell", IsError: isErr}}}}}
		case "mcp_tool_call":
			return []EmitEvent{{Event: &v1alpha1.Event{Type: &v1alpha1.Event_ToolResult{ToolResult: &v1alpha1.ToolResultEvent{CallId: l.Item.ID, Tool: l.Item.Server + "." + l.Item.Tool, IsError: isErr}}}}}
		case "web_search":
			return []EmitEvent{{Event: &v1alpha1.Event{Type: &v1alpha1.Event_ToolResult{ToolResult: &v1alpha1.ToolResultEvent{CallId: l.Item.ID, Tool: "web_search", IsError: isErr}}}}}
		case "file_change":
			return []EmitEvent{{Event: &v1alpha1.Event{Type: &v1alpha1.Event_ToolUse{ToolUse: &v1alpha1.ToolUseEvent{CallId: l.Item.ID, Tool: "file_change"}}}}}
		case "error":
			return []EmitEvent{{Event: &v1alpha1.Event{Type: &v1alpha1.Event_Error{Error: &v1alpha1.ErrorEvent{Text: l.Item.Message}}}}}
		}
	case "turn.completed":
		if l.Usage != nil {
			in := max(0, l.Usage.InputTokens)
			out := max(0, l.Usage.OutputTokens)
			cached := max(0, l.Usage.CachedInputTokens)
			p.usage = &v1alpha1.Usage{
				InputTokens:  in,
				OutputTokens: out,
				CachedTokens: cached,
				TotalTokens:  in + out,
			}
		}
	case "turn.failed":
		p.failed = true
		msg := ""
		if l.Error != nil {
			msg = l.Error.Message
		}
		return []EmitEvent{{Event: &v1alpha1.Event{Type: &v1alpha1.Event_Error{Error: &v1alpha1.ErrorEvent{Text: msg}}}}}
	case "error":
		return []EmitEvent{{Event: &v1alpha1.Event{Type: &v1alpha1.Event_Error{Error: &v1alpha1.ErrorEvent{Text: l.Message}}}}}
	}
	return nil
}

func (p *codexParser) result() RunResult {
	return RunResult{NativeSessionID: p.nativeID, Text: p.lastMsg, Usage: p.usage, IsError: p.failed}
}

func runCommand(ctx context.Context, bin string, args []string, dir string, p *codexParser, emit func(EmitEvent)) (RunResult, error) {
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.Dir = dir
	setProcessGroup(cmd)
	cmd.Cancel = func() error { return interruptProcess(cmd) }
	cmd.WaitDelay = waitDelay

	pr, pw := io.Pipe()
	cmd.Stdout = pw
	stderr := &tailBuffer{max: stderrTailBytes}
	cmd.Stderr = stderr

	if err := cmd.Start(); err != nil {
		return RunResult{}, fmt.Errorf("starting %s: %w", bin, err)
	}
	var waitErr error
	exited := make(chan struct{})
	go func() {
		waitErr = cmd.Wait()
		killProcessGroup(cmd)
		pw.Close()
		close(exited)
	}()

	sc := bufio.NewScanner(pr)
	sc.Buffer(make([]byte, 0, 64<<10), maxLineBytes)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 || line[0] != '{' {
			continue
		}
		for _, ev := range p.parseLine(line) {
			emit(ev)
		}
	}
	scanErr := sc.Err()
	if scanErr != nil {
		_, _ = io.Copy(io.Discard, pr)
	}
	<-exited
	if errors.Is(waitErr, exec.ErrWaitDelay) {
		waitErr = nil
	}
	res := p.result()
	if ctx.Err() != nil {
		return res, ctx.Err()
	}
	if scanErr != nil {
		return res, fmt.Errorf("reading agent output: %w", scanErr)
	}
	if waitErr != nil {
		var ee *exec.ExitError
		if errors.As(waitErr, &ee) {
			return res, fmt.Errorf("%s exited with code %d: %s", bin, ee.ExitCode(), strings.TrimSpace(stderr.String()))
		}
		return res, waitErr
	}
	return res, nil
}

// ---- shared helpers ---------------------------------------------------------

func toolSummary(raw json.RawMessage) string {
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return ""
	}
	for _, k := range []string{"command", "file_path", "path", "pattern", "url", "query", "description"} {
		switch v := m[k].(type) {
		case string:
			if v != "" {
				return v
			}
		case []any:
			var parts []string
			for _, p := range v {
				if s, ok := p.(string); ok {
					parts = append(parts, s)
				}
			}
			if len(parts) > 0 {
				return strings.Join(parts, " ")
			}
		}
	}
	return ""
}

type tailBuffer struct {
	mu  sync.Mutex
	max int
	buf []byte
}

func (t *tailBuffer) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.buf = append(t.buf, p...)
	if over := len(t.buf) - t.max; over > 0 {
		t.buf = append(t.buf[:0:0], t.buf[over:]...)
	}
	return len(p), nil
}

func (t *tailBuffer) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return string(t.buf)
}
