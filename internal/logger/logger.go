// Package logger provides structured logging with per-node log files and
// secret redaction.
package logger

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
)

type Logger struct {
	mu       sync.Mutex
	dir      string
	console  io.Writer
	consoleMu *sync.Mutex
	level    slog.Level
	runFile  *os.File
	nodeFile map[string]*os.File
	global   *slog.Logger
}

// New creates a logger writing human-readable output to console and JSON
// lines to <dir>/run.log. Each node gets its own <dir>/<node>.log.
func New(dir string, console io.Writer, level slog.Level) (*Logger, error) {
	if console == nil {
		console = io.Discard
	}
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, fmt.Errorf("create log dir %s: %w", dir, err)
	}
	runFile, err := os.OpenFile(filepath.Join(dir, "run.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o640)
	if err != nil {
		return nil, fmt.Errorf("open run log: %w", err)
	}
	l := &Logger{
		dir:      dir,
		console:  console,
		consoleMu: &sync.Mutex{},
		level:    level,
		runFile:  runFile,
		nodeFile: map[string]*os.File{},
	}
	l.global = slog.New(newTee(
		newRedacting(newConsoleHandler(console, level, l.consoleMu)),
		newRedacting(slog.NewJSONHandler(runFile, &slog.HandlerOptions{Level: slog.LevelDebug})),
	))
	return l, nil
}

func (l *Logger) Global() *slog.Logger { return l.global }

// Node returns a logger that mirrors output to the console and to the node's
// dedicated log file.
func (l *Logger) Node(name string) *slog.Logger {
	name = sanitizeName(name)
	l.mu.Lock()
	defer l.mu.Unlock()
	f, ok := l.nodeFile[name]
	if !ok {
		var err error
		f, err = os.OpenFile(filepath.Join(l.dir, name+".log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o640)
		if err != nil {
			// Fall back to the global logger rather than failing a command.
			return l.global.With("node", name)
		}
		l.nodeFile[name] = f
	}
	return slog.New(newTee(
		newRedacting(newConsoleHandler(l.console, l.level, l.consoleMu)),
		newRedacting(slog.NewJSONHandler(f, &slog.HandlerOptions{Level: slog.LevelDebug})),
	)).With("node", name)
}

func (l *Logger) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	var errs []error
	if l.runFile != nil {
		errs = append(errs, l.runFile.Close())
	}
	for _, f := range l.nodeFile {
		errs = append(errs, f.Close())
	}
	return errors.Join(errs...)
}

func sanitizeName(name string) string {
	name = strings.TrimSpace(name)
	name = strings.ReplaceAll(name, string(os.PathSeparator), "_")
	name = strings.ReplaceAll(name, "/", "_")
	name = strings.ReplaceAll(name, `\`, "_")
	if name == "" {
		return "node"
	}
	return name
}

// --- handler plumbing -------------------------------------------------------

// consoleHandler renders compact, human-readable events to the terminal.
// Full structured records remain available in run.log and per-node JSON logs.
type consoleHandler struct {
	w       io.Writer
	level   slog.Level
	mu      *sync.Mutex
	attrs   []slog.Attr
	groups  []string
}

func newConsoleHandler(w io.Writer, level slog.Level, mu *sync.Mutex) slog.Handler {
	if mu == nil {
		mu = &sync.Mutex{}
	}
	return consoleHandler{w: w, level: level, mu: mu}
}

func (h consoleHandler) Enabled(_ context.Context, level slog.Level) bool {
	return level >= h.level
}

func (h consoleHandler) Handle(_ context.Context, record slog.Record) error {
	attrs := make([]slog.Attr, 0, len(h.attrs)+record.NumAttrs())
	for _, attr := range h.attrs {
		attrs = append(attrs, attr)
	}
	record.Attrs(func(attr slog.Attr) bool {
		attrs = append(attrs, attr)
		return true
	})

	var fields []consoleField
	for _, attr := range attrs {
		fields = append(fields, flattenConsoleAttr(attr, h.groups)...)
	}

	node := ""
	for _, field := range fields {
		if field.key == "node" {
			node = field.value
			break
		}
	}

	var line strings.Builder
	if !record.Time.IsZero() {
		line.WriteString(record.Time.Format("15:04:05"))
		line.WriteByte(' ')
	}
	fmt.Fprintf(&line, "%-5s %s", consoleLevel(record.Level), sanitizeConsoleText(record.Message))

	var output string
	var failures string
	var remaining []consoleField
	for _, field := range fields {
		switch field.key {
		case "output":
			output = field.value
		case "failures":
			failures = field.value
		default:
			remaining = append(remaining, field)
		}
	}
	for _, field := range remaining {
		value := sanitizeConsoleText(field.value)
		if field.key == "error" {
			value = compactConsoleError(value, node)
		}
		fmt.Fprintf(&line, " %s=%s", field.key, quoteConsoleValue(value))
	}
	if output != "" && record.Message != "kubeadm upgrade plan" {
		fmt.Fprintf(&line, " output=%s", quoteConsoleValue(fmt.Sprintf("%d lines captured; see %s", countLines(output), nodeLogName(node))))
	}
	line.WriteByte('\n')

	var block strings.Builder
	block.WriteString(line.String())

	// The kubeadm plan is short and useful to operators, so render it as a
	// normal indented block instead of a single escaped slog attribute.
	if output != "" && record.Message == "kubeadm upgrade plan" {
		block.WriteString("    ┌─ kubeadm upgrade plan output\n")
		lines := strings.Split(strings.TrimRight(output, "\r\n"), "\n")
		const maxPlanLines = 100
		if len(lines) > maxPlanLines {
			lines = lines[:maxPlanLines]
		}
		for _, outputLine := range lines {
			block.WriteString("    │ ")
			block.WriteString(sanitizeConsoleText(outputLine))
			block.WriteByte('\n')
		}
		if countLines(output) > len(lines) {
			fmt.Fprintf(&block, "    │ ... %d more lines; full output: %s\n", countLines(output)-len(lines), nodeLogName(node))
		}
		block.WriteString("    └─\n")
	}

	// Health failures are emitted as separate, readable bullets. The original
	// compact field is retained unchanged in the structured log file.
	if failures != "" {
		for _, failure := range strings.Split(failures, " | ") {
			failure = strings.TrimSpace(sanitizeConsoleText(failure))
			if failure == "" {
				continue
			}
			block.WriteString("    - ")
			block.WriteString(failure)
			block.WriteByte('\n')
		}
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	_, err := io.WriteString(h.w, block.String())
	return err
}

func (h consoleHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	next := h
	next.attrs = append(append([]slog.Attr(nil), h.attrs...), attrs...)
	return next
}

func (h consoleHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	next := h
	next.groups = append(append([]string(nil), h.groups...), name)
	return next
}

type consoleField struct {
	key   string
	value string
}

func flattenConsoleAttr(attr slog.Attr, groups []string) []consoleField {
	attr.Value = attr.Value.Resolve()
	key := strings.TrimSpace(strings.Join(append(append([]string(nil), groups...), attr.Key), "."))
	if attr.Value.Kind() == slog.KindGroup {
		var fields []consoleField
		nextGroups := append([]string(nil), groups...)
		if attr.Key != "" {
			nextGroups = append(nextGroups, attr.Key)
		}
		for _, child := range attr.Value.Group() {
			fields = append(fields, flattenConsoleAttr(child, nextGroups)...)
		}
		return fields
	}
	if key == "" {
		return nil
	}
	return []consoleField{{key: key, value: consoleValue(attr.Value)}}
}

func consoleValue(value slog.Value) string {
	switch value.Kind() {
	case slog.KindString:
		return value.String()
	case slog.KindBool:
		return strconv.FormatBool(value.Bool())
	case slog.KindInt64:
		return strconv.FormatInt(value.Int64(), 10)
	case slog.KindUint64:
		return strconv.FormatUint(value.Uint64(), 10)
	case slog.KindFloat64:
		return strconv.FormatFloat(value.Float64(), 'g', -1, 64)
	case slog.KindDuration:
		return value.Duration().Round(time.Millisecond).String()
	case slog.KindTime:
		return value.Time().Format(time.RFC3339)
	case slog.KindAny:
		return fmt.Sprint(value.Any())
	default:
		return value.String()
	}
}

func consoleLevel(level slog.Level) string {
	switch {
	case level >= slog.LevelError:
		return "ERROR"
	case level >= slog.LevelWarn:
		return "WARN"
	case level >= slog.LevelInfo:
		return "INFO"
	default:
		return "DEBUG"
	}
}

func quoteConsoleValue(value string) string {
	if value == "" {
		return "\"\""
	}
	if strings.ContainsAny(value, " \t\r\n\"") {
		return strconv.Quote(value)
	}
	return value
}

func sanitizeConsoleText(value string) string {
	var out strings.Builder
	for _, r := range value {
		if r == '\n' || r == '\r' || r == '\t' || !unicode.IsControl(r) {
			out.WriteRune(r)
		}
	}
	return out.String()
}

func countLines(value string) int {
	if value == "" {
		return 0
	}
	return strings.Count(strings.TrimRight(value, "\n"), "\n") + 1
}

func compactConsoleError(value, node string) string {
	const maxErrorRunes = 280
	details := detailsLogName(node)

	// kube-apiserver wraps failed verbose ReadyZ output in an InternalError.
	// Extract the failed health-check names instead of printing the entire
	// escaped list of successful checks on the console.
	if strings.Contains(value, "readyz check failed") {
		var failed []string
		seen := make(map[string]struct{})
		for _, part := range strings.Split(value, `\n`) {
			start := strings.Index(part, "[-]")
			if start < 0 {
				continue
			}
			line := part[start+3:]
			end := strings.Index(line, " failed")
			if end < 0 {
				continue
			}
			name := strings.TrimSpace(line[:end])
			if name == "" {
				continue
			}
			if _, ok := seen[name]; ok {
				continue
			}
			seen[name] = struct{}{}
			failed = append(failed, name)
		}
		if len(failed) > 0 {
			const maxFailedChecks = 4
			shown := failed
			if len(shown) > maxFailedChecks {
				shown = shown[:maxFailedChecks]
			}
			summary := "API server ReadyZ failed: " + strings.Join(shown, ", ")
			if len(failed) > len(shown) {
				summary += fmt.Sprintf(" (+%d more)", len(failed)-len(shown))
			}
			return summary + "; details in " + details
		}
	}

	runes := []rune(value)
	if len(runes) <= maxErrorRunes {
		return value
	}
	return string(runes[:maxErrorRunes]) + fmt.Sprintf("... (truncated; details in %s)", details)
}

func detailsLogName(node string) string {
	if strings.TrimSpace(node) == "" {
		return "run.log"
	}
	return nodeLogName(node)
}

func nodeLogName(node string) string {
	node = sanitizeName(node)
	return node + ".log"
}

type teeHandler struct {
	handlers []slog.Handler
}

func newTee(hs ...slog.Handler) slog.Handler { return teeHandler{handlers: hs} }

func (t teeHandler) Enabled(ctx context.Context, l slog.Level) bool {
	for _, h := range t.handlers {
		if h.Enabled(ctx, l) {
			return true
		}
	}
	return false
}

func (t teeHandler) Handle(ctx context.Context, r slog.Record) error {
	var errs []error
	for _, h := range t.handlers {
		if !h.Enabled(ctx, r.Level) {
			continue
		}
		if err := h.Handle(ctx, r.Clone()); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (t teeHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	next := make([]slog.Handler, len(t.handlers))
	for i, h := range t.handlers {
		next[i] = h.WithAttrs(attrs)
	}
	return teeHandler{handlers: next}
}

func (t teeHandler) WithGroup(name string) slog.Handler {
	next := make([]slog.Handler, len(t.handlers))
	for i, h := range t.handlers {
		next[i] = h.WithGroup(name)
	}
	return teeHandler{handlers: next}
}

type redactingHandler struct {
	inner slog.Handler
}

func newRedacting(h slog.Handler) slog.Handler { return redactingHandler{inner: h} }

func (h redactingHandler) Enabled(ctx context.Context, l slog.Level) bool {
	return h.inner.Enabled(ctx, l)
}

func (h redactingHandler) Handle(ctx context.Context, r slog.Record) error {
	r2 := slog.NewRecord(r.Time, r.Level, Redact(r.Message), r.PC)
	r.Attrs(func(a slog.Attr) bool {
		r2.AddAttrs(redactAttr(a))
		return true
	})
	return h.inner.Handle(ctx, r2)
}

func (h redactingHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	redacted := make([]slog.Attr, len(attrs))
	for i, a := range attrs {
		redacted[i] = redactAttr(a)
	}
	return redactingHandler{inner: h.inner.WithAttrs(redacted)}
}

func (h redactingHandler) WithGroup(name string) slog.Handler {
	return redactingHandler{inner: h.inner.WithGroup(name)}
}

func redactAttr(a slog.Attr) slog.Attr {
	if RedactKey(a.Key) {
		return slog.String(a.Key, redacted)
	}
	switch a.Value.Kind() {
	case slog.KindString:
		return slog.String(a.Key, Redact(a.Value.String()))
	case slog.KindGroup:
		group := a.Value.Group()
		out := make([]slog.Attr, len(group))
		for i, g := range group {
			out[i] = redactAttr(g)
		}
		return slog.Group(a.Key, attrsToAny(out)...)
	default:
		return a
	}
}

func attrsToAny(attrs []slog.Attr) []any {
	out := make([]any, len(attrs))
	for i, a := range attrs {
		out[i] = a
	}
	return out
}
