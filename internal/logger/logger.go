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
	"strings"
	"sync"
)

type Logger struct {
	mu       sync.Mutex
	dir      string
	console  io.Writer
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
		level:    level,
		runFile:  runFile,
		nodeFile: map[string]*os.File{},
	}
	l.global = slog.New(newTee(
		newRedacting(slog.NewTextHandler(console, &slog.HandlerOptions{Level: level})),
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
		newRedacting(slog.NewTextHandler(l.console, &slog.HandlerOptions{Level: l.level})),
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
