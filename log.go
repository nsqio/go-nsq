package nsq

import (
	"context"
	"log/slog"
	"runtime"
	"time"
)

// levelUnset is the LogLevel of a Consumer or Producer until SetLogger or
// SetLoggerLevel is called
const levelUnset LogLevel = -1

// slogSink adapts a *slog.Logger so that it can be stored per LogLevel
// alongside loggers supplied to the deprecated SetLogger methods. This lets
// those methods override (or, given nil, silence) it.
type slogSink struct {
	logger *slog.Logger // if nil, slog.Default() at the time of logging
	attrs  []any        // key/value pairs added to every record
}

// Output implements the logger interface. Messages from this package are
// written with emit instead, which preserves their structure.
func (s *slogSink) Output(calldepth int, msg string) error {
	s.slogger().Info(msg, s.attrs...)
	return nil
}

func (s *slogSink) slogger() *slog.Logger {
	if s.logger != nil {
		return s.logger
	}
	return slog.Default()
}

// emit writes a record to the slog.Logger if its slog.Handler has lvl enabled
// and lvl is at least minLvl. A minLvl of levelUnset filters nothing further.
//
// It must be called directly from a log method, so that the source location of
// the record is that of the log method's caller.
func (s *slogSink) emit(minLvl, lvl LogLevel, e logEvent, attrs ...any) {
	ctx := context.Background()
	logger := s.slogger()
	level := lvl.slogLevel()
	if lvl < minLvl || !logger.Enabled(ctx, level) {
		return
	}

	var pcs [1]uintptr
	runtime.Callers(3, pcs[:]) // skip Callers, emit and the log method

	record := slog.NewRecord(time.Now(), level, e.msg, pcs[0])
	record.Add(s.attrs...)
	record.Add(attrs...)
	record.Add(e.attrs...)
	_ = logger.Handler().Handle(ctx, record)
}

// logEnabled reports whether a message at lvl would be written to l. Use it to
// avoid building the arguments of a log call on frequently executed paths.
func logEnabled(l logger, minLvl, lvl LogLevel) bool {
	if l == nil {
		return false
	}
	if s, ok := l.(*slogSink); ok {
		return lvl >= minLvl && s.slogger().Enabled(context.Background(), lvl.slogLevel())
	}
	return lvl >= minLvl.textLevel()
}

// logEvent is the structured form of a log message, used with slog
type logEvent struct {
	msg   string
	attrs []any // key/value pairs, as accepted by slog.Logger.Log
}

func event(msg string, attrs ...any) logEvent {
	return logEvent{msg: msg, attrs: attrs}
}

// textLevel is the minimum level written to a logger supplied to the deprecated
// SetLogger methods
func (lvl LogLevel) textLevel() LogLevel {
	if lvl == levelUnset {
		return LogLevelInfo
	}
	return lvl
}

func (lvl LogLevel) slogLevel() slog.Level {
	switch lvl {
	case LogLevelInfo:
		return slog.LevelInfo
	case LogLevelWarning:
		return slog.LevelWarn
	case LogLevelError:
		return slog.LevelError
	}
	return slog.LevelDebug
}
