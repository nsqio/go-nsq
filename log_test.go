package nsq

import (
	"bytes"
	"encoding/json"
	"log"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func newSlogConfig(buf *bytes.Buffer, level slog.Level) *Config {
	config := NewConfig()
	config.Logger = slog.New(slog.NewJSONHandler(buf, &slog.HandlerOptions{
		AddSource: true,
		Level:     level,
	}))
	return config
}

func decodeRecord(t *testing.T, buf *bytes.Buffer) map[string]any {
	t.Helper()
	var record map[string]any
	if err := json.Unmarshal(buf.Bytes(), &record); err != nil {
		t.Fatalf("expected a single record, got %q: %s", buf.String(), err)
	}
	buf.Reset()
	return record
}

func expectFields(t *testing.T, record map[string]any, expected map[string]any) {
	t.Helper()
	for k, v := range expected {
		if record[k] != v {
			t.Errorf("%s: expected %v, got %v", k, v, record[k])
		}
	}
	source, _ := record["source"].(map[string]any)
	file, _ := source["file"].(string)
	if filepath.Base(file) != "log_test.go" {
		t.Errorf("unexpected source file %q", file)
	}
}

func TestConsumerStateLog(t *testing.T) {
	var buf bytes.Buffer
	config := newSlogConfig(&buf, slog.LevelDebug)
	// longer than the test
	config.BackoffMultiplier = time.Minute
	q, err := NewConsumer("test_topic", "test_channel", config)
	if err != nil {
		t.Fatal(err)
	}

	for _, test := range []struct {
		event    stateEvent
		from, to string // empty if there is no transition
		level    float64
		msg      string
	}{
		{messageSucceeded, "", "", 0, ""},
		{messageFailed, "flowing", "waiting", 1, "backing off, setting all to RDY 0"},
		{messageFailed, "", "", 0, ""},
		{timerFired, "waiting", "testing", 1, "backoff timeout expired, testing with RDY 1"},
		{messageSucceeded, "testing", "flowing", 0, "exiting backoff"},
	} {
		buf.Reset()
		q.updateState(func(s *consumerState) effects { return s.handle(test.event) })

		if test.from == "" {
			if buf.Len() != 0 {
				t.Fatalf("%s: unexpected %q", test.event, buf.String())
			}
			continue
		}
		var records []map[string]any
		for dec := json.NewDecoder(&buf); dec.More(); {
			var record map[string]any
			if err := dec.Decode(&record); err != nil {
				t.Fatal(err)
			}
			records = append(records, record)
		}
		if len(records) != 2 {
			t.Fatalf("%s: got %d records, want 2: %v", test.event, len(records), records)
		}
		for k, v := range map[string]any{
			"level":         "DEBUG",
			"msg":           "state changed",
			"from":          test.from,
			"to":            test.to,
			"cause":         test.event.String(),
			"backoff_level": test.level,
		} {
			if records[0][k] != v {
				t.Errorf("%s: %s is %v, want %v", test.event, k, records[0][k], v)
			}
		}
		if records[1]["level"] != "WARN" || records[1]["msg"] != test.msg {
			t.Errorf("%s: got %v, want %q", test.event, records[1], test.msg)
		}
	}
}

func TestConsumerSlog(t *testing.T) {
	var buf bytes.Buffer
	q, err := NewConsumer("test_topic", "test_channel", newSlogConfig(&buf, slog.LevelDebug))
	if err != nil {
		t.Fatal(err)
	}

	q.log(LogLevelDebug, event("hello", "nsqd", "127.0.0.1:4150"), "(%s) hello", "127.0.0.1:4150")
	expectFields(t, decodeRecord(t, &buf), map[string]any{
		"level":   "DEBUG",
		"msg":     "hello",
		"topic":   "test_topic",
		"channel": "test_channel",
		"nsqd":    "127.0.0.1:4150",
	})

	// connections created by the consumer share its attributes
	conn := NewConn("127.0.0.1:4150", &q.config, &consumerConnDelegate{q})
	for level := range q.logger {
		conn.SetLoggerForLevel(q.logger[level], LogLevel(level), "")
	}
	conn.log(LogLevelWarning, event("hello"), "hello")
	expectFields(t, decodeRecord(t, &buf), map[string]any{
		"level":   "WARN",
		"topic":   "test_topic",
		"channel": "test_channel",
		"nsqd":    "127.0.0.1:4150",
	})
}

func TestProducerSlog(t *testing.T) {
	var buf bytes.Buffer
	w, err := NewProducer("127.0.0.1:4150", newSlogConfig(&buf, slog.LevelInfo))
	if err != nil {
		t.Fatal(err)
	}

	w.log(LogLevelDebug, event("hello"), "hello")
	if buf.Len() != 0 {
		t.Fatalf("expected the handler to filter debug, got %q", buf.String())
	}

	w.log(LogLevelError, event("hello", "topic", "test_topic"), "hello")
	record := decodeRecord(t, &buf)
	expectFields(t, record, map[string]any{
		"level": "ERROR",
		"topic": "test_topic",
	})
	if record["producer_id"] == nil {
		t.Error("missing producer_id")
	}
}

func TestConnSlog(t *testing.T) {
	var buf bytes.Buffer
	config := newSlogConfig(&buf, slog.LevelInfo)
	conn := NewConn("127.0.0.1:4150", config, nil)

	conn.log(LogLevelInfo, event("hello"), "hello")
	expectFields(t, decodeRecord(t, &buf), map[string]any{
		"msg":  "hello",
		"nsqd": "127.0.0.1:4150",
	})
}

func TestSetLoggerOverridesSlog(t *testing.T) {
	var slogBuf, legacyBuf bytes.Buffer
	w, err := NewProducer("127.0.0.1:4150", newSlogConfig(&slogBuf, slog.LevelInfo))
	if err != nil {
		t.Fatal(err)
	}
	legacy := log.New(&legacyBuf, "", 0)

	// a single level
	w.SetLoggerForLevel(legacy, LogLevelError)
	w.log(LogLevelError, event("structured"), "legacy %d", 1)
	if slogBuf.Len() != 0 || !strings.HasPrefix(legacyBuf.String(), "ERR ") ||
		!strings.HasSuffix(legacyBuf.String(), " legacy 1\n") {
		t.Fatalf("unexpected output slog=%q legacy=%q", slogBuf.String(), legacyBuf.String())
	}
	w.log(LogLevelInfo, event("structured"), "legacy")
	if slogBuf.Len() == 0 {
		t.Fatal("expected other levels to use Config.Logger")
	}

	// a nil logger silences all output
	slogBuf.Reset()
	legacyBuf.Reset()
	w.SetLogger(nil, LogLevelInfo)
	w.log(LogLevelError, event("structured"), "legacy")
	if slogBuf.Len() != 0 || legacyBuf.Len() != 0 {
		t.Fatalf("unexpected output slog=%q legacy=%q", slogBuf.String(), legacyBuf.String())
	}
}

func TestDefaultSlog(t *testing.T) {
	previous, output, flags := slog.Default(), log.Writer(), log.Flags()
	defer func() {
		slog.SetDefault(previous)
		log.SetOutput(output)
		log.SetFlags(flags)
	}()

	// NewConfig picks up the default logger
	var buf bytes.Buffer
	slog.SetDefault(newSlogConfig(&buf, slog.LevelInfo).Logger)

	w, err := NewProducer("127.0.0.1:4150", NewConfig())
	if err != nil {
		t.Fatal(err)
	}

	w.log(LogLevelInfo, event("hello"), "hello")
	record := decodeRecord(t, &buf)
	expectFields(t, record, map[string]any{"level": "INFO", "msg": "hello"})
	if record["producer_id"] == nil {
		t.Error("missing producer_id")
	}

	// an explicit level cannot enable a level the handler has disabled
	w.SetLoggerLevel(LogLevelDebug)
	w.log(LogLevelDebug, event("hello"), "hello")
	if buf.Len() != 0 {
		t.Fatalf("expected the handler to filter debug, got %q", buf.String())
	}

	// but it can filter out more than the handler does
	w.SetLoggerLevel(LogLevelError)
	w.log(LogLevelWarning, event("hello"), "hello")
	if buf.Len() != 0 {
		t.Fatalf("expected warning to be filtered, got %q", buf.String())
	}
	w.log(LogLevelError, event("hello"), "hello")
	expectFields(t, decodeRecord(t, &buf), map[string]any{"level": "ERROR"})

	// a handler with every level disabled receives nothing
	slog.SetDefault(newSlogConfig(&buf, slog.LevelError+4).Logger)
	w, err = NewProducer("127.0.0.1:4150", NewConfig())
	if err != nil {
		t.Fatal(err)
	}
	w.log(LogLevelError, event("hello"), "hello")
	if buf.Len() != 0 {
		t.Fatalf("expected the handler to be disabled, got %q", buf.String())
	}
}

func TestLogEnabled(t *testing.T) {
	var buf bytes.Buffer
	info := &slogSink{logger: newSlogConfig(&buf, slog.LevelInfo).Logger}
	debug := &slogSink{logger: newSlogConfig(&buf, slog.LevelDebug).Logger}
	legacy := log.New(&buf, "", 0)

	for _, tc := range []struct {
		name     string
		logger   logger
		minLvl   LogLevel
		expected bool
	}{
		{"nil", nil, LogLevelDebug, false},
		{"handler disabled", info, levelUnset, false},
		{"handler disabled, level set", info, LogLevelDebug, false},
		{"handler enabled", debug, levelUnset, true},
		{"handler enabled, level filtered", debug, LogLevelInfo, false},
		{"legacy default level", legacy, levelUnset, false},
		{"legacy debug level", legacy, LogLevelDebug, true},
	} {
		if got := logEnabled(tc.logger, tc.minLvl, LogLevelDebug); got != tc.expected {
			t.Errorf("%s: expected %v, got %v", tc.name, tc.expected, got)
		}
	}
}

func TestNilConfigLogger(t *testing.T) {
	config := NewConfig()
	config.Logger = nil

	w, err := NewProducer("127.0.0.1:4150", config)
	if err != nil {
		t.Fatal(err)
	}
	if logEnabled(w.logger[LogLevelError], w.logLvl, LogLevelError) {
		t.Error("expected a nil Config.Logger to disable logging")
	}
}
