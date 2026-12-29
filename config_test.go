package nsq

import (
	"math/rand"
	"net"
	"reflect"
	"testing"
	"time"
)

func TestConfigSet(t *testing.T) {
	c := NewConfig()
	if err := c.Set("not a real config value", struct{}{}); err == nil {
		t.Error("No error when setting an invalid value")
	}
	if err := c.Set("tls_v1", "lol"); err == nil {
		t.Error("No error when setting `tls_v1` to an invalid value")
	}
	if err := c.Set("tls_v1", true); err != nil {
		t.Errorf("Error setting `tls_v1` config. %s", err)
	}

	if err := c.Set("tls-insecure-skip-verify", true); err != nil {
		t.Errorf("Error setting `tls-insecure-skip-verify` config. %v", err)
	}
	if c.TlsConfig.InsecureSkipVerify != true {
		t.Errorf("Error setting `tls-insecure-skip-verify` config: %v", c.TlsConfig)
	}
	if err := c.Set("tls-min-version", "tls1.2"); err != nil {
		t.Errorf("Error setting `tls-min-version` config: %s", err)
	}
	if err := c.Set("tls-min-version", "tls1.3"); err == nil {
		t.Error("No error when setting `tls-min-version` to an invalid value")
	}
	if err := c.Set("local_addr", &net.TCPAddr{}); err != nil {
		t.Errorf("Error setting `local_addr` config: %s", err)
	}
	if err := c.Set("local_addr", "1.2.3.4:27015"); err != nil {
		t.Errorf("Error setting `local_addr` config: %s", err)
	}
	if err := c.Set("dial_timeout", "5s"); err != nil {
		t.Errorf("Error setting `dial_timeout` config: %s", err)
	}
	if c.LocalAddr.String() != "1.2.3.4:27015" {
		t.Error("Failed to assign `local_addr` config")
	}
	if reflect.ValueOf(c.BackoffStrategy).Type().String() != "*nsq.ExponentialStrategy" {
		t.Error("Failed to set default `exponential` backoff strategy")
	}
	if err := c.Set("backoff_strategy", "full_jitter"); err != nil {
		t.Errorf("Failed to assign `backoff_strategy` config: %v", err)
	}
	if reflect.ValueOf(c.BackoffStrategy).Type().String() != "*nsq.FullJitterStrategy" {
		t.Error("Failed to set `full_jitter` backoff strategy")
	}
}

func TestConfigValidate(t *testing.T) {
	c := NewConfig()
	if err := c.Validate(); err != nil {
		t.Error("initialized config is invalid")
	}
	c.DeflateLevel = 100
	if err := c.Validate(); err == nil {
		t.Error("no error set for invalid value")
	}
}

func TestExponentialBackoff(t *testing.T) {
	expected := []time.Duration{
		1 * time.Second,
		2 * time.Second,
		8 * time.Second,
		32 * time.Second,
	}
	backoffTest(t, expected, func(c *Config) BackoffStrategy {
		return &ExponentialStrategy{cfg: c}
	})
}

func TestFullJitterBackoff(t *testing.T) {
	expected := []time.Duration{
		724039541 * time.Nanosecond,
		1603903257 * time.Nanosecond,
		5232470547 * time.Nanosecond,
		21467499218 * time.Nanosecond,
	}
	backoffTest(t, expected, func(c *Config) BackoffStrategy {
		return &FullJitterStrategy{cfg: c, rng: rand.New(rand.NewSource(99))}
	})
}

func backoffTest(t *testing.T, expected []time.Duration, cb func(c *Config) BackoffStrategy) {
	config := NewConfig()
	attempts := []int{0, 1, 3, 5}
	s := cb(config)
	for i := range attempts {
		result := s.Calculate(attempts[i])
		if result != expected[i] {
			t.Fatalf("wrong backoff duration %v for attempt %d (should be %v)",
				result, attempts[i], expected[i])
		}
	}
}

func TestBackoffZeroMultiplierAndOverflow(t *testing.T) {
	config := NewConfig()
	config.BackoffMultiplier = 0
	jitter := &FullJitterStrategy{cfg: config, rng: rand.New(rand.NewSource(99))}
	if got := jitter.Calculate(1); got != 0 {
		t.Fatalf("full jitter with zero multiplier: got %v, want 0", got)
	}

	config.BackoffMultiplier = time.Second
	exp := &ExponentialStrategy{cfg: config}
	if got := exp.Calculate(100); got <= 0 {
		t.Fatalf("exponential backoff overflowed: got %v, want positive", got)
	}
	if got := jitter.Calculate(100); got < 0 {
		t.Fatalf("full jitter backoff overflowed: got %v, want non-negative", got)
	}
}

func TestConfigSetRejectsOverflowingValues(t *testing.T) {
	for _, tc := range []struct {
		option string
		value  interface{}
	}{
		{"max_attempts", "65536"},
		{"max_attempts", -1},
		{"max_attempts", 65537},
		{"sample_rate", int64(4294967297)},
		{"max_msg_size", "4294967297"},
		{"output_buffer_size", ^uint64(0)},
		{"output_buffer_size", uint64(1) << 63},
	} {
		c := NewConfig()
		if err := c.Set(tc.option, tc.value); err == nil {
			t.Errorf("Set(%q, %v) succeeded, want overflow error (max_attempts=%d sample_rate=%d max_msg_size=%d)",
				tc.option, tc.value, c.MaxAttempts, c.SampleRate, c.MaxMsgSize)
		}
	}

	c := NewConfig()
	if err := c.Set("max_attempts", "65535"); err != nil {
		t.Errorf("Set(max_attempts, 65535) failed: %v", err)
	}
	if c.MaxAttempts != 65535 {
		t.Errorf("max_attempts = %d, want 65535", c.MaxAttempts)
	}
}
