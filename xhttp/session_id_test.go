package xhttp

import (
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

func TestSessionIDCharset(t *testing.T) {
	// Isolate an accidentally nonterminating rejection sampler so regression
	// failures do not strand a CPU-spinning goroutine in the test process.
	for _, table := range []string{"ALPHABET", "Alphabet", "BASE36", "Base62", "HEX", "alphabet", "base36", "hex", "number", "01", strings.Repeat("a", 256)} {
		t.Run(table, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSessionIDCharsetHelper$")
			cmd.Env = append(os.Environ(), "SING_XHTTP_TEST_ID_TABLE="+table, "GORACE=atexit_sleep_ms=0")
			output, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("session generation: %v (%v): %s", err, ctx.Err(), output)
			}
		})
	}
	if err := (Options{SessionIDTable: strings.Repeat("x", 257)}).Validate(); err == nil {
		t.Fatal("unrepresentable character table accepted")
	}
}

func TestSessionIDCharsetHelper(t *testing.T) {
	table := os.Getenv("SING_XHTTP_TEST_ID_TABLE")
	if table == "" {
		t.Skip("subprocess helper")
	}
	codec := newCodec(Options{SessionIDTable: table, SessionIDLength: &Range{From: 8, To: 32}})
	if predefined, ok := PredefinedTable[table]; ok {
		table = predefined
	}
	for range 100 {
		id := codec.generateSessionID()
		if len(id) < 8 || len(id) > 32 {
			t.Fatalf("invalid length: %d", len(id))
		}
		for _, ch := range []byte(id) {
			if !strings.ContainsRune(table, rune(ch)) {
				t.Fatalf("unexpected character %q in %q", ch, id)
			}
		}
	}
}
