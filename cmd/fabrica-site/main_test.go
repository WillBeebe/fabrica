package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestValidateReport(t *testing.T) {
	tmp := t.TempDir()
	good := filepath.Join(tmp, "good.json")
	if err := os.WriteFile(good, []byte(`{"schema":"agent-report/v1","project":"fabrica","status":"ok","summary":"all passed","result":{"a":1}}`), 0600); err != nil {
		t.Fatal(err)
	}
	var out, errBuf bytes.Buffer
	if code := run([]string{"--validate-report", good, "--project", "fabrica"}, &out, &errBuf); code != 0 {
		t.Fatalf("valid report rejected: %s", errBuf.String())
	}

	dup := filepath.Join(tmp, "dup.json")
	if err := os.WriteFile(dup, []byte(`{"schema":"agent-report/v1","project":"fabrica","status":"ok","status":"ok","summary":"x","result":{}}`), 0600); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	errBuf.Reset()
	if code := run([]string{"--validate-report", dup, "--project", "fabrica"}, &out, &errBuf); code == 0 {
		t.Fatalf("expected duplicate key report to fail")
	}
}
