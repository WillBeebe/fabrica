package main

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/WillBeebe/fabrica"
)

func decodeSingleReport(t *testing.T, data []byte) fabrica.Report {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(data))
	var rep fabrica.Report
	if err := dec.Decode(&rep); err != nil {
		t.Fatalf("stdout is not valid JSON report: %v\noutput:\n%s", err, string(data))
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		t.Fatalf("stdout contains more than one JSON value (extra=%v)", extra)
	}
	if rep.Schema != fabrica.ReportSchema {
		t.Fatalf("schema = %q, want %q", rep.Schema, fabrica.ReportSchema)
	}
	if rep.Project != fabrica.ProjectName {
		t.Fatalf("project = %q, want %q", rep.Project, fabrica.ProjectName)
	}
	if rep.Summary == "" {
		t.Fatalf("summary must be non-empty")
	}
	return rep
}

func TestCLI_Demo(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := run([]string{"demo"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("demo exit code = %d, stderr = %s", code, stderr.String())
	}
	if stderr.Len() != 0 {
		t.Fatalf("demo wrote unexpected stderr: %s", stderr.String())
	}

	rep := decodeSingleReport(t, stdout.Bytes())
	if rep.Status != fabrica.ReportStatusOK {
		t.Fatalf("demo status = %q, want ok", rep.Status)
	}
	resultMap, ok := rep.Result.(map[string]any)
	if !ok {
		t.Fatalf("demo result is not a JSON object: %T", rep.Result)
	}
	metrics, ok := resultMap["metrics"].(map[string]any)
	if !ok {
		t.Fatalf("demo result missing metrics object")
	}
	if overcommit, _ := metrics["overcommit_detected"].(bool); overcommit {
		t.Fatalf("demo reported overcommit_detected=true")
	}
}

func TestCLI_SimulateValidatePack_Examples(t *testing.T) {
	invPath := filepath.Join("..", "..", "examples", "inventory.json")
	tracePath := filepath.Join("..", "..", "examples", "trace.json")
	reqPath := filepath.Join("..", "..", "examples", "request.json")

	// Validate both files.
	var out, errBuf bytes.Buffer
	code := run([]string{"validate", "--inventory", invPath, "--trace", tracePath}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("validate exit = %d, stderr = %s", code, errBuf.String())
	}
	rep := decodeSingleReport(t, out.Bytes())
	if rep.Status != fabrica.ReportStatusOK {
		t.Fatalf("validate status = %q, want ok", rep.Status)
	}

	// Simulate examples trace (has expected contention denial & conflict -> attention, exit 0 without --strict).
	out.Reset()
	errBuf.Reset()
	code = run([]string{"simulate", "--inventory", invPath, "--trace", tracePath}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("simulate exit = %d, stderr = %s", code, errBuf.String())
	}
	rep = decodeSingleReport(t, out.Bytes())
	if rep.Status != fabrica.ReportStatusAttention {
		t.Fatalf("simulate status = %q, want attention", rep.Status)
	}

	// Simulate with --strict must exit 1 on contention/conflict.
	out.Reset()
	errBuf.Reset()
	code = run([]string{"simulate", "--inventory", invPath, "--trace", tracePath, "--strict"}, &out, &errBuf)
	if code != 1 {
		t.Fatalf("simulate --strict exit = %d, want 1", code)
	}
	rep = decodeSingleReport(t, out.Bytes())
	if rep.Status != fabrica.ReportStatusAttention {
		t.Fatalf("simulate --strict status = %q, want attention", rep.Status)
	}

	// Pack single request.
	out.Reset()
	errBuf.Reset()
	code = run([]string{"pack", "--inventory", invPath, "--request", reqPath}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("pack exit = %d, stderr = %s", code, errBuf.String())
	}
	rep = decodeSingleReport(t, out.Bytes())
	if rep.Status != fabrica.ReportStatusOK {
		t.Fatalf("pack status = %q, want ok", rep.Status)
	}
}

func TestCLI_FailureExits(t *testing.T) {
	tmp := t.TempDir()
	badInv := filepath.Join(tmp, "bad-inv.json")
	if err := os.WriteFile(badInv, []byte(`{"machines":[]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	goodInv := filepath.Join(tmp, "good-inv.json")
	if err := os.WriteFile(goodInv, []byte(`{"machines":[{"id":"m1","cpu_milli":1000,"memory_mib":1024}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	tooBigReq := filepath.Join(tmp, "too-big.json")
	if err := os.WriteFile(tooBigReq, []byte(`{"request_id":"r1","owner":"alice","cpu_milli":9000,"duration_seconds":10}`), 0o600); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name       string
		args       []string
		wantCode   int
		wantStatus fabrica.ReportStatus // empty when usage error emits no JSON
	}{
		{name: "no args", args: nil, wantCode: 2},
		{name: "unknown subcommand", args: []string{"launch"}, wantCode: 2},
		{name: "demo extra arg", args: []string{"demo", "extra"}, wantCode: 2},
		{name: "simulate missing flags", args: []string{"simulate"}, wantCode: 2},
		{name: "simulate invalid packing", args: []string{"simulate", "--inventory", goodInv, "--trace", goodInv, "--packing", "chaos"}, wantCode: 2},
		{name: "validate invalid inventory", args: []string{"validate", "--inventory", badInv}, wantCode: 1, wantStatus: fabrica.ReportStatusError},
		{name: "validate missing file", args: []string{"validate", "--inventory", filepath.Join(tmp, "missing.json")}, wantCode: 1, wantStatus: fabrica.ReportStatusError},
		{name: "pack unschedulable", args: []string{"pack", "--inventory", goodInv, "--request", tooBigReq}, wantCode: 1, wantStatus: fabrica.ReportStatusAttention},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var out, errBuf bytes.Buffer
			code := run(tc.args, &out, &errBuf)
			if code != tc.wantCode {
				t.Fatalf("run(%v) exit = %d, want %d (stdout=%s stderr=%s)", tc.args, code, tc.wantCode, out.String(), errBuf.String())
			}
			if tc.wantStatus != "" {
				rep := decodeSingleReport(t, out.Bytes())
				if rep.Status != tc.wantStatus {
					t.Fatalf("status = %q, want %q", rep.Status, tc.wantStatus)
				}
			}
		})
	}
}
