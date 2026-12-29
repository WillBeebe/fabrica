// Command fabrica-site validates agent-report/v1 JSON outputs in CI without Python.
// The website it used to check and build now lives in WillBeebe/catena-docs,
// under sites/fabrica.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/WillBeebe/fabrica/internal/sitepolicy"
)

func decodeStrictValue(dec *json.Decoder) (any, error) {
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	switch d := tok.(type) {
	case json.Delim:
		switch d {
		case '{':
			obj := make(map[string]any)
			for dec.More() {
				kTok, err := dec.Token()
				if err != nil {
					return nil, err
				}
				key, ok := kTok.(string)
				if !ok {
					return nil, errors.New("expected JSON string key")
				}
				if _, dup := obj[key]; dup {
					return nil, fmt.Errorf("duplicate JSON key: %q", key)
				}
				val, err := decodeStrictValue(dec)
				if err != nil {
					return nil, err
				}
				obj[key] = val
			}
			endTok, err := dec.Token()
			if err != nil || endTok != json.Delim('}') {
				return nil, errors.New("unterminated JSON object")
			}
			return obj, nil
		case '[':
			arr := make([]any, 0)
			for dec.More() {
				val, err := decodeStrictValue(dec)
				if err != nil {
					return nil, err
				}
				arr = append(arr, val)
			}
			endTok, err := dec.Token()
			if err != nil || endTok != json.Delim(']') {
				return nil, errors.New("unterminated JSON array")
			}
			return arr, nil
		default:
			return nil, fmt.Errorf("unexpected JSON delimiter %q", d)
		}
	default:
		return tok, nil
	}
}

func decodeStrictObject(raw []byte) (map[string]any, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, errors.New("empty JSON input")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	val, err := decodeStrictValue(dec)
	if err != nil {
		return nil, err
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, errors.New("trailing JSON data")
	}
	obj, ok := val.(map[string]any)
	if !ok {
		return nil, errors.New("top-level JSON must be an object")
	}
	return obj, nil
}

func validateReport(path, expectedProject string, stdout io.Writer) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	doc, err := decodeStrictObject(raw)
	if err != nil {
		return fmt.Errorf("%s: stdout is not one valid JSON object: %w", expectedProject, err)
	}
	schema, _ := doc["schema"].(string)
	project, _ := doc["project"].(string)
	status, _ := doc["status"].(string)
	summary, hasSummary := doc["summary"].(string)
	result, hasResult := doc["result"].(map[string]any)

	statusOK := status == "ok" || status == "attention" || status == "error"
	verdict, err := sitepolicy.CheckReport(
		schema == "agent-report/v1",
		project == expectedProject,
		statusOK,
		hasSummary && strings.TrimSpace(summary) != "",
		hasResult,
	)
	if err != nil {
		return err
	}
	switch verdict {
	case sitepolicy.ReportVerdictValid:
		fmt.Fprintf(stdout, "%s: valid agent-report/v1 (status=%s, keys=%d)\n", expectedProject, status, len(result))
		return nil
	case sitepolicy.ReportVerdictBadSchema:
		return fmt.Errorf("%s: invalid agent-report/v1: schema=%q", expectedProject, schema)
	case sitepolicy.ReportVerdictBadProject:
		return fmt.Errorf("%s: invalid agent-report/v1: project=%q (expected %q)", expectedProject, project, expectedProject)
	case sitepolicy.ReportVerdictBadStatus:
		return fmt.Errorf("%s: invalid agent-report/v1: status=%q", expectedProject, status)
	case sitepolicy.ReportVerdictEmptySummary:
		return fmt.Errorf("%s: invalid agent-report/v1: summary must be non-empty string", expectedProject)
	case sitepolicy.ReportVerdictMissingResult:
		return fmt.Errorf("%s: invalid agent-report/v1: result must be JSON object", expectedProject)
	default:
		return fmt.Errorf("%s: invalid agent-report/v1", expectedProject)
	}
}

func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("fabrica-site", flag.ContinueOnError)
	fs.SetOutput(stderr)
	reportPath := fs.String("validate-report", "", "path to the agent-report/v1 JSON file to validate")
	project := fs.String("project", "fabrica", "expected project field for --validate-report")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 {
		fmt.Fprintln(stderr, "error: unexpected positional arguments")
		return 2
	}
	if *reportPath == "" {
		fmt.Fprintln(stderr, "error: --validate-report is required")
		return 2
	}
	if err := validateReport(*reportPath, *project, stdout); err != nil {
		fmt.Fprintf(stderr, "error: %v\n", err)
		return 1
	}
	return 0
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}
