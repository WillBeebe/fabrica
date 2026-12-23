package fabrica

import (
	"encoding/json"
	"io"

	"github.com/WillBeebe/fabrica/internal/fariarith"
)

const (
	// ReportSchema is the Legatus agent-report envelope schema identifier.
	ReportSchema = "agent-report/v1"
	// ProjectName is the canonical project identifier for fabrica reports.
	ProjectName = "fabrica"
)

// ReportStatus represents the allowed Legatus agent-report/v1 status values.
type ReportStatus string

const (
	ReportStatusOK        ReportStatus = "ok"
	ReportStatusAttention ReportStatus = "attention"
	ReportStatusError     ReportStatus = "error"
)

// Report is the single top-level JSON object emitted for Legatus integration.
type Report struct {
	Schema  string       `json:"schema"`
	Project string       `json:"project"`
	Status  ReportStatus `json:"status"`
	Summary string       `json:"summary"`
	Result  any          `json:"result"`
}

// NewReport constructs an agent-report/v1 envelope for fabrica.
func NewReport(status ReportStatus, summary string, result any) Report {
	if result == nil {
		result = map[string]any{}
	}
	env, err := fariarith.TryNewReportEnvelope(string(status), summary)
	if err != nil {
		return Report{Schema: ReportSchema, Project: ProjectName, Status: status, Summary: summary, Result: result}
	}
	return Report{
		Schema:  env.Schema,
		Project: env.Project,
		Status:  ReportStatus(env.Status),
		Summary: env.Summary,
		Result:  result,
	}
}

// WriteReport encodes r as a single formatted JSON object to w.
func WriteReport(w io.Writer, r Report) error {
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	return enc.Encode(r)
}
