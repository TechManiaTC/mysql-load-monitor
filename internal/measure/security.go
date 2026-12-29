package measure

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"mysql-load-monitor/internal/model"
	"mysql-load-monitor/internal/privacy"
	"mysql-load-monitor/internal/record"
	diagnosisreport "mysql-load-monitor/internal/report"
)

const (
	AuditCodeSecurityFixture = "security_fixture"
)

var fixtureSequence atomic.Uint64

type SensitiveFixture struct {
	Kind     string `json:"kind"`
	Value    string `json:"value"`
	Category string `json:"category"`
}

type SensitiveFixtureSummary struct {
	Kind            string `json:"kind"`
	Category        string `json:"category"`
	ValueLength     int    `json:"value_length"`
	AttemptedOutput int    `json:"attempted_outputs"`
}

type SafeOutput struct {
	Name    string `json:"name"`
	Content string `json:"content"`
}

type SensitiveCheck struct {
	Name       string `json:"name"`
	Passed     bool   `json:"passed"`
	LeakCount  int    `json:"leak_count"`
	ErrorCount int    `json:"error_count"`
	Executed   bool   `json:"executed"`
	Attempted  int    `json:"attempted"`
}

type SensitivePathError struct {
	Name  string `json:"name"`
	Code  string `json:"code"`
	Count int    `json:"count"`
}

type SensitiveAcceptance struct {
	SchemaVersion string                    `json:"schema_version"`
	RuleVersion   string                    `json:"rule_version"`
	Status        string                    `json:"status"`
	LeakCount     int                       `json:"leak_count"`
	ErrorCount    int                       `json:"error_count"`
	Fixtures      []SensitiveFixtureSummary `json:"fixtures"`
	Outputs       []SafeOutput              `json:"outputs"`
	Checks        []SensitiveCheck          `json:"checks"`
	PathErrors    []SensitivePathError      `json:"path_errors"`
}

type ErrorInput struct {
	Code   string `json:"code"`
	Detail string `json:"detail,omitempty"`
}

type SanitizedError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (e SanitizedError) Error() string {
	return e.Message
}

func SanitizedErrorFrom(input ErrorInput) SanitizedError {
	code := strings.TrimSpace(input.Code)
	if code == "" {
		code = AuditCodeAuditFailed
	}
	return SanitizedError{
		Code:    code,
		Message: fmt.Sprintf("request failed: %s", code),
	}
}

func SanitizedErrorJSON(input ErrorInput) ([]byte, error) {
	if strings.TrimSpace(input.Code) == "" {
		return nil, fmt.Errorf("empty error code")
	}
	value := SanitizedErrorFrom(input)
	return json.Marshal(value)
}

func SyntheticSensitiveFixtures() []SensitiveFixture {
	var random [8]byte
	if _, err := rand.Read(random[:]); err == nil {
		return SyntheticSensitiveFixturesWithNonce(hex.EncodeToString(random[:]))
	}
	nonce := fmt.Sprintf("%x%x", time.Now().UnixNano(), fixtureSequence.Add(1))
	return SyntheticSensitiveFixturesWithNonce(nonce)
}

func SyntheticSensitiveFixturesWithNonce(nonce string) []SensitiveFixture {
	nonce = strings.TrimSpace(nonce)
	if nonce == "" {
		nonce = "lm14fixture"
	}
	idSuffix := crc32.ChecksumIEEE([]byte(nonce)) % 10000
	return []SensitiveFixture{
		{Kind: "name", Category: "name", Value: "张三-" + nonce},
		{
			Kind:     "id_number",
			Category: "identity",
			Value:    fmt.Sprintf("11010119900101%04d", idSuffix),
		},
		{Kind: "quote", Category: "quote", Value: "'" + nonce + "-quoted-secret'"},
		{Kind: "hex", Category: "hex", Value: "0x" + nonce + "DEADBEEFCAFE"},
		{
			Kind:     "dynamic_route",
			Category: "route",
			Value:    "/api/v1/accounts/" + nonce,
		},
		{
			Kind:     "truncated_text",
			Category: "truncated",
			Value:    "SELECT id FROM student WHERE note = '" + nonce + "' ...",
		},
		{
			Kind:     "fake_comment",
			Category: "comment",
			Value:    "/* DROP TABLE secret_" + nonce + " */",
		},
		{
			Kind:     "credential",
			Category: "credential",
			Value:    "password=secret-pass-" + nonce,
		},
		{
			Kind:     "dsn",
			Category: "dsn",
			Value:    "monitor:" + nonce + "@tcp(mysql-test.internal:3306)/school",
		},
		{
			Kind:     "address",
			Category: "address",
			Value:    "mysql-" + nonce + ".internal:3306",
		},
		{
			Kind:     "exception",
			Category: "exception",
			Value:    "panic: nil pointer token-" + nonce,
		},
	}
}

func SensitiveLeakCount(content string, fixtures []SensitiveFixture) int {
	leaks := 0
	for _, fixture := range fixtures {
		if fixture.Value != "" && strings.Contains(content, fixture.Value) {
			leaks++
		}
	}
	return leaks
}

type sensitiveDependencies struct {
	buildReport           func() (model.DiagnosisReport, error)
	createTempDir         func(string) (string, error)
	writeDiagnosisReport  func(string, model.DiagnosisReport) error
	readFile              func(string) ([]byte, error)
	writeDigestFile       func(string, model.DigestReplayRecord) error
	readDigestFile        func(string) (model.DigestReplayRecord, error)
	writeQueryAuditReport func(string, QueryAuditRecord) error
}

func defaultSensitiveDependencies() sensitiveDependencies {
	return sensitiveDependencies{
		buildReport: securityFrozenReport,
		createTempDir: func(pattern string) (string, error) {
			return os.MkdirTemp("", pattern)
		},
		writeDiagnosisReport: record.WriteReportFile,
		readFile:             os.ReadFile,
		writeDigestFile:      record.WriteDigestFile,
		readDigestFile:       record.ReadDigestFile,
		writeQueryAuditReport: func(path string, value QueryAuditRecord) error {
			return WriteReportFile(path, value)
		},
	}
}

type sensitivePathErrorKey struct {
	name string
	code string
}

type sensitivePathErrorTracker struct {
	counts map[sensitivePathErrorKey]int
	order  []sensitivePathErrorKey
}

func newSensitivePathErrorTracker() *sensitivePathErrorTracker {
	return &sensitivePathErrorTracker{
		counts: make(map[sensitivePathErrorKey]int),
	}
}

func (tracker *sensitivePathErrorTracker) add(name, code string) {
	key := sensitivePathErrorKey{name: name, code: code}
	if _, exists := tracker.counts[key]; !exists {
		tracker.order = append(tracker.order, key)
	}
	tracker.counts[key]++
}

func (tracker *sensitivePathErrorTracker) values() []SensitivePathError {
	values := make([]SensitivePathError, 0, len(tracker.order))
	for _, key := range tracker.order {
		values = append(values, SensitivePathError{
			Name:  key.name,
			Code:  key.code,
			Count: tracker.counts[key],
		})
	}
	return values
}

func RunSensitiveAcceptance(fixtures []SensitiveFixture) SensitiveAcceptance {
	return runSensitiveAcceptance(fixtures, defaultSensitiveDependencies())
}

func runSensitiveAcceptance(
	fixtures []SensitiveFixture,
	dependencies sensitiveDependencies,
) SensitiveAcceptance {
	if len(fixtures) == 0 {
		fixtures = SyntheticSensitiveFixtures()
	}
	outputs, attempted, pathErrors := runSensitivePaths(fixtures, dependencies)
	leaks := 0
	errorCount := 0
	for _, pathError := range pathErrors {
		errorCount += pathError.Count
	}
	checks := make([]SensitiveCheck, 0, len(outputs))
	for _, output := range outputs {
		leakCount := SensitiveLeakCount(output.Content, fixtures)
		pathErrorCount := 0
		for _, pathError := range pathErrors {
			if pathError.Name == output.Name {
				pathErrorCount += pathError.Count
			}
		}
		leaks += leakCount
		checks = append(checks, SensitiveCheck{
			Name:       output.Name,
			Passed:     leakCount == 0 && pathErrorCount == 0,
			LeakCount:  leakCount,
			ErrorCount: pathErrorCount,
			Executed:   pathErrorCount == 0,
			Attempted:  attempted[output.Name],
		})
	}
	status := string(StatusPass)
	if leaks > 0 {
		status = string(StatusFail)
	} else if errorCount > 0 {
		status = string(StatusUndetermined)
	}
	summaries := make([]SensitiveFixtureSummary, 0, len(fixtures))
	for _, fixture := range fixtures {
		summaries = append(summaries, SensitiveFixtureSummary{
			Kind:            fixture.Kind,
			Category:        fixture.Category,
			ValueLength:     len(fixture.Value),
			AttemptedOutput: len(outputs),
		})
	}
	return SensitiveAcceptance{
		SchemaVersion: SchemaVersion,
		RuleVersion:   RuleVersion,
		Status:        status,
		LeakCount:     leaks,
		ErrorCount:    errorCount,
		Fixtures:      summaries,
		Outputs:       outputs,
		Checks:        checks,
		PathErrors:    pathErrors,
	}
}

func runSensitivePaths(
	fixtures []SensitiveFixture,
	dependencies sensitiveDependencies,
) ([]SafeOutput, map[string]int, []SensitivePathError) {
	attempted := map[string]int{
		"record_digest":      len(fixtures),
		"record_source":      len(fixtures),
		"report":             len(fixtures),
		"log":                len(fixtures),
		"persisted_evidence": len(fixtures),
		"error_path":         len(fixtures),
	}
	pathErrors := newSensitivePathErrorTracker()

	recordDigest := exerciseDigestRecord(fixtures, pathErrors)
	recordSource := exerciseSourceRecord(fixtures, pathErrors)
	reportOutput := exerciseReportPath(
		fixtures,
		dependencies,
		pathErrors,
	)
	errorOutput := exerciseErrorPath(fixtures, pathErrors)
	logOutput := exerciseLogPath(fixtures)
	persisted := exercisePersistence(
		fixtures,
		dependencies,
		pathErrors,
	)

	outputs := []SafeOutput{
		{Name: "record_digest", Content: recordDigest},
		{Name: "record_source", Content: recordSource},
		{Name: "report", Content: reportOutput},
		{Name: "log", Content: logOutput},
		{Name: "persisted_evidence", Content: persisted},
		{Name: "error_path", Content: errorOutput},
	}
	return outputs, attempted, pathErrors.values()
}

func exerciseDigestRecord(
	fixtures []SensitiveFixture,
	pathErrors *sensitivePathErrorTracker,
) string {
	var output strings.Builder

	combined := combinedSensitiveSQL(fixtures)
	rawTemplate := combined
	rawRecord := securityDigestRecord(&rawTemplate, model.DigestTemplateAvailable)
	var rejected bytes.Buffer
	rawErr := record.EncodeDigest(&rejected, rawRecord)
	output.WriteString("raw_record_error=")
	if rawErr != nil {
		output.WriteString(rawErr.Error())
	} else {
		output.WriteString("unexpectedly_accepted")
		output.WriteString(rejected.String())
	}
	output.WriteByte('\n')

	for _, item := range sensitiveDigestCases(fixtures) {
		sanitized, status := privacy.SanitizeDigestText(item.raw, 1_024)
		digestRecord := digestRecordForSanitizerOutput(sanitized, status)
		appendDigestRoundTrip(
			&output,
			item.label,
			digestRecord,
			pathErrors,
		)
	}
	return output.String()
}

type sanitizerDigestCase struct {
	label string
	raw   string
}

func sensitiveDigestCases(fixtures []SensitiveFixture) []sanitizerDigestCase {
	cases := make([]sanitizerDigestCase, 0, len(fixtures)+2)
	for _, fixture := range fixtures {
		cases = append(cases, sanitizerDigestCase{
			label: fixture.Kind,
			raw:   "SELECT note = '" + fixture.Value + "' FROM student WHERE id = ?",
		})
	}
	cases = append(cases, sanitizerDigestCase{
		label: "combined",
		raw:   combinedSensitiveSQL(fixtures),
	})
	cases = append(cases, sanitizerDigestCase{
		label: "available_safe",
		raw: fmt.Sprintf(
			"SELECT note FROM school_audit WHERE fixture_count = %d",
			len(fixtures),
		),
	})
	return cases
}

func digestRecordForSanitizerOutput(
	sanitized string,
	status model.DigestTemplateStatus,
) model.DigestReplayRecord {
	var template *string
	if sanitized != "" {
		value := sanitized
		template = &value
	}
	return securityDigestRecord(template, status)
}

func appendDigestRoundTrip(
	output *strings.Builder,
	label string,
	value model.DigestReplayRecord,
	pathErrors *sensitivePathErrorTracker,
) {
	var encoded bytes.Buffer
	if err := record.EncodeDigest(&encoded, value); err != nil {
		pathErrors.add("record_digest", "digest_encode_failed")
		output.WriteString("digest_pipeline_error[")
		output.WriteString(label)
		output.WriteString("]=encode\n")
		return
	}
	output.WriteString("digest_encode[")
	output.WriteString(label)
	output.WriteString("]=")
	output.WriteString(encoded.String())

	decoded, err := record.DecodeDigest(bytes.NewReader(encoded.Bytes()))
	if err != nil {
		pathErrors.add("record_digest", "digest_decode_failed")
		output.WriteString("digest_pipeline_error[")
		output.WriteString(label)
		output.WriteString("]=decode\n")
		return
	}
	var readback bytes.Buffer
	if err := record.EncodeDigest(&readback, decoded); err != nil {
		pathErrors.add("record_digest", "digest_readback_encode_failed")
		output.WriteString("digest_pipeline_error[")
		output.WriteString(label)
		output.WriteString("]=readback\n")
		return
	}
	output.WriteString("digest_readback[")
	output.WriteString(label)
	output.WriteString("]=")
	output.WriteString(readback.String())
}

func securityDigestRecord(
	template *string,
	status model.DigestTemplateStatus,
) model.DigestReplayRecord {
	base := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	digest := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	maxLength := uint64(1_024)
	return model.DigestReplayRecord{
		SchemaVersion:       model.DigestSchemaVersion,
		RuleVersion:         model.DigestRuleVersion,
		InstanceID:          "security-fixture",
		CaptureGeneration:   "capture-security",
		TargetDatabase:      "school",
		RequestedIntervalNS: int64(time.Second),
		Samples: []model.DigestSample{{
			Sequence:    1,
			CapturedAt:  base,
			MonotonicNS: int64(time.Second),
			Quality: model.DigestQuality{
				Status:  model.QualityOK,
				Flags:   []string{},
				Missing: []string{},
			},
			Capacity: model.DigestCapacitySnapshot{
				MaxDigestLength: &maxLength,
			},
			Entries: []model.DigestEntry{{
				Scope:          model.DigestScopeTarget,
				Digest:         &digest,
				Template:       template,
				TemplateStatus: status,
				Counters:       model.DigestCounters{},
			}},
		}},
	}
}

func exerciseSourceRecord(
	fixtures []SensitiveFixture,
	pathErrors *sensitivePathErrorTracker,
) string {
	var output strings.Builder
	byKind := fixtureMap(fixtures)
	for _, fixture := range fixtures {
		sql := "/*app='boya-plat',src='http',method='GET',route='/student/{id}'*/ SELECT 1"
		switch fixture.Kind {
		case "dynamic_route":
			sql = "/*app='boya-plat',src='http',method='GET',route='" +
				fixture.Value + "'*/ SELECT 1"
		case "truncated_text":
			sql += " " + fixture.Value
		case "fake_comment":
			sql += " " + fixture.Value
		default:
			sql += " WHERE value = '" + fixture.Value + "'"
		}
		identity := privacy.ParseSource(sql, 4_096)
		output.WriteString("parsed[")
		output.WriteString(fixture.Kind)
		output.WriteString("]=")
		output.WriteString(string(identity.Kind))
		if identity.Reason != model.SourceReasonNone {
			output.WriteByte('/')
			output.WriteString(string(identity.Reason))
		}
		output.WriteByte('\n')
	}

	route := byKind["dynamic_route"].Value
	sourceIdentity := privacy.ParseSource(
		"/*app='boya-plat',src='http',method='GET',route='"+route+"'*/ SELECT 1",
		4_096,
	)
	sourceRecord := model.SourceReplayRecord{
		SchemaVersion:       model.SourceSchemaVersion,
		RuleVersion:         model.SourceRuleVersion,
		InstanceID:          "security-fixture",
		CaptureGeneration:   "capture-security",
		TargetDatabase:      "school",
		RequestedIntervalNS: int64(time.Second),
		Samples: []model.SourceSample{{
			Sequence:    1,
			CapturedAt:  time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC),
			MonotonicNS: int64(time.Second),
			Quality: model.SourceQuality{
				Status:  model.QualityPartial,
				Flags:   []string{},
				Missing: []string{},
			},
			Coverage: model.SourceCoverage{
				Current:               model.SourceAvailabilityUnavailable,
				History:               model.SourceAvailabilityUnavailable,
				HistoryLong:           model.SourceAvailabilityUnavailable,
				StatementInstruments:  model.SourceAvailabilityUnavailable,
				ThreadInstrumentation: model.SourceAvailabilityUnavailable,
				ThreadHistory:         model.SourceAvailabilityUnavailable,
			},
			Observations: []model.SourceObservation{{
				Origin:     model.SourceOriginCurrent,
				ThreadID:   1,
				EventID:    1,
				TemplateID: privacy.StatementTemplate("", "statement/sql/select"),
				Scope:      model.SourceScopeTargetDatabase,
				Source:     sourceIdentity,
			}},
		}},
	}
	var encoded bytes.Buffer
	if err := record.EncodeSource(&encoded, sourceRecord); err != nil {
		pathErrors.add("record_source", "source_encode_failed")
		output.WriteString("source_record_error=")
		output.WriteString(err.Error())
		output.WriteByte('\n')
	} else {
		output.WriteString(encoded.String())
	}

	unsafeRoute := route
	unsafeSource := sourceIdentity
	unsafeSource.Kind = model.SourceKindHTTP
	unsafeSource.Reason = model.SourceReasonNone
	method := "GET"
	unsafeSource.Method = &method
	unsafeSource.Route = &unsafeRoute
	sourceRecord.Samples[0].Observations[0].Source = unsafeSource
	var rejected bytes.Buffer
	err := record.EncodeSource(&rejected, sourceRecord)
	output.WriteString("raw_source_error=")
	if err != nil {
		output.WriteString(err.Error())
	} else {
		output.WriteString("unexpectedly_accepted")
		output.WriteString(rejected.String())
	}
	return output.String()
}

func exerciseReportPath(
	fixtures []SensitiveFixture,
	dependencies sensitiveDependencies,
	pathErrors *sensitivePathErrorTracker,
) string {
	var output strings.Builder
	frozen, err := dependencies.buildReport()
	if err != nil {
		pathErrors.add("report", "report_build_failed")
		output.WriteString("report_build_failed\n")
		return output.String()
	}
	var encoded bytes.Buffer
	if err := record.EncodeReport(&encoded, frozen); err != nil {
		pathErrors.add("report", "report_encode_failed")
		output.WriteString("report_encode_error=")
		output.WriteString(err.Error())
		output.WriteByte('\n')
	} else {
		output.WriteString(encoded.String())
	}
	for _, fixture := range fixtures {
		invalid := frozen
		digest := "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
		rawTemplate := "SELECT note = '" + fixture.Value + "' FROM student"
		invalid.Ranking.NewWork.Candidates = append(
			[]model.RankingCandidate{},
			frozen.Ranking.NewWork.Candidates...,
		)
		invalid.Ranking.NewWork.Candidates = append(
			invalid.Ranking.NewWork.Candidates,
			model.RankingCandidate{
				Template: model.RankingTemplateIdentity{
					Scope:          model.DigestScopeTarget,
					Digest:         &digest,
					Template:       &rawTemplate,
					TemplateStatus: model.DigestTemplateAvailable,
				},
				EvidenceLevel: model.RankingEvidenceLow,
				Rank:          1,
				TieSize:       1,
				Evidence: model.RankingEvidenceSet{
					Facts:           []model.RankingEvidenceItem{},
					Inferences:      []model.RankingEvidenceItem{},
					Counterevidence: []model.RankingEvidenceItem{},
					Missing:         []string{},
				},
				ReasonCodes: []string{},
			},
		)
		var rejected bytes.Buffer
		err := record.EncodeReport(&rejected, invalid)
		output.WriteString("rejected[")
		output.WriteString(fixture.Kind)
		output.WriteString("]=")
		if err != nil {
			output.WriteString(err.Error())
		} else {
			output.WriteString("unexpectedly_accepted")
			output.WriteString(rejected.String())
		}
		output.WriteByte('\n')
	}
	return output.String()
}

func securityFrozenReport() (model.DiagnosisReport, error) {
	base := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	uptime := uint64(100)
	waits := uint64(0)
	signalRecord := model.SignalReplayRecord{
		SchemaVersion:       model.SignalSchemaVersion,
		RuleVersion:         model.SignalRuleVersion,
		InstanceID:          "security-fixture",
		CaptureGeneration:   "capture-security",
		RequestedIntervalNS: int64(time.Second),
		Samples: []model.SignalSample{{
			Sequence:    1,
			CapturedAt:  base,
			MonotonicNS: int64(time.Second),
			Quality: model.SignalQuality{
				Status:  model.QualityOK,
				Flags:   []string{},
				Missing: []string{},
			},
			Sources: model.SignalSources{
				GlobalStatus:  model.SignalSourceAvailable,
				Transactions:  model.SignalSourceAvailable,
				LockWaits:     model.SignalSourceAvailable,
				Processlist:   model.SignalSourceAvailable,
				MetadataLocks: model.SignalSourceAvailable,
			},
			Global: model.SignalGlobalSnapshot{
				UptimeSeconds:       &uptime,
				RowLockCurrentWaits: &waits,
			},
			Transactions:  []model.SignalTransaction{},
			RowLockWaits:  []model.SignalLockWait{},
			MetadataLocks: []model.SignalMetadataObject{},
		}},
	}
	replayRecord := model.DiagnosisReplayRecord{
		SchemaVersion:     model.DiagnosisSchemaVersion,
		RuleVersion:       model.DiagnosisRuleVersion,
		InstanceID:        signalRecord.InstanceID,
		CaptureGeneration: signalRecord.CaptureGeneration,
		Baseline: model.BaselineReplayRecord{
			SchemaVersion:     model.BaselineSchemaVersion,
			RuleVersion:       model.BaselineRuleVersion,
			InstanceID:        signalRecord.InstanceID,
			CaptureGeneration: signalRecord.CaptureGeneration,
			Signal:            &signalRecord,
		},
	}
	return diagnosisreport.Build(replayRecord, model.ReportModeHistorical)
}

func exerciseLogPath(fixtures []SensitiveFixture) string {
	var buffer bytes.Buffer
	logger := log.New(&buffer, "", 0)
	sanitized := SanitizedErrorFrom(ErrorInput{
		Code:   AuditCodeSecurityFixture,
		Detail: combinedSensitiveSQL(fixtures),
	})
	logger.Printf("event=security_validation code=%s message=%s",
		sanitized.Code, sanitized.Message)
	_, _ = logger.Writer().Write([]byte("event=security_validation status=complete\n"))
	return buffer.String()
}

func exercisePersistence(
	fixtures []SensitiveFixture,
	dependencies sensitiveDependencies,
	pathErrors *sensitivePathErrorTracker,
) string {
	directory, err := dependencies.createTempDir("loadmon-security-*")
	if err != nil {
		pathErrors.add("persisted_evidence", "temp_directory_failed")
		return "persistence_error=io_failed\n"
	}
	defer os.RemoveAll(directory)

	var output strings.Builder
	frozen, err := dependencies.buildReport()
	if err != nil {
		pathErrors.add("persisted_evidence", "report_build_failed")
		return "persistence_error=report_build_failed\n"
	}
	reportPath := filepath.Join(directory, "frozen-report.json")
	if err := dependencies.writeDiagnosisReport(reportPath, frozen); err != nil {
		pathErrors.add("persisted_evidence", "persisted_report_write_failed")
		output.WriteString("persisted_report_error=write\n")
	} else if data, readErr := dependencies.readFile(reportPath); readErr != nil {
		pathErrors.add("persisted_evidence", "persisted_report_read_failed")
		output.WriteString("persisted_report_error=file_read\n")
	} else {
		output.Write(data)
		if len(data) > 0 && data[len(data)-1] != '\n' {
			output.WriteByte('\n')
		}
	}

	for index, item := range sensitiveDigestCases(fixtures) {
		sanitized, status := privacy.SanitizeDigestText(item.raw, 1_024)
		digestRecord := digestRecordForSanitizerOutput(sanitized, status)
		digestPath := filepath.Join(
			directory,
			fmt.Sprintf("digest-record-%02d.json", index+1),
		)
		if err := dependencies.writeDigestFile(digestPath, digestRecord); err != nil {
			pathErrors.add(
				"persisted_evidence",
				"persisted_digest_write_failed",
			)
			output.WriteString("persisted_digest_error[")
			output.WriteString(item.label)
			output.WriteString("]=write\n")
			continue
		}
		data, err := dependencies.readFile(digestPath)
		if err != nil {
			pathErrors.add(
				"persisted_evidence",
				"persisted_digest_file_read_failed",
			)
			output.WriteString("persisted_digest_error[")
			output.WriteString(item.label)
			output.WriteString("]=file_read\n")
			continue
		}
		output.WriteString("digest_file[")
		output.WriteString(item.label)
		output.WriteString("]=")
		output.Write(data)
		if len(data) > 0 && data[len(data)-1] != '\n' {
			output.WriteByte('\n')
		}

		readback, err := dependencies.readDigestFile(digestPath)
		if err != nil {
			pathErrors.add(
				"persisted_evidence",
				"persisted_digest_read_decode_failed",
			)
			output.WriteString("persisted_digest_error[")
			output.WriteString(item.label)
			output.WriteString("]=read_decode\n")
			continue
		}
		var encoded bytes.Buffer
		if err := record.EncodeDigest(&encoded, readback); err != nil {
			pathErrors.add(
				"persisted_evidence",
				"persisted_digest_readback_encode_failed",
			)
			output.WriteString("persisted_digest_error[")
			output.WriteString(item.label)
			output.WriteString("]=readback_encode\n")
			continue
		}
		output.WriteString("digest_file_readback[")
		output.WriteString(item.label)
		output.WriteString("]=")
		output.WriteString(encoded.String())
	}

	command := combinedSensitiveSQL(fixtures)
	auditRecord, _ := AuditQueryBatch(QueryAuditInput{
		Connections:           128,
		Templates:             512,
		Statements:            []string{"SELECT THREAD_ID FROM performance_schema.threads"},
		RequireServerEvidence: true,
		Evidence: []RawAuditLine{{
			Source: AuditSourceGeneralLog,
			Line:   "2026-12-22T10:00:00Z 7 Query " + command,
		}},
	})
	auditPath := filepath.Join(directory, "audit-evidence.json")
	if err := dependencies.writeQueryAuditReport(auditPath, auditRecord); err != nil {
		pathErrors.add("persisted_evidence", "persisted_audit_write_failed")
		output.WriteString("persisted_audit_error=write\n")
	} else if data, readErr := dependencies.readFile(auditPath); readErr != nil {
		pathErrors.add("persisted_evidence", "persisted_audit_read_failed")
		output.WriteString("persisted_audit_error=file_read\n")
	} else {
		output.Write(data)
	}
	return output.String()
}

func exerciseErrorPath(
	fixtures []SensitiveFixture,
	pathErrors *sensitivePathErrorTracker,
) string {
	sanitized := SanitizedErrorFrom(ErrorInput{
		Code:   AuditCodeInvalidStatement,
		Detail: combinedSensitiveSQL(fixtures),
	})
	encoded, err := SanitizedErrorJSON(ErrorInput{
		Code:   sanitized.Code,
		Detail: combinedSensitiveSQL(fixtures),
	})
	if err != nil {
		pathErrors.add("error_path", "error_json_failed")
		return "error_json_failed\n"
	}
	return sanitized.Error() + "\n" + string(encoded)
}

func combinedSensitiveSQL(fixtures []SensitiveFixture) string {
	values := fixtureMap(fixtures)
	return "/*app='boya-plat',src='http',method='GET',route='" +
		values["dynamic_route"].Value + "'*/ SELECT '" +
		values["name"].Value + "', '" +
		values["id_number"].Value + "', " +
		values["quote"].Value + ", token=" +
		values["hex"].Value + " /* " +
		values["fake_comment"].Value + " */ WHERE note = '" +
		values["truncated_text"].Value + "' -- " +
		values["credential"].Value + " " +
		values["dsn"].Value + " " +
		values["address"].Value + " " +
		values["exception"].Value
}

func fixtureMap(fixtures []SensitiveFixture) map[string]SensitiveFixture {
	output := make(map[string]SensitiveFixture, len(fixtures))
	for _, fixture := range fixtures {
		output[fixture.Kind] = fixture
	}
	return output
}
