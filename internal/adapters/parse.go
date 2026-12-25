// Package adapters normalizes supported CD log formats without selecting failures.
package adapters

import (
	"encoding/json"
	"regexp"
	"strconv"
	"strings"
)

type Frame struct {
	Message, Level, TargetAlias, TargetEndpoint, Application, ExecutionID string
	Continuation                                                          bool
}

var fields = regexp.MustCompile(`([A-Za-z][A-Za-z0-9_.-]*)=("(?:[^"\\]|\\.)*"|[^\s]+)`)
var level = regexp.MustCompile(`(?i)(?:^|\s)(TRACE|DEBUG|INFO|WARN|WARNING|ERROR|FATAL|PANIC)(?:\s|:|$)`)
var accountText = regexp.MustCompile(`(?i)\bfor account ([A-Za-z0-9_.-]+):`)
var java = regexp.MustCompile(`^(?:[a-zA-Z_$][\w$]*\.)+[\w$]*(?:Exception|Error)(?::|$)`)

// Parse supports JSON and logfmt for both platforms, plus timestamp/level Java
// text and stack traces. Format support is symmetric; platform-specific defaults
// (component names) are assigned by the pipeline, not hardcoded error patterns.
func Parse(platform, message string) Frame {
	f := Frame{Message: message}
	values := map[string]string{}
	var obj map[string]json.RawMessage
	if json.Unmarshal([]byte(message), &obj) == nil && obj != nil {
		for k, v := range obj {
			var s string
			if json.Unmarshal(v, &s) == nil {
				values[strings.ToLower(k)] = s
			}
		}
		if msg := first(values, "msg", "message"); msg != "" {
			f.Message = msg
		}
		for _, key := range []string{"error", "exception", "stack_trace", "stacktrace"} {
			if v := values[key]; v != "" && v != f.Message {
				f.Message += "\n" + v
			}
		}
	} else {
		for _, m := range fields.FindAllStringSubmatch(message, -1) {
			v := m[2]
			if strings.HasPrefix(v, `"`) {
				if decoded, err := strconv.Unquote(v); err == nil {
					v = decoded
				}
			}
			values[strings.ToLower(m[1])] = v
		}
		if msg := first(values, "msg", "message"); msg != "" {
			f.Message = msg
			if e := values["error"]; e != "" {
				f.Message += "\n" + e
			}
		}
		trimmed := strings.TrimSpace(message)
		f.Continuation = strings.HasPrefix(message, " ") || strings.HasPrefix(message, "\t") || strings.HasPrefix(trimmed, "Caused by:") || strings.HasPrefix(trimmed, "Suppressed:") || strings.HasPrefix(trimmed, "... ") || strings.HasPrefix(trimmed, "goroutine ") || java.MatchString(trimmed)
	}
	f.Level = strings.ToLower(first(values, "level", "severity"))
	if f.Level == "" && !f.Continuation {
		if m := level.FindStringSubmatch(message); len(m) > 1 {
			f.Level = strings.ToLower(m[1])
			f.Continuation = false
		}
	}
	if len(obj) > 0 || values["level"] != "" {
		f.Continuation = false
	}
	f.TargetAlias = first(values, "account", "accountname", "cluster", "clusterid", "cluster_id", "destination.name")
	if f.TargetAlias == "" && platform == "spinnaker" {
		if m := accountText.FindStringSubmatch(message); len(m) > 1 {
			f.TargetAlias = m[1]
		}
	}
	f.TargetEndpoint = first(values, "server", "destination.server", "destinationserver", "endpoint", "url")
	f.Application = first(values, "application", "app")
	f.ExecutionID = first(values, "executionid", "execution_id", "execution")
	return f
}
func first(m map[string]string, keys ...string) string {
	for _, k := range keys {
		if v := m[k]; v != "" {
			return v
		}
	}
	return ""
}
