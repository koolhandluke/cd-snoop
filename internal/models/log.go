// Package models defines platform-independent input and event contracts.
package models

import "time"

// LogRecord is raw, sensitive input for a future parser. Never log Message directly.
type LogRecord struct {
	Source, Parser, Cluster, Namespace, Pod, PodUID, Node, Container string
	StreamID                                                         string
	Timestamp                                                        time.Time
	Message                                                          string
}

type DiagnosticEvent struct {
	ID              string    `json:"id"`
	Timestamp       time.Time `json:"timestamp"`
	Source          string    `json:"source"`
	Component       string    `json:"component"`
	SourceCluster   string    `json:"sourceCluster"`
	SourceNamespace string    `json:"sourceNamespace"`
	SourcePodUID    string    `json:"sourcePodUID"`
	SourceContainer string    `json:"sourceContainer"`
	SourcePod       string    `json:"sourcePod"`
	SourceNode      string    `json:"sourceNode"`
	TargetCluster   string    `json:"targetCluster"`
	TargetEndpoint  string    `json:"targetEndpoint"`
	ConnectionMode  string    `json:"connectionMode"`
	Application     string    `json:"application,omitempty"`
	ExecutionID     string    `json:"executionID,omitempty"`
	Category        string    `json:"category"`
	Error           string    `json:"error"`
	Workflow        string    `json:"workflow"`
}

// ParsedEvent is a rule-matched observation. Updates retain the same ID so the
// incident layer can enrich evidence without starting a second investigation.
type ParsedEvent struct {
	DiagnosticEvent
	Rule        string `json:"rule"`
	Level       string `json:"level,omitempty"`
	TargetAlias string `json:"targetAlias,omitempty"`
	Lines       int    `json:"lines"`
	Truncated   bool   `json:"truncated"`
	Final       bool   `json:"final"`
	Update      bool   `json:"update"`
}
