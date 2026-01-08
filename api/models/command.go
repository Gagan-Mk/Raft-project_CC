package models

import (
	"encoding/json"
)

// CommandType represents the type of command to be executed
type CommandType string

const (
	AddPrinter     CommandType = "AddPrinter"
	AddFilament    CommandType = "AddFilament"
	AddPrintJob    CommandType = "AddPrintJob"
	UpdatePrintJob CommandType = "UpdatePrintJob"
)

// Command represents a command to be executed by the Raft FSM
type Command struct {
	Type      CommandType  `json:"type"`
	Printer   *Printer    `json:"printer,omitempty"`
	Filament  *Filament   `json:"filament,omitempty"`
	PrintJob  *PrintJob   `json:"print_job,omitempty"`
	JobID     string      `json:"job_id,omitempty"`
	NewStatus string      `json:"new_status,omitempty"`
}

// Marshal converts a Command to JSON bytes
func (c *Command) Marshal() ([]byte, error) {
	return json.Marshal(c)
}

// Unmarshal converts JSON bytes to a Command
func (c *Command) Unmarshal(data []byte) error {
	return json.Unmarshal(data, c)
} 