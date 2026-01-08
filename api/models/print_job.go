package models

import "fmt"

// PrintJob represents a 3D printing job
type PrintJob struct {
	ID               string `json:"id"`
	PrinterID        string `json:"printer_id"`
	FilamentID       string `json:"filament_id"`
	FilePath         string `json:"filepath"`
	PrintWeightInGrams int  `json:"print_weight_in_grams"`
	Status           string `json:"status"` // Queued, Running, Cancelled, Done
}

// ValidateStatusChange checks if a status transition is valid
func ValidateStatusChange(currentStatus, newStatus string) error {
	// Define valid transitions
	validTransitions := map[string]map[string]bool{
		"Queued": {
			"Running":   true,
			"Cancelled": true,
		},
		"Running": {
			"Done":      true,
			"Cancelled": true,
		},
	}

	// Check if the transition is valid
	if transitions, ok := validTransitions[currentStatus]; ok {
		if transitions[newStatus] {
			return nil
		}
	}

	return fmt.Errorf("invalid status transition from %s to %s", currentStatus, newStatus)
}

// ValidateStatus checks if a status is valid
func ValidateStatus(status string) bool {
	validStatuses := map[string]bool{
		"Queued":    true,
		"Running":   true,
		"Cancelled": true,
		"Done":      true,
	}
	return validStatuses[status]
} 