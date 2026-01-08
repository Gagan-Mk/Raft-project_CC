// api/models/filament.go
package models

// Filament represents a 3D printing filament
type Filament struct {
	ID                    string `json:"id"`
	Type                  string `json:"type"`     // PLA, PETG, ABS, TPU
	Color                 string `json:"color"`
	TotalWeightInGrams   int    `json:"total_weight_in_grams"`
	RemainingWeightInGrams int  `json:"remaining_weight_in_grams"`
}

// ValidateFilamentType checks if the filament type is valid
func ValidateFilamentType(filamentType string) bool {
	validTypes := map[string]bool{
		"PLA":  true,
		"PETG": true,
		"ABS":  true,
		"TPU":  true,
	}
	return validTypes[filamentType]
}
