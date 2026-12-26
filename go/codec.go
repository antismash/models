package asmodels

import (
	"fmt"
	"strconv"
)

// formatBool writes booleans the way Python's str() does.
func formatBool(b bool) string {
	if b {
		return "True"
	}
	return "False"
}

// parseBool treats every value except "False" as true, like the Python models.
// A missing field is false.
func parseBool(hash map[string]string, field string) bool {
	value, ok := hash[field]
	return ok && value != "False"
}

// parseInt reads a missing field as 0.
func parseInt(hash map[string]string, field string) (int, error) {
	value, ok := hash[field]
	if !ok {
		return 0, nil
	}
	n, err := strconv.Atoi(value)
	if err != nil {
		return 0, fmt.Errorf("field %s: %w", field, err)
	}
	return n, nil
}
