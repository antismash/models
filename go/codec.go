package asmodels

import (
	"fmt"
	"strconv"
	"time"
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

// formatTime writes times in UTC with microseconds, like the Python models.
func formatTime(t time.Time) string {
	return t.UTC().Format("2006-01-02 15:04:05.000000")
}

// parseTime reads times with or without fractional seconds, always as UTC.
// A missing field is the zero time.
func parseTime(hash map[string]string, field string) (time.Time, error) {
	value, ok := hash[field]
	if !ok {
		return time.Time{}, nil
	}
	// time.Parse accepts fractional seconds even though the layout has none.
	t, err := time.Parse("2006-01-02 15:04:05", value)
	if err != nil {
		return time.Time{}, fmt.Errorf("field %s: %w", field, err)
	}
	return t, nil
}
