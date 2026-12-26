package asmodels

import (
	"encoding/json"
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

// hashReader reads several fields and remembers the first error.
type hashReader struct {
	hash map[string]string
	err  error
}

func (r *hashReader) fail(err error) {
	if r.err == nil {
		r.err = err
	}
}

func (r *hashReader) time(field string) time.Time {
	t, err := parseTime(r.hash, field)
	if err != nil {
		r.fail(err)
	}
	return t
}

// list reads a missing field as an empty list.
func (r *hashReader) list(field string) []string {
	list := []string{}
	if value, ok := r.hash[field]; ok {
		if err := json.Unmarshal([]byte(value), &list); err != nil {
			r.fail(fmt.Errorf("field %s: %w", field, err))
		}
	}
	return list
}

// lookup reads a field that may be stored under a former name.
func (r *hashReader) lookup(field string, formerNames ...string) (string, bool) {
	if value, ok := r.hash[field]; ok {
		return value, true
	}
	for _, name := range formerNames {
		if value, ok := r.hash[name]; ok {
			return value, true
		}
	}
	return "", false
}

// string reads a missing field as "".
func (r *hashReader) string(field string, formerNames ...string) string {
	value, _ := r.lookup(field, formerNames...)
	return value
}

// The opt methods read a missing field as nil.

func (r *hashReader) optString(field string, formerNames ...string) *string {
	value, ok := r.lookup(field, formerNames...)
	if !ok {
		return nil
	}
	return &value
}

func (r *hashReader) optBool(field string, formerNames ...string) *bool {
	value, ok := r.lookup(field, formerNames...)
	if !ok {
		return nil
	}
	return new(value != "False")
}

func (r *hashReader) optInt(field string, formerNames ...string) *int {
	value, ok := r.lookup(field, formerNames...)
	if !ok {
		return nil
	}
	n, err := strconv.Atoi(value)
	if err != nil {
		r.fail(fmt.Errorf("field %s: %w", field, err))
	}
	return &n
}

func (r *hashReader) optFloat(field string, formerNames ...string) *float64 {
	value, ok := r.lookup(field, formerNames...)
	if !ok {
		return nil
	}
	f, err := strconv.ParseFloat(value, 64)
	if err != nil {
		r.fail(fmt.Errorf("field %s: %w", field, err))
	}
	return &f
}

func formatFloat(f float64) string {
	return strconv.FormatFloat(f, 'f', -1, 64)
}

// formatList writes a list as JSON. A nil list is written as [], because
// Python would read null as None.
func formatList(list []string) string {
	if list == nil {
		list = []string{}
	}
	data, err := json.Marshal(list)
	if err != nil {
		panic(err) // can't happen for strings
	}
	return string(data)
}

// hashWriter collects the fields to store, and those to delete because they
// are not set.
type hashWriter struct {
	hash  map[string]string
	unset []string
}

// string treats "" as not set.
func (w *hashWriter) string(field, value string) {
	if value == "" {
		w.unset = append(w.unset, field)
		return
	}
	w.hash[field] = value
}

// time treats the zero time as not set.
func (w *hashWriter) time(field string, value time.Time) {
	if value.IsZero() {
		w.unset = append(w.unset, field)
		return
	}
	w.hash[field] = formatTime(value)
}

// writeOpt treats nil as not set.
func writeOpt[T any](w *hashWriter, field string, value *T, format func(T) string) {
	if value == nil {
		w.unset = append(w.unset, field)
		return
	}
	w.hash[field] = format(*value)
}

func formatString(s string) string { return s }
