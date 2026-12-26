package asmodels_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

// fixture is a file in testdata/, shared with the Python tests.
type fixture[T any] struct {
	Key        string           `json:"key"`
	TTLSeconds int              `json:"ttl_seconds"`
	Cases      []fixtureCase[T] `json:"cases"`
}

type fixtureCase[T any] struct {
	Name      string            `json:"name"`
	Direction string            `json:"direction"` // encode, decode or both
	Error     bool              `json:"error"`
	Object    T                 `json:"object"`
	Hash      map[string]string `json:"hash"`
}

func loadFixture[T any](t *testing.T, name string) fixture[T] {
	t.Helper()
	f, err := os.Open(filepath.Join("..", "testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	var fix fixture[T]
	dec := json.NewDecoder(f)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&fix); err != nil {
		t.Fatal(err)
	}
	return fix
}
