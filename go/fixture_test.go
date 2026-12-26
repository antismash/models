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
	Key       string            `json:"key"`       // only if it differs between cases
	Direction string            `json:"direction"` // encode, decode or both
	Error     bool              `json:"error"`
	Object    T                 `json:"object"`
	Hash      map[string]string `json:"hash"`
}

func (tc fixtureCase[T]) encode() bool {
	return tc.Direction == "encode" || tc.Direction == "both"
}

func (tc fixtureCase[T]) decode() bool {
	return tc.Direction == "decode" || tc.Direction == "both"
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
	for _, tc := range fix.Cases {
		if !tc.encode() && !tc.decode() {
			t.Fatalf("%s: case %q has unknown direction %q", name, tc.Name, tc.Direction)
		}
	}
	return fix
}
