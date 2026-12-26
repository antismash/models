package asmodels_test

import (
	"encoding/json"
	"maps"
	"os"
	"testing"

	"go.kblin.dev/asmodels"
)

type controlFixture struct {
	Key        string `json:"key"`
	TTLSeconds int    `json:"ttl_seconds"`
	Cases      []struct {
		Name      string            `json:"name"`
		Direction string            `json:"direction"`
		Error     bool              `json:"error"`
		Object    asmodels.Control  `json:"object"`
		Hash      map[string]string `json:"hash"`
	} `json:"cases"`
}

func loadControlFixture(t *testing.T) controlFixture {
	t.Helper()
	f, err := os.Open("../testdata/control.json")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	var fixture controlFixture
	dec := json.NewDecoder(f)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&fixture); err != nil {
		t.Fatal(err)
	}
	return fixture
}

func TestControlFixture(t *testing.T) {
	fixture := loadControlFixture(t)
	if got := int(asmodels.ControlTimeout.Seconds()); got != fixture.TTLSeconds {
		t.Errorf("ControlTimeout = %ds, want %ds", got, fixture.TTLSeconds)
	}

	for _, tc := range fixture.Cases {
		t.Run(tc.Name, func(t *testing.T) {
			var got asmodels.Control
			err := got.UnmarshalHash(tc.Hash)
			if tc.Error {
				if err == nil {
					t.Fatalf("UnmarshalHash() = %+v, want an error", got)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}

			want := tc.Object
			if got != want {
				t.Errorf("UnmarshalHash() = %+v, want %+v", got, want)
			}
			if key := want.Key(); key != fixture.Key {
				t.Errorf("Key() = %q, want %q", key, fixture.Key)
			}

			if tc.Direction == "both" {
				if hash := want.MarshalHash(); !maps.Equal(hash, tc.Hash) {
					t.Errorf("MarshalHash() = %v, want %v", hash, tc.Hash)
				}
			}
		})
	}
}

func TestNewControl(t *testing.T) {
	want := asmodels.Control{
		Name:    "worker-1",
		MaxJobs: 4,
		Running: true,
		Status:  "running",
		Version: "1ced7ea",
	}
	if got := asmodels.NewControl("worker-1", 4, "1ced7ea"); got != want {
		t.Errorf("NewControl() = %+v, want %+v", got, want)
	}
}
