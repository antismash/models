package asmodels_test

import (
	"maps"
	"testing"

	"go.kblin.dev/asmodels"
)

func TestControlFixture(t *testing.T) {
	fixture := loadFixture[asmodels.Control](t, "control.json")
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
