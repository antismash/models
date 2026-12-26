package asmodels_test

import (
	"encoding/json"
	"errors"
	"maps"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.kblin.dev/asmodels"
)

func TestJobFixture(t *testing.T) {
	fix := loadFixture[asmodels.Job](t, "job.json")

	for _, tc := range fix.Cases {
		t.Run(tc.Name, func(t *testing.T) {
			id := strings.TrimPrefix(tc.Key, "job:")

			want := tc.Object
			want.ID = id
			if tc.encode() {
				got, want := normalizeLists(t, marshalJob(t, want)), normalizeLists(t, tc.Hash)
				if !maps.Equal(got, want) {
					t.Errorf("MarshalHash() = %v, want %v", got, want)
				}
			}
			if !tc.decode() {
				return
			}

			got := asmodels.Job{ID: id}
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

			if !reflect.DeepEqual(got, want) {
				t.Errorf("UnmarshalHash() = %s, want %s", toJSON(t, got), toJSON(t, want))
			}
			if key := want.Key(); key != tc.Key {
				t.Errorf("Key() = %q, want %q", key, tc.Key)
			}
		})
	}
}

func marshalJob(t *testing.T, job asmodels.Job) map[string]string {
	t.Helper()
	hash, err := job.MarshalHash()
	if err != nil {
		t.Fatal(err)
	}
	return hash
}

// normalizeLists removes differences in whitespace between the JSON lists
// written by Python and Go.
func normalizeLists(t *testing.T, hash map[string]string) map[string]string {
	t.Helper()
	hash = maps.Clone(hash)
	for _, field := range []string{"sideloads", "target_queues", "trace"} {
		var list []string
		if err := json.Unmarshal([]byte(hash[field]), &list); err != nil {
			t.Fatalf("%s: %v", field, err)
		}
		hash[field] = toJSON(t, list)
	}
	return hash
}

func toJSON(t *testing.T, v any) string {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func TestNewJobCanBeStored(t *testing.T) {
	job := asmodels.NewJob("bacteria-new")

	stored := asmodels.Job{ID: job.ID}
	if err := stored.UnmarshalHash(marshalJob(t, job)); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(stored, job) {
		t.Errorf("stored as %+v, want %+v", stored, job)
	}
}

func TestNilListsAreStoredAsEmpty(t *testing.T) {
	job := asmodels.NewJob("bacteria-new")
	job.Trace = nil

	if got := marshalJob(t, job)["trace"]; got != "[]" {
		t.Errorf("trace = %q, want []", got)
	}
}

func TestJobTaxon(t *testing.T) {
	for id, want := range map[string]string{
		"bacteria-1234": "bacteria",
		"fungi-a7db5650-ec0d-4ca8-b3b2-c5de27a8cdf3": "fungi",
		"a7db5650-ec0d-4ca8-b3b2-c5de27a8cdf3":       "bacteria",
	} {
		if got := (asmodels.Job{ID: id}).Taxon(); got != want {
			t.Errorf("Taxon() of %s = %q, want %q", id, got, want)
		}
	}
}

func TestJobSetState(t *testing.T) {
	job := asmodels.NewJob("bacteria-new")
	job.LastChanged = job.LastChanged.Add(-time.Hour)
	before := job.LastChanged

	job.SetState(asmodels.JobQueued)

	if job.State != asmodels.JobQueued {
		t.Errorf("State = %q, want queued", job.State)
	}
	if !job.LastChanged.After(before) {
		t.Errorf("LastChanged wasn't updated")
	}
}

func TestLegacyJobIsReadOnly(t *testing.T) {
	job := asmodels.NewJob("a7db5650-ec0d-4ca8-b3b2-c5de27a8cdf3")
	if _, err := job.MarshalHash(); !errors.Is(err, asmodels.ErrLegacyJob) {
		t.Errorf("MarshalHash() error = %v, want ErrLegacyJob", err)
	}
}

func TestInvalidJobCannotBeStored(t *testing.T) {
	job := asmodels.NewJob("bacteria-new")
	job.State = "bored"
	if hash, err := job.MarshalHash(); err == nil {
		t.Errorf("MarshalHash() = %v, want an error", hash)
	}
}

func TestJobIsUnchangedOnError(t *testing.T) {
	want := asmodels.NewJob("bacteria-new")
	got := want
	if err := got.UnmarshalHash(map[string]string{"state": "queued", "trace": "web-api"}); err == nil {
		t.Fatal("UnmarshalHash() succeeded, want an error")
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("changed to %+v, want %+v", got, want)
	}
}
