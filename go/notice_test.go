package asmodels_test

import (
	"maps"
	"testing"
	"time"

	"go.kblin.dev/asmodels"
)

func TestNoticeFixture(t *testing.T) {
	fix := loadFixture[asmodels.Notice](t, "notice.json")

	for _, tc := range fix.Cases {
		t.Run(tc.Name, func(t *testing.T) {
			want := tc.Object
			want.ID = "maintenance"
			if key := want.Key(); key != fix.Key {
				t.Errorf("Key() = %q, want %q", key, fix.Key)
			}

			if tc.Direction != "decode" {
				if hash := want.MarshalHash(); !maps.Equal(hash, tc.Hash) {
					t.Errorf("MarshalHash() = %v, want %v", hash, tc.Hash)
				}
			}
			if tc.Direction == "encode" {
				return
			}

			got := asmodels.Notice{ID: "maintenance"}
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
			if got != want {
				t.Errorf("UnmarshalHash() = %+v, want %+v", got, want)
			}
		})
	}
}

func TestNewNotice(t *testing.T) {
	before := time.Now().Truncate(time.Microsecond)
	notice := asmodels.NewNotice("maintenance", asmodels.NoticeInfo, "Maintenance", "Down on Friday")
	after := time.Now()

	if notice.ShowFrom.Before(before) || notice.ShowFrom.After(after) {
		t.Errorf("ShowFrom = %v, want between %v and %v", notice.ShowFrom, before, after)
	}
	if shown := notice.ShowUntil.Sub(notice.ShowFrom); shown != 7*24*time.Hour {
		t.Errorf("shown for %v, want a week", shown)
	}

	// Nothing gets lost when storing it.
	stored := asmodels.Notice{ID: notice.ID}
	if err := stored.UnmarshalHash(notice.MarshalHash()); err != nil {
		t.Fatal(err)
	}
	if stored != notice {
		t.Errorf("stored as %+v, want %+v", stored, notice)
	}
}
