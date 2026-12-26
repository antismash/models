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

			if tc.encode() {
				hash, err := want.MarshalHash()
				if err != nil {
					t.Fatal(err)
				}
				if !maps.Equal(hash, tc.Hash) {
					t.Errorf("MarshalHash() = %v, want %v", hash, tc.Hash)
				}
			}
			if !tc.decode() {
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

func TestNoticeWithUnknownCategoryCannotBeStored(t *testing.T) {
	notice := asmodels.NewNotice("maintenance", "gossip", "Maintenance", "Down on Friday")
	if hash, err := notice.MarshalHash(); err == nil {
		t.Errorf("MarshalHash() = %v, want an error", hash)
	}
}

func TestNoticeIsUnchangedOnError(t *testing.T) {
	want := asmodels.NewNotice("maintenance", asmodels.NoticeInfo, "Maintenance", "Down on Friday")
	got := want
	hash := map[string]string{"category": "error", "show_until": "next week", "teaser": "Other"}
	if err := got.UnmarshalHash(hash); err == nil {
		t.Fatal("UnmarshalHash() succeeded, want an error")
	}
	if got != want {
		t.Errorf("changed to %+v, want %+v", got, want)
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
	hash, err := notice.MarshalHash()
	if err != nil {
		t.Fatal(err)
	}
	stored := asmodels.Notice{ID: notice.ID}
	if err := stored.UnmarshalHash(hash); err != nil {
		t.Fatal(err)
	}
	if stored != notice {
		t.Errorf("stored as %+v, want %+v", stored, notice)
	}
}
