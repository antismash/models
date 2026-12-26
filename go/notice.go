package asmodels

import (
	"fmt"
	"time"
)

// NoticeCategory is the kind of a Notice.
type NoticeCategory string

const (
	NoticeError   NoticeCategory = "error"
	NoticeWarning NoticeCategory = "warning"
	NoticeInfo    NoticeCategory = "info"
)

// Valid reports whether the category is one of the known ones.
func (c NoticeCategory) Valid() bool {
	switch c {
	case NoticeError, NoticeWarning, NoticeInfo:
		return true
	}
	return false
}

// noticeDuration is how long a new Notice is shown by default.
const noticeDuration = 7 * 24 * time.Hour

// Notice is a message shown to the users of the website.
type Notice struct {
	// ID is part of the key and not stored in the hash.
	ID        string         `json:"-"`
	Category  NoticeCategory `json:"category"`
	ShowFrom  time.Time      `json:"show_from"`
	ShowUntil time.Time      `json:"show_until"`
	Teaser    string         `json:"teaser"`
	Text      string         `json:"text"`
}

// NewNotice creates a Notice that is shown from now on for a week.
func NewNotice(id string, category NoticeCategory, teaser, text string) Notice {
	// The database only stores microseconds.
	now := time.Now().UTC().Truncate(time.Microsecond)
	return Notice{
		ID:        id,
		Category:  category,
		ShowFrom:  now,
		ShowUntil: now.Add(noticeDuration),
		Teaser:    teaser,
		Text:      text,
	}
}

// Key is the database key the Notice is stored under.
func (n Notice) Key() string {
	return "notice:" + n.ID
}

// MarshalHash converts the Notice to the fields of its database hash. It
// returns an error if the category is unknown.
func (n Notice) MarshalHash() (map[string]string, error) {
	if !n.Category.Valid() {
		return nil, fmt.Errorf("asmodels: invalid notice: unknown category %q", n.Category)
	}
	return map[string]string{
		"category":   string(n.Category),
		"show_from":  formatTime(n.ShowFrom),
		"show_until": formatTime(n.ShowUntil),
		"teaser":     n.Teaser,
		"text":       n.Text,
	}, nil
}

// UnmarshalHash sets the Notice from the fields of its database hash. The ID
// isn't part of the hash and is kept.
//
// If an error is returned, the Notice is unchanged.
func (n *Notice) UnmarshalHash(hash map[string]string) error {
	category := NoticeCategory(hash["category"])
	if !category.Valid() {
		return fmt.Errorf("asmodels: invalid notice: unknown category %q", category)
	}
	showFrom, err := parseTime(hash, "show_from")
	if err != nil {
		return fmt.Errorf("asmodels: invalid notice: %w", err)
	}
	showUntil, err := parseTime(hash, "show_until")
	if err != nil {
		return fmt.Errorf("asmodels: invalid notice: %w", err)
	}

	*n = Notice{
		ID:        n.ID,
		Category:  category,
		ShowFrom:  showFrom,
		ShowUntil: showUntil,
		Teaser:    hash["teaser"],
		Text:      hash["text"],
	}
	return nil
}
