package asmodels

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
)

//go:generate go run ./internal/gen

// ErrLegacyJob is returned when trying to store a job from before IDs started
// with a taxon. Those are only kept for the record and are read-only.
var ErrLegacyJob = errors.New("asmodels: legacy jobs are read-only")

// JobState is the state of a Job on its way through the queues.
type JobState string

const (
	JobCreated     JobState = "created"
	JobDownloading JobState = "downloading"
	JobValidating  JobState = "validating"
	JobWaiting     JobState = "waiting"
	JobQueued      JobState = "queued"
	JobRunning     JobState = "running"
	JobDone        JobState = "done"
	JobFailed      JobState = "failed"
	JobRemoved     JobState = "removed"
)

// Valid reports whether the state is one of the known ones.
func (s JobState) Valid() bool {
	switch s {
	case JobCreated, JobDownloading, JobValidating, JobWaiting, JobQueued,
		JobRunning, JobDone, JobFailed, JobRemoved:
		return true
	}
	return false
}

// Values of Job.MoleculeType.
const (
	MoleculeNucl = "nucl"
	MoleculeProt = "prot"
)

// Job is an antiSMASH job. Empty strings and zero times are not set.
type Job struct {
	// ID is part of the key and not stored in the hash.
	ID string `json:"-"`

	State        JobState `json:"state"`
	Status       string   `json:"status,omitempty"`
	JobType      string   `json:"jobtype,omitempty"`
	MoleculeType string   `json:"molecule_type"`

	Added       time.Time `json:"added,omitzero"`
	LastChanged time.Time `json:"last_changed,omitzero"`

	Email      string `json:"email,omitempty"`
	IPAddr     string `json:"ip_addr,omitempty"`
	Dispatcher string `json:"dispatcher,omitempty"`
	OriginalID string `json:"original_id,omitempty"`

	Download      string   `json:"download,omitempty"`
	NeedsDownload bool     `json:"needs_download"`
	Filename      string   `json:"filename,omitempty"`
	GFF3          string   `json:"gff3,omitempty"`
	Sideloads     []string `json:"sideloads"`

	// TargetQueues are the queues the job still has to go through, last one first.
	TargetQueues []string `json:"target_queues"`
	// Trace lists the services that handled the job.
	Trace []string `json:"trace"`

	Params
}

// NewJob creates a Job with the default settings.
func NewJob(id string) Job {
	// The database only stores microseconds.
	now := time.Now().UTC().Truncate(time.Microsecond)
	return Job{
		ID:           id,
		State:        JobCreated,
		Status:       "pending",
		MoleculeType: MoleculeNucl,
		Added:        now,
		LastChanged:  now,
		Sideloads:    []string{},
		TargetQueues: []string{},
		Trace:        []string{},
		Params:       Params{GenefindingTool: "none"},
	}
}

// Key is the database key the Job is stored under.
func (j Job) Key() string {
	return "job:" + j.ID
}

// Taxon is the first part of the ID, e.g. bacteria.
func (j Job) Taxon() string {
	if isLegacyID(j.ID) {
		return "bacteria"
	}
	taxon, _, _ := strings.Cut(j.ID, "-")
	return taxon
}

// SetState changes the state and updates LastChanged.
func (j *Job) SetState(state JobState) {
	j.State = state
	j.LastChanged = time.Now().UTC().Truncate(time.Microsecond)
}

// validate checks the fields that only allow certain values.
func (j Job) validate() error {
	if !j.State.Valid() {
		return fmt.Errorf("asmodels: invalid job: unknown state %q", j.State)
	}
	if j.MoleculeType != MoleculeNucl && j.MoleculeType != MoleculeProt {
		return fmt.Errorf("asmodels: invalid job: unknown molecule_type %q", j.MoleculeType)
	}
	if err := j.Params.validateEnums(); err != nil {
		return fmt.Errorf("asmodels: invalid job: %w", err)
	}
	if s := j.SideloadSimple; s != nil && !sideloadSimpleRE.MatchString(*s) {
		return fmt.Errorf("asmodels: invalid job: invalid sideload_simple %q", *s)
	}
	return nil
}

// sideloadSimpleRE matches ACCESSION:START-END. The accession ends up on a
// command line, so it can't start with a dash.
var sideloadSimpleRE = regexp.MustCompile(`^[A-Za-z0-9._][A-Za-z0-9._-]*:[0-9]+-[0-9]+$`)

// MarshalHash converts the Job to the fields of its database hash. It returns
// an error if the ID is empty, a field has an invalid value, or ErrLegacyJob
// for legacy jobs.
//
// Fields that are not set are left out. Store.SaveJob also deletes them from
// the database.
func (j Job) MarshalHash() (map[string]string, error) {
	hash, _, err := j.encode()
	return hash, err
}

// encode returns the fields to store and the names of those that are not set.
func (j Job) encode() (hash map[string]string, unset []string, err error) {
	if j.ID == "" {
		return nil, nil, errors.New("asmodels: invalid job: empty ID")
	}
	if isLegacyID(j.ID) {
		return nil, nil, ErrLegacyJob
	}
	if err := j.validate(); err != nil {
		return nil, nil, err
	}

	w := hashWriter{hash: map[string]string{
		"state":          string(j.State),
		"molecule_type":  j.MoleculeType,
		"needs_download": formatBool(j.NeedsDownload),
		"sideloads":      formatList(j.Sideloads),
		"target_queues":  formatList(j.TargetQueues),
		"trace":          formatList(j.Trace),
	}}
	w.string("status", j.Status)
	w.string("jobtype", j.JobType)
	w.string("email", j.Email)
	w.string("ip_addr", j.IPAddr)
	w.string("dispatcher", j.Dispatcher)
	w.string("original_id", j.OriginalID)
	w.string("download", j.Download)
	w.string("filename", j.Filename)
	w.string("gff3", j.GFF3)
	w.time("added", j.Added)
	w.time("last_changed", j.LastChanged)
	j.Params.encode(&w)
	return w.hash, w.unset, nil
}

// UnmarshalHash sets the Job from the fields of its database hash. The ID
// isn't part of the hash and is kept. It has to be set before, because old
// jobs are recognised by their ID.
//
// If an error is returned, the Job is unchanged.
func (j *Job) UnmarshalHash(hash map[string]string) error {
	r := hashReader{hash: hash}
	job := Job{
		ID:            j.ID,
		State:         JobState(hash["state"]),
		Status:        hash["status"],
		JobType:       hash["jobtype"],
		MoleculeType:  hash["molecule_type"],
		Added:         r.time("added"),
		LastChanged:   r.time("last_changed"),
		Email:         hash["email"],
		IPAddr:        hash["ip_addr"],
		Dispatcher:    hash["dispatcher"],
		OriginalID:    hash["original_id"],
		Download:      hash["download"],
		NeedsDownload: parseBool(hash, "needs_download"),
		Filename:      hash["filename"],
		GFF3:          hash["gff3"],
		Sideloads:     r.list("sideloads"),
		TargetQueues:  r.list("target_queues"),
		Trace:         r.list("trace"),
		Params:        r.params(),
	}
	if r.err != nil {
		return fmt.Errorf("asmodels: invalid job: %w", r.err)
	}
	job.upgradeLegacy(hash)

	if err := job.validate(); err != nil {
		return err
	}
	*j = job
	return nil
}

// upgradeLegacy translates values written by old versions of antiSMASH.
func (j *Job) upgradeLegacy(hash map[string]string) {
	if _, ok := hash["molecule_type"]; !ok || j.MoleculeType == "nucleotide" {
		j.MoleculeType = MoleculeNucl
	}

	legacy := isLegacyID(j.ID)
	if legacy && j.GenefindingTool == "prodigal_m" {
		j.GenefindingTool = "prodigal-m"
	}
	if _, ok := hash["state"]; !ok || legacy {
		j.State = stateFromStatus(j.Status)
	}
}

// stateFromStatus gets the state of old jobs, which only have a status like
// "done: All finished".
func stateFromStatus(status string) JobState {
	word, _, _ := strings.Cut(status, " ")
	if state := JobState(strings.TrimRight(word, ":")); state.Valid() {
		return state
	}
	return JobCreated
}

// isLegacyID reports whether the ID is a plain UUID, without a taxon.
func isLegacyID(id string) bool {
	switch taxon, _, _ := strings.Cut(id, "-"); taxon {
	case "bacteria", "fungi", "plant":
		return false
	}
	return strings.Count(id, "-") == 4
}
