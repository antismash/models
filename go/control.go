package asmodels

import (
	"fmt"
	"strconv"
	"time"
)

// ControlTimeout is how long a Control stays in the database without being
// saved or kept alive.
const ControlTimeout = 300 * time.Second

// Control is the state of a dispatcher or downloader, used to monitor and stop it.
type Control struct {
	Name          string `json:"name"`
	MaxJobs       int    `json:"max_jobs"`
	Running       bool   `json:"running"`
	RunningJobs   int    `json:"running_jobs"`
	Status        string `json:"status"`
	StopScheduled bool   `json:"stop_scheduled"`
	Version       string `json:"version"`
}

// NewControl creates the Control for a worker that has just started.
func NewControl(name string, maxJobs int, version string) Control {
	return Control{
		Name:    name,
		MaxJobs: maxJobs,
		Running: true,
		Status:  "running",
		Version: version,
	}
}

// Key is the database key the Control is stored under.
func (c Control) Key() string {
	return "control:" + c.Name
}

// MarshalHash converts the Control to the fields of its database hash. The
// error is always nil, it's there to match the other models.
func (c Control) MarshalHash() (map[string]string, error) {
	return map[string]string{
		"name":           c.Name,
		"max_jobs":       strconv.Itoa(c.MaxJobs),
		"running":        formatBool(c.Running),
		"running_jobs":   strconv.Itoa(c.RunningJobs),
		"status":         c.Status,
		"stop_scheduled": formatBool(c.StopScheduled),
		"version":        c.Version,
	}, nil
}

// UnmarshalHash sets the Control from the fields of its database hash.
//
// Controls are always saved whole, so missing fields aren't an error and get
// their zero value. If an error is returned, the Control is unchanged.
func (c *Control) UnmarshalHash(hash map[string]string) error {
	maxJobs, err := parseInt(hash, "max_jobs")
	if err != nil {
		return fmt.Errorf("asmodels: invalid control: %w", err)
	}
	runningJobs, err := parseInt(hash, "running_jobs")
	if err != nil {
		return fmt.Errorf("asmodels: invalid control: %w", err)
	}

	*c = Control{
		Name:          hash["name"],
		MaxJobs:       maxJobs,
		Running:       parseBool(hash, "running"),
		RunningJobs:   runningJobs,
		Status:        hash["status"],
		StopScheduled: parseBool(hash, "stop_scheduled"),
		Version:       hash["version"],
	}
	return nil
}
