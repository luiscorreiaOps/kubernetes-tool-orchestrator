// Package schedule keeps GetSchedule schedules in the schedule coordinator and
// delivers each due run to the agent runtime as one signed event. It never
// stores a user credential and never executes a tool: the runtime acts as the
// user when the event arrives, so every call is authorized at that moment.
package schedule

import (
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"time"
	_ "time/tzdata" // IANA time zones without depending on the image

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

// Config is the `schedules` block. API replicas set CoordinatorURL; the
// schedule coordinator sets Directory, KeyFile and Hub. Both set
// ServiceTokenFile to the same token.
type Config struct {
	CoordinatorURL   string     `json:"coordinator_url,omitempty"`
	ServiceTokenFile string     `json:"service_token_file"`
	AllowedAgents    []string   `json:"allowed_agents,omitempty"`
	Directory        string     `json:"directory,omitempty"`
	KeyFile          string     `json:"key_file,omitempty"`
	Hub              *HubConfig `json:"hub,omitempty"`
	Timezone         string     `json:"timezone,omitempty"`
	MaxActivePerUser int        `json:"max_active_per_user,omitempty"`
	HorizonDays      int        `json:"horizon_days,omitempty"`
	GraceMinutes     int        `json:"grace_minutes,omitempty"`
	TickSeconds      int        `json:"tick_seconds,omitempty"`
	// DeliveriesPerTick and DeliveryParallelism bound one tick's work.
	DeliveriesPerTick   int `json:"deliveries_per_tick,omitempty"`
	DeliveryParallelism int `json:"delivery_parallelism,omitempty"`
}

// HubConfig is the fixed agent-runtime endpoint that receives events.
type HubConfig struct {
	URL       string `json:"url"`
	KeyFile   string `json:"key_file"`
	AllowHTTP bool   `json:"allow_http,omitempty"`
}

// Limits are the coordinator's effective settings.
type Limits struct {
	Timezone         string
	MaxActivePerUser int
	Horizon          time.Duration
	Grace            time.Duration
	Tick             time.Duration
	PerTick          int
	Parallelism      int
}

// DefaultTimezone is the coordinator's zone when none is configured. Any IANA
// zone can be configured instead, and each schedule may name its own.
const DefaultTimezone = "America/Sao_Paulo"

var zoneName = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_+-]*(/[A-Za-z0-9_+-]+){0,2}$`)

// LoadZone accepts an IANA time zone name only (never "Local" or a path).
func LoadZone(name string) (*time.Location, bool) {
	if len(name) > 64 || !zoneName.MatchString(name) || name == "Local" {
		return nil, false
	}
	location, e := time.LoadLocation(name)
	return location, e == nil
}

func bounded(value, fallback, low, high int, field string) (int, error) {
	if value == 0 {
		return fallback, nil
	}
	if value < low || value > high {
		return 0, fmt.Errorf("schedules.%s must be between %d and %d", field, low, high)
	}
	return value, nil
}

// ValidateReplica checks the block of an API replica.
func (c Config) ValidateReplica() error {
	u, e := url.Parse(c.CoordinatorURL)
	if e != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("schedules.coordinator_url must be an http(s) URL without credentials, query or fragment")
	}
	if c.ServiceTokenFile == "" {
		return fmt.Errorf("schedules.service_token_file is required")
	}
	if c.Directory != "" || c.KeyFile != "" || c.Hub != nil {
		return fmt.Errorf("schedules: directory, key_file and hub belong to the schedule-coordinator mode")
	}
	return validAgents(c.AllowedAgents)
}

func validAgents(agents []string) error {
	if len(agents) > orchestrator.MaxScheduleAgents {
		return fmt.Errorf("schedules.allowed_agents is limited to %d agents", orchestrator.MaxScheduleAgents)
	}
	for i, id := range agents {
		if !orchestrator.ValidText(id, orchestrator.MaxIdentifierBytes) || slices.Contains(agents[:i], id) {
			return fmt.Errorf("schedules.allowed_agents has an invalid or repeated agent")
		}
	}
	return nil
}

// CoordinatorLimits checks the block of the coordinator and returns its limits.
func (c Config) CoordinatorLimits() (Limits, error) {
	if c.CoordinatorURL != "" {
		return Limits{}, fmt.Errorf("schedules.coordinator_url belongs to API replicas")
	}
	if c.Directory == "" || c.KeyFile == "" || c.ServiceTokenFile == "" || c.Hub == nil || c.Hub.KeyFile == "" {
		return Limits{}, fmt.Errorf("schedules needs directory, key_file, service_token_file and hub {url, key_file} in the coordinator")
	}
	u, e := url.Parse(c.Hub.URL)
	schemes := []string{"https"}
	if c.Hub.AllowHTTP {
		schemes = append(schemes, "http")
	}
	if e != nil || !slices.Contains(schemes, u.Scheme) || u.Host == "" || u.User != nil || u.Fragment != "" {
		return Limits{}, fmt.Errorf("schedules.hub.url must be an https URL without credentials or fragment")
	}
	if e = validAgents(c.AllowedAgents); e != nil {
		return Limits{}, e
	}
	l := Limits{Timezone: c.Timezone}
	if l.Timezone == "" {
		l.Timezone = DefaultTimezone
	}
	if _, ok := LoadZone(l.Timezone); !ok {
		return Limits{}, fmt.Errorf("schedules.timezone must be an IANA time zone")
	}
	var active, days, grace, tick, perTick, parallel int
	if active, e = bounded(c.MaxActivePerUser, 20, 1, 100, "max_active_per_user"); e != nil {
		return Limits{}, e
	}
	if days, e = bounded(c.HorizonDays, 90, 1, 366, "horizon_days"); e != nil {
		return Limits{}, e
	}
	if grace, e = bounded(c.GraceMinutes, 15, 1, 120, "grace_minutes"); e != nil {
		return Limits{}, e
	}
	if tick, e = bounded(c.TickSeconds, 10, 1, 60, "tick_seconds"); e != nil {
		return Limits{}, e
	}
	if perTick, e = bounded(c.DeliveriesPerTick, 256, 1, 1024, "deliveries_per_tick"); e != nil {
		return Limits{}, e
	}
	if parallel, e = bounded(c.DeliveryParallelism, 8, 1, 32, "delivery_parallelism"); e != nil {
		return Limits{}, e
	}
	l.PerTick, l.Parallelism = perTick, parallel
	l.MaxActivePerUser, l.Horizon, l.Grace, l.Tick = active, time.Duration(days)*24*time.Hour, time.Duration(grace)*time.Minute, time.Duration(tick)*time.Second
	return l, nil
}
