package internet

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"strings"
)

const MaxDomainListBytes = 8 << 20
const MaxBlockedDomains = 131072

// DomainList is immutable after a digest-verified startup import. Fetching feeds
// is an operator action; a data file cannot execute code or change networking.
type DomainList struct {
	domains  map[string]struct{}
	revision string
	ignored  int
}

// IgnoredRecords counts underscore hostnames that PublicURL always rejects.
// Such source-feed records cannot represent destinations reachable by this worker.
func (d *DomainList) IgnoredRecords() int { return d.ignored }

func (d *DomainList) Ready() bool      { return len(d.domains) > 0 }
func (d *DomainList) Revision() string { return d.revision }
func (d *DomainList) Blocked(host string) bool {
	for {
		if _, ok := d.domains[host]; ok {
			return true
		}
		dot := strings.IndexByte(host, '.')
		if dot < 0 {
			return false
		}
		host = host[dot+1:]
	}
}

func LoadDomainList(path, digest string) (*DomainList, error) {
	file, e := os.Open(path)
	if e != nil {
		return nil, fmt.Errorf("configured domain list unavailable")
	}
	defer func() { _ = file.Close() }()
	data, e := io.ReadAll(io.LimitReader(file, MaxDomainListBytes+1))
	sum := sha256.Sum256(data)
	if e != nil || len(data) > MaxDomainListBytes || len(digest) != 64 || hex.EncodeToString(sum[:]) != digest {
		return nil, fmt.Errorf("domain list integrity check failed")
	}
	list := &DomainList{domains: make(map[string]struct{}), revision: digest}
	scanner := bufio.NewScanner(bytes.NewReader(data))
	scanner.Buffer(make([]byte, 1024), 4096)
	for scanner.Scan() {
		if e = list.addLine(scanner.Text()); e != nil {
			return nil, e
		}
	}
	if scanner.Err() != nil || !list.Ready() {
		return nil, fmt.Errorf("domain list empty or malformed")
	}
	return list, nil
}

func (d *DomainList) addLine(line string) error {
	line, _, _ = strings.Cut(line, "#")
	fields := strings.Fields(line)
	if len(fields) == 0 {
		return nil
	}
	if fields[0] == "0.0.0.0" || fields[0] == "127.0.0.1" {
		fields = fields[1:]
	}
	if len(fields) == 0 || len(fields) > 16 {
		return fmt.Errorf("domain list record exceeded")
	}
	for _, raw := range fields {
		if e := d.addHost(strings.ToLower(raw)); e != nil {
			return e
		}
	}
	return nil
}

func (d *DomainList) addHost(host string) error {
	if host == "localhost" || host == "localhost.localdomain" || host == "broadcasthost" {
		return nil
	}
	if strings.Contains(host, "_") && validateHostname(strings.ReplaceAll(host, "_", "a")) {
		d.ignored++
		return nil
	}
	if !validateHostname(host) {
		return fmt.Errorf("invalid domain list record")
	}
	d.domains[host] = struct{}{}
	if len(d.domains) > MaxBlockedDomains {
		return fmt.Errorf("domain list capacity exceeded")
	}
	return nil
}
