package toolflags

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"syscall"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/jsonlimit"
)

const journalName = "tool-flags.json"

type Change struct {
	Revision string    `json:"revision"`
	Parent   string    `json:"parent"`
	Sequence uint64    `json:"sequence"`
	At       time.Time `json:"at"`
	Actor    string    `json:"actor"`
	Reason   string    `json:"reason"`
	Action   string    `json:"action"`
	Nonce    string    `json:"nonce"`
	Policy   Policy    `json:"policy"`
}
type Journal struct {
	PrunedRevision string   `json:"pruned_revision"`
	History        []Change `json:"history"`
}
type Update struct {
	ExpectedRevision string  `json:"expected_revision"`
	Reason           string  `json:"reason"`
	Policy           *Policy `json:"policy,omitempty"`
	RollbackRevision string  `json:"rollback_revision,omitempty"`
}

// Decode rejects unknown/duplicate keys and bounds the entire administrative
// input before decoding. It never reads from an unbounded stream.
func Decode(raw []byte, output any) error {
	if _, err := jsonlimit.Decode(raw, jsonlimit.Limits{Bytes: MaxJournalBytes, Depth: 32, Nodes: 1 << 20, Collection: 8192, NumberBytes: 128, Exponent: 1024}); err != nil {
		return fmt.Errorf("invalid bounded flag JSON")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(output) != nil {
		return fmt.Errorf("invalid flag fields")
	}
	return nil
}
func revisionOf(change Change) string {
	change.Revision = ""
	raw, _ := json.Marshal(change)
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:])
}
func validateJournal(j Journal) error {
	if len(j.History) < 1 || len(j.History) > MaxHistory {
		return fmt.Errorf("invalid flag history length")
	}
	parent := j.PrunedRevision
	sequence := j.History[0].Sequence
	if !orchestrator.ValidText(parent, 64) || sequence == 0 {
		return fmt.Errorf("invalid flag history anchor")
	}
	for i, change := range j.History {
		if change.Parent != parent || change.Sequence != sequence+uint64(i) || change.Revision != revisionOf(change) || change.At.IsZero() || !orchestrator.ValidText(change.Actor, 128) || !orchestrator.ValidText(change.Reason, 1024) || !orchestrator.ValidText(change.Nonce, 64) || (change.Action != "publish" && change.Action != "rollback") {
			return fmt.Errorf("invalid flag history chain")
		}
		if err := Validate(change.Policy); err != nil {
			return err
		}
		parent = change.Revision
	}
	return nil
}
func openRoot(directory string) (*os.Root, error) {
	if len(directory) == 0 || len(directory) > 4096 {
		return nil, fmt.Errorf("invalid flag directory")
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return nil, fmt.Errorf("flag directory unavailable")
	}
	info, err := root.Stat(".")
	if err != nil || info.Mode().Perm()&0077 != 0 {
		_ = root.Close()
		return nil, fmt.Errorf("flag directory must be private")
	}
	return root, nil
}
func readJournal(root *os.Root) (Journal, error) {
	file, err := root.OpenFile(journalName, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return Journal{}, err
	}
	defer func() { _ = file.Close() }()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() > MaxJournalBytes {
		return Journal{}, fmt.Errorf("flag journal outside private envelope")
	}
	raw, err := readJournalFile(file)
	if err != nil || len(raw) > MaxJournalBytes {
		return Journal{}, fmt.Errorf("flag journal read failed")
	}
	var journal Journal
	if err = Decode(raw, &journal); err != nil {
		return Journal{}, err
	}
	return journal, validateJournal(journal)
}

// History is an operator-only filesystem API. Do not expose it as a model tool.
func History(ctx context.Context, directory string) (Journal, error) {
	if ctx.Err() != nil {
		return Journal{}, fmt.Errorf("flag history canceled")
	}
	root, err := openRoot(directory)
	if err != nil {
		return Journal{}, err
	}
	defer func() { _ = root.Close() }()
	journal, err := readJournal(root)
	if err != nil {
		return Journal{}, fmt.Errorf("flag history unavailable")
	}
	return journal, nil
}

func Apply(ctx context.Context, directory string, update Update) (Change, error) {
	if ctx.Err() != nil || !orchestrator.ValidText(update.ExpectedRevision, 64) || !orchestrator.ValidText(update.Reason, 1024) || (update.Policy == nil) == (update.RollbackRevision == "") {
		return Change{}, fmt.Errorf("invalid flag change")
	}
	root, err := openRoot(directory)
	if err != nil {
		return Change{}, err
	}
	defer func() { _ = root.Close() }()
	lock, err := root.OpenFile(".tool-flags.lock", os.O_CREATE|os.O_RDWR|syscall.O_NONBLOCK, 0600)
	if err != nil {
		return Change{}, fmt.Errorf("flag writer lock unavailable")
	}
	defer func() { _ = lock.Close() }()
	info, err := lock.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) != nil {
		return Change{}, fmt.Errorf("flag writer already active or invalid")
	}
	journal, err := readJournal(root)
	if errors.Is(err, os.ErrNotExist) {
		journal = Journal{PrunedRevision: "initial"}
	} else if err != nil {
		return Change{}, fmt.Errorf("flag journal unavailable")
	}
	previous, sequence, policy := "initial", uint64(0), Policy{}
	if len(journal.History) > 0 {
		last := journal.History[len(journal.History)-1]
		previous, sequence, policy = last.Revision, last.Sequence, last.Policy
	}
	if update.ExpectedRevision != previous || sequence == ^uint64(0) {
		return Change{}, fmt.Errorf("flag revision conflict; inspect history")
	}
	next, action := Policy{}, "publish"
	if update.Policy != nil {
		next = *update.Policy
	} else {
		found := false
		for _, change := range journal.History {
			if change.Revision == update.RollbackRevision {
				next = change.Policy
				found = true
				break
			}
		}
		if !found {
			return Change{}, fmt.Errorf("rollback revision not retained")
		}
		action = "rollback"
	}
	next = retainDisabled(policy, next)
	if err = Validate(next); err != nil {
		return Change{}, err
	}
	change := Change{Parent: previous, Sequence: sequence + 1, At: time.Now().UTC(), Actor: "uid:" + strconv.Itoa(os.Geteuid()), Reason: update.Reason, Action: action, Nonce: rand.Text(), Policy: next}
	change.Revision = revisionOf(change)
	journal.History = append(journal.History, change)
	if len(journal.History) > MaxHistory {
		journal.PrunedRevision = journal.History[0].Revision
		journal.History = journal.History[1:]
	}
	raw, _ := json.Marshal(journal)
	// A full bounded policy can exceed the journal budget before 32 revisions.
	// Retention drops oldest revisions with an explicit hash anchor, never current.
	for len(raw) > MaxJournalBytes && len(journal.History) > 1 {
		journal.PrunedRevision = journal.History[0].Revision
		journal.History = journal.History[1:]
		raw, _ = json.Marshal(journal)
	}
	if err = publishJournal(ctx, root, raw); err != nil {
		return Change{}, err
	}
	return change, nil
}

type commitFile interface {
	Write([]byte) (int, error)
	Sync() error
	Close() error
}

var createTemporary = func(root *os.Root, name string) (commitFile, error) {
	return root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
}
var syncRoot = func(root *os.Root) error {
	file, err := root.Open(".")
	if err != nil {
		return err
	}
	defer func() { _ = file.Close() }()
	return file.Sync()
}
var renameJournal = func(root *os.Root, temporary string) error { return root.Rename(temporary, journalName) }

func publishJournal(ctx context.Context, root *os.Root, raw []byte) error {
	temporary := ".tool-flags-" + rand.Text()
	file, err := createTemporary(root, temporary)
	if err != nil {
		return fmt.Errorf("flag temporary journal unavailable")
	}
	defer func() { _ = file.Close(); _ = root.Remove(temporary) }()
	n, err := file.Write(raw)
	if err != nil || n != len(raw) || file.Sync() != nil || ctx.Err() != nil {
		return fmt.Errorf("flag change not committed")
	}
	if file.Close() != nil {
		return fmt.Errorf("flag change not committed")
	}
	if renameJournal(root, temporary) != nil {
		return fmt.Errorf("flag publication failed")
	}
	if syncRoot(root) != nil {
		return fmt.Errorf("flag durability uncertain; inspect history before retry")
	}
	return nil
}

var readJournalFile = func(file *os.File) ([]byte, error) { return io.ReadAll(io.LimitReader(file, MaxJournalBytes+1)) }
