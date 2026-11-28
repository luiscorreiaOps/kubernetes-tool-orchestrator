package adapters

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"
)

// The API server encodes an empty PartialObjectMetadataList as "items": null.
const emptyMetadataList = `{"kind":"PartialObjectMetadataList","apiVersion":"meta.k8s.io/v1","metadata":{},"items":null}`

func TestEmptyInventoryUsesAPIServerNullEncoding(t *testing.T) {
	k := fakeCLI(func(*http.Request) (int, string, error) { return 200, emptyMetadataList, nil })
	if count, e := k.ReconcileOnce(t.Context()); e != nil || count != 0 {
		t.Fatal("idle namespace reported as inventory failure", count, e)
	}
	for _, body := range []string{`{"metadata":{}}`, `{"items":{}}`, `{"items":"x"}`} {
		if _, _, valid := decodeInventory([]byte(body)); valid {
			t.Fatal("inventory without a list accepted", body)
		}
	}
}

func TestStaleJobsAreReclaimedWhenNoSessionPodsExist(t *testing.T) {
	name := "tool-orchestrator-session-" + sessionOwner(testSubject) + "-0"
	stale := time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)
	deleted := 0
	k := fakeCLI(func(r *http.Request) (int, string, error) {
		isJob := strings.Contains(r.URL.Path, "/jobs")
		switch {
		case !isJob:
			return 200, emptyMetadataList, nil
		case r.Method == "DELETE":
			assertDeleteUID(t, r, "job-uid")
			deleted++
			return 200, `{}`, nil
		case r.URL.RawQuery == "":
			return 200, jobFixtureBody(name, false, stale), nil
		}
		return 200, inventoryBody([]sessionMetadata{{Name: name, UID: "job-uid", Created: stale, Labels: map[string]string{sessionOwnerLabel: sessionOwner(testSubject)}}}, ""), nil
	})
	k.Config.ExecutionBackend = "job"
	if count, e := k.ReconcileOnce(t.Context()); e != nil || count != 1 || deleted != 1 {
		t.Fatal("abandoned Job leaked while no session Pod existed", count, deleted, e)
	}
}

func TestForeignInventoryObjectDoesNotBlockRecovery(t *testing.T) {
	for _, backend := range []string{"pod", "job"} {
		t.Run(backend, func(t *testing.T) {
			foreign, stale := inventoryPod(), inventoryPod()
			foreign.Name, foreign.UID = "unrelated-object", "foreign-uid"
			name := stale.Name
			var deletedUIDs []string
			k := fakeCLI(func(r *http.Request) (int, string, error) {
				isJob := strings.Contains(r.URL.Path, "/jobs")
				switch {
				case r.Method == "DELETE":
					var body struct {
						Preconditions struct {
							UID string `json:"uid"`
						} `json:"preconditions"`
					}
					_ = json.NewDecoder(r.Body).Decode(&body)
					deletedUIDs = append(deletedUIDs, body.Preconditions.UID)
					return 200, `{}`, nil
				case isJob && r.URL.RawQuery == "":
					return 200, strings.ReplaceAll(jobFixtureBody(name, false, stale.Created), "job-uid", "old-uid"), nil
				case isJob != (backend == "job"):
					return 200, emptyMetadataList, nil
				}
				return 200, inventoryBody([]sessionMetadata{foreign, stale}, ""), nil
			})
			k.Config.ExecutionBackend = backend
			count, e := k.ReconcileOnce(t.Context())
			if e == nil || count != 1 || len(deletedUIDs) != 1 || deletedUIDs[0] != "old-uid" {
				t.Fatal("foreign object blocked recovery or was deleted", count, deletedUIDs, e)
			}
		})
	}
}

// staleJobSlotFake serves a Job slot held by a stale Job and a stale Pod;
// the first Job creation conflicts until both are deleted.
type staleJobSlotFake struct {
	t         *testing.T
	name      string
	stale     string
	jobPosts  int
	podExists bool
	deleted   []string
}

func (f *staleJobSlotFake) serve(r *http.Request) (int, string, error) {
	isJob := strings.Contains(r.URL.Path, "/jobs")
	switch {
	case r.Method == "DELETE":
		return f.deleteObject(r, isJob)
	case isJob && r.Method == "POST":
		return f.createJob()
	case isJob && r.Method == "PATCH":
		return 200, jobFixtureBody(f.name, false, ""), nil
	case isJob:
		return f.readJob()
	case r.Method == "POST":
		return f.createPod()
	}
	body, _ := json.Marshal(map[string]any{"metadata": sessionMetadata{Name: f.name, UID: "stale-pod-uid", Created: f.stale, Labels: map[string]string{sessionOwnerLabel: sessionOwner(testSubject)}}})
	return 200, string(body), nil
}

func (f *staleJobSlotFake) deleteObject(r *http.Request, isJob bool) (int, string, error) {
	f.deleted = append(f.deleted, r.URL.Path)
	if !isJob {
		assertDeleteUID(f.t, r, "stale-pod-uid")
		f.podExists = false
	}
	return 200, `{}`, nil
}

func (f *staleJobSlotFake) createJob() (int, string, error) {
	f.jobPosts++
	if f.jobPosts == 1 {
		return 409, `{}`, nil
	}
	return 201, jobFixtureBody(f.name, true, time.Now().UTC().Format(time.RFC3339)), nil
}

func (f *staleJobSlotFake) readJob() (int, string, error) {
	if f.jobPosts == 1 && len(f.deleted) == 0 {
		return 200, jobFixtureBody(f.name, false, f.stale), nil
	}
	return 404, `{}`, nil
}

func (f *staleJobSlotFake) createPod() (int, string, error) {
	if f.podExists {
		return 409, `{}`, nil
	}
	return 201, `{}`, nil
}

func TestJobSlotRecoveryRemovesStalePodBeforeRetry(t *testing.T) {
	name := "tool-orchestrator-session-" + sessionOwner(testSubject) + "-0"
	fake := &staleJobSlotFake{t: t, name: name, stale: time.Now().Add(-time.Hour).UTC().Format(time.RFC3339), podExists: true}
	k := fakeCLI(fake.serve)
	k.Config.ExecutionBackend = "job"
	reservation, created, e := k.reserveSlot(t.Context(), testSubject, k.Config.Skills["approved"], []string{"echo"}, name, sessionOwner(testSubject))
	if e != nil || !created || reservation.JobUID != "job-uid" || len(fake.deleted) != 2 {
		t.Fatal("stale Job slot was not recovered in one bounded retry", created, fake.deleted, e)
	}
}

func TestOccupiedJobPodSlotFallsThroughToNextSlot(t *testing.T) {
	podPosts, jobDeletes := 0, 0
	k := fakeCLI(func(r *http.Request) (int, string, error) {
		isJob := strings.Contains(r.URL.Path, "/jobs")
		var name string
		if isJob && r.Method == "POST" {
			var job struct {
				Metadata sessionMetadata `json:"metadata"`
			}
			_ = json.NewDecoder(r.Body).Decode(&job)
			name = job.Metadata.Name
		}
		switch {
		case r.Method == "DELETE":
			jobDeletes++
			return 200, `{}`, nil
		case isJob && r.Method == "POST":
			return 201, jobFixtureBody(name, true, time.Now().UTC().Format(time.RFC3339)), nil
		case isJob && r.Method == "PATCH":
			return 200, strings.ReplaceAll(jobFixtureBody("", false, ""), `"name":""`, `"name":"`+strings.TrimPrefix(r.URL.Path, "/apis/batch/v1/namespaces/sessions/jobs/")+`"`), nil
		case isJob:
			return 200, jobFixtureBody(strings.TrimPrefix(r.URL.Path, "/apis/batch/v1/namespaces/sessions/jobs/"), false, time.Now().UTC().Format(time.RFC3339)), nil
		case r.Method == "POST":
			podPosts++
			if podPosts == 1 {
				return 409, `{}`, nil
			}
			return 201, `{}`, nil
		}
		return 404, `{}`, nil
	})
	k.Config.ExecutionBackend = "job"
	reservation, e := k.reservePod(t.Context(), testSubject, k.Config.Skills["approved"], []string{"echo"})
	if e != nil || !strings.HasSuffix(reservation.Name, "-1") || jobDeletes != 1 {
		t.Fatal("occupied Pod slot aborted the reservation instead of trying the next slot", reservation, jobDeletes, e)
	}
}

func TestInventoryCleanupDenialIsReported(t *testing.T) {
	k := fakeCLI(func(r *http.Request) (int, string, error) {
		if r.Method == "DELETE" {
			return 403, `{}`, nil
		}
		return 200, inventoryBody([]sessionMetadata{inventoryPod()}, ""), nil
	})
	if count, e := k.ReconcileOnce(t.Context()); e == nil || count != 0 {
		t.Fatal("denied stale session cleanup was not reported", count, e)
	}
}
