package quest

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"spark101/internal/eventlog"
)

// What a run leaves on the shared Connect server slows down the next one.
// quest grades it first (jobs_unfinished, cached_left) and then removes it.

// uiClient talks to the Spark UI.
var uiClient = &http.Client{Timeout: 5 * time.Second}

// tidy removes what a run left on the shared server: its running jobs, and
// the sessions of a program that did not get to close them. If a job does not
// end, it restarts the server.
func (r *Runner) tidy(ctx context.Context, tag string, sessions []string, ok bool) {
	// Also after Ctrl+C, which cancels ctx. A second Ctrl+C ends quest.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 6*time.Minute)
	defer cancel()
	dir := filepath.Join(r.Root, ".quest", "spark-events")
	running := func() ([]eventlog.Job, error) {
		run, err := eventlog.Read(dir, tag, sessions...)
		if err != nil {
			return nil, err
		}
		return run.Running(), nil
	}
	left, err := running()
	if err != nil {
		r.printf("\n⚠️  Looking for jobs the run left behind: %v\n", err)
	}
	if ok && len(left) == 0 {
		return
	}
	if len(left) > 0 {
		cancelled, err := killJobs(ctx, "http://"+UIAddr, left)
		r.printf("\n🧹 Your program left %d jobs running on the shared server; quest cancelled %d of them.\n", len(left), cancelled)
		if err != nil {
			r.printf("   Cancelling through the Spark UI: %v\n", err)
		}
	}
	// Also ends a query that would go on with its next job.
	if err := r.release(ctx, sessions); err != nil {
		r.printf("\n⚠️  Closing the run's Spark sessions: %v\n", err)
	}
	if len(left) == 0 {
		return
	}
	// A job that does not end is still everyone's problem: as a last
	// resort, restart the server.
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) && ctx.Err() == nil {
		time.Sleep(2 * time.Second)
		left, err := running()
		if err != nil {
			break
		}
		if len(left) == 0 {
			return
		}
	}
	r.printf("   They did not stop; restarting the Spark Connect server.\n")
	if err := crash(ctx, "quest-role=connect-server"); err != nil {
		r.printf("   Restarting it failed: %v\n", err)
		return
	}
	if err := ensureServer(ctx, r.printf); err != nil {
		r.printf("   %v\n", err)
	}
}

// killJobs cancels jobs through the Spark UI at base and returns how many the
// UI accepted, with the first error.
func killJobs(ctx context.Context, base string, jobs []eventlog.Job) (int, error) {
	token, err := csrfToken(ctx, base)
	if err != nil {
		return 0, err
	}
	n := 0
	var first error
	for _, j := range jobs {
		q := url.Values{"id": {strconv.FormatInt(j.ID, 10)}, "csrfToken": {token}}
		if _, err := ui(ctx, http.MethodPost, base+"/jobs/job/kill/?"+q.Encode()); err != nil {
			if first == nil {
				first = fmt.Errorf("job %d: %w", j.ID, err)
			}
			continue
		}
		n++
	}
	return n, first
}

var (
	inputTag   = regexp.MustCompile(`<input[^>]*name="csrfToken"[^>]*>`)
	inputValue = regexp.MustCompile(`value="([^"]+)"`)
)

// csrfToken reads the token the UI's own kill buttons send: without it, the UI
// answers 403 and the job goes on (Spark 4.1).
func csrfToken(ctx context.Context, base string) (string, error) {
	page, err := ui(ctx, http.MethodGet, base+"/jobs/")
	if err != nil {
		return "", err
	}
	if m := inputValue.FindSubmatch(inputTag.Find(page)); m != nil {
		return string(m[1]), nil
	}
	return "", fmt.Errorf("the jobs page has no csrfToken")
}

// cachedLeft counts the cached relations on the server behind the UI at base.
// quest starts a run with an empty cache, so they are the run's. Freeing
// them takes the server a moment after the client asked: it waits for that.
func cachedLeft(ctx context.Context, base string) (int, error) {
	var apps []struct {
		ID string `json:"id"`
	}
	if err := uiJSON(ctx, base+"/api/v1/applications", &apps); err != nil {
		return 0, err
	}
	if len(apps) == 0 {
		return 0, fmt.Errorf("the Spark UI lists no application")
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		var rdds []struct{}
		if err := uiJSON(ctx, base+"/api/v1/applications/"+apps[0].ID+"/storage/rdd", &rdds); err != nil {
			return 0, err
		}
		if len(rdds) == 0 || time.Now().After(deadline) {
			return len(rdds), nil
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func uiJSON(ctx context.Context, url string, v any) error {
	b, err := ui(ctx, http.MethodGet, url)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, v)
}

func ui(ctx context.Context, method, url string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := uiClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("the Spark UI answered %s", resp.Status)
	}
	return b, nil
}

// release closes Spark Connect sessions by their IDs, for a program that ended
// before it could: the server would keep them for an hour.
func (r *Runner) release(ctx context.Context, sessions []string) error {
	if len(sessions) == 0 {
		return nil
	}
	cctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(cctx, "uv", append([]string{"run", "--quiet", "--project", r.Root,
		"python", filepath.Join(r.Root, "python", "studio", "release.py"), "sc://" + ConnectAddr}, sessions...)...)
	cmd.WaitDelay = 5 * time.Second
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("%w: %s", err, truncate(strings.TrimSpace(string(out)), 300))
	}
	return nil
}
