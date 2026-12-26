package quest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"spark101/internal/eventlog"
)

// sparkUI imitates the parts of Spark 4.1's UI that quest uses: the kill
// endpoint refuses a POST without the token in the jobs page's forms.
func sparkUI(t *testing.T, page string, killed *[]string, rdds string) string {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /jobs/", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(page)) })
	mux.HandleFunc("POST /jobs/job/kill/", func(w http.ResponseWriter, r *http.Request) {
		if r.FormValue("csrfToken") != "abc123" || r.FormValue("id") == "8" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		*killed = append(*killed, r.FormValue("id"))
	})
	mux.HandleFunc("GET /api/v1/applications", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(`[{"id":"app-1"}]`)) })
	mux.HandleFunc("GET /api/v1/applications/app-1/storage/rdd", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(rdds)) })
	s := httptest.NewServer(mux)
	t.Cleanup(s.Close)
	return s.URL
}

func TestKillJobsSendsTheToken(t *testing.T) {
	var killed []string
	base := sparkUI(t, `<form><input type="hidden" name="id" value="7"/><input type="hidden" name="csrfToken" value="abc123"/></form>`, &killed, `[]`)
	n, err := killJobs(context.Background(), base, []eventlog.Job{{ID: 7}, {ID: 8}, {ID: 9}})
	if n != 2 || err == nil {
		t.Errorf("killJobs = %d, %v; want 2 cancelled and the refusal of job 8", n, err)
	}
	if len(killed) != 2 || killed[0] != "7" || killed[1] != "9" {
		t.Errorf("killed %v, want [7 9]", killed)
	}
}

func TestKillJobsWithoutAToken(t *testing.T) {
	var killed []string
	base := sparkUI(t, `<html></html>`, &killed, `[]`)
	if n, err := killJobs(context.Background(), base, []eventlog.Job{{ID: 7}}); n != 0 || err == nil {
		t.Errorf("killJobs = %d, %v; want 0 and an error", n, err)
	}
}

func TestCachedLeft(t *testing.T) {
	for rdds, want := range map[string]int{`[]`: 0, `[{"id":3},{"id":9}]`: 2} {
		if n, err := cachedLeft(context.Background(), sparkUI(t, "", new([]string), rdds)); n != want || err != nil {
			t.Errorf("cachedLeft with %s = %d, %v; want %d", rdds, n, err, want)
		}
	}
}
