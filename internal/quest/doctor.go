// Adapted from Kafka Quest's internal/quest/doctor.go.
package quest

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Lab endpoints (k8s/spark-connect.yaml, k8s/lakekeeper.yaml).
const (
	Namespace     = "spark"
	ClusterName   = "spark-quest"
	ConnectAddr   = "localhost:30152"
	UIAddr        = "localhost:30140"
	LakekeeperURL = "http://localhost:30181"
)

// Check is one line of `quest doctor` output.
type Check struct {
	Name   string
	OK     bool
	Detail string
	Fix    string // what to do when the check fails
}

// Doctor inspects the lab environment from the outside in: tools, Docker,
// the k3s cluster, the Spark operator, the Connect server, the lake, and
// machine resources. Later checks are skipped when an earlier one makes
// them meaningless.
func Doctor(ctx context.Context, root string) []Check {
	var checks []Check
	add := func(ch Check) bool {
		checks = append(checks, ch)
		return ch.OK
	}

	tools := true
	for _, t := range []string{"go", "uv", "docker", "k3d", "kubectl"} {
		_, err := exec.LookPath(t)
		tools = add(Check{
			Name:   "tool: " + t,
			OK:     err == nil,
			Detail: errDetail(err, "found"),
			Fix:    "run `make tools`, or rebuild the dev container",
		}) && tools
	}
	if !tools {
		return checks
	}

	if !add(command(ctx, "Docker daemon", "start the Docker daemon (in Codespaces: rebuild the container)",
		"docker", "info", "--format", "{{.ServerVersion}}")) {
		return checks
	}
	if !add(command(ctx, "k3s cluster (k3d)", "run `make up`",
		"k3d", "cluster", "list", ClusterName, "--no-headers")) {
		return checks
	}
	if !add(command(ctx, "Spark operator", "run `make up`, then `make status`",
		"kubectl", "-n", Namespace, "rollout", "status", "deployment/spark-kubernetes-operator", "--timeout=5s")) {
		return checks
	}

	state := command(ctx, "Connect server state", "run `make up`; if it stays unhealthy, `make restart-connect`",
		"kubectl", "-n", Namespace, "get", "sparkapp", "connect",
		"-o", "jsonpath={.status.currentState.currentStateSummary}")
	if state.OK && state.Detail != "RunningHealthy" {
		state.OK = false
	}
	if !add(state) {
		return checks
	}
	add(dial("Spark Connect gRPC", ConnectAddr, "`make status`: is the connect driver pod running?"))
	add(httpCheck(ctx, "Lakekeeper (catalog)", LakekeeperURL+"/health", "run `make up`"))
	add(eventsCheck(root))

	checks = append(checks, diskCheck(), memCheck())
	return checks
}

func command(ctx context.Context, name, fix string, args ...string) Check {
	cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	out, err := exec.CommandContext(cctx, args[0], args[1:]...).CombinedOutput()
	detail := strings.TrimSpace(string(out))
	if err == nil && detail == "" {
		detail = "ok"
	}
	if err != nil && detail == "" {
		detail = err.Error()
	}
	if len(detail) > 120 {
		detail = detail[:120] + "..."
	}
	return Check{Name: name, OK: err == nil, Detail: detail, Fix: fix}
}

func dial(name, addr, fix string) Check {
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err == nil {
		conn.Close()
	}
	return Check{Name: name, OK: err == nil, Detail: errDetail(err, "sc://"+addr), Fix: fix}
}

func httpCheck(ctx context.Context, name, url, fix string) Check {
	cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(cctx, http.MethodGet, url, nil)
	if err != nil {
		return Check{Name: name, Detail: err.Error(), Fix: fix}
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return Check{Name: name, Detail: err.Error(), Fix: fix}
	}
	resp.Body.Close()
	return Check{Name: name, OK: resp.StatusCode == http.StatusOK, Detail: resp.Status, Fix: fix}
}

// eventsCheck makes sure the event log directory, which the referee reads,
// exists and is writable by Spark (uid 185 in its pods).
func eventsCheck(root string) Check {
	dir := filepath.Join(root, ".quest", "spark-events")
	fix := "run `make up` (it creates the directory); the cluster must be created after it exists"
	st, err := os.Stat(dir)
	if err != nil {
		return Check{Name: "event log directory", Detail: err.Error(), Fix: fix}
	}
	if st.Mode().Perm()&0o002 == 0 {
		return Check{Name: "event log directory", Detail: dir + " is not writable by Spark", Fix: "chmod 777 " + dir}
	}
	entries, _ := os.ReadDir(dir)
	return Check{Name: "event log directory", OK: true, Detail: fmt.Sprintf("%d application logs", len(entries))}
}

func diskCheck() Check {
	const want = 5 << 30
	var st syscall.Statfs_t
	if err := syscall.Statfs("/", &st); err != nil {
		return Check{Name: "free disk", OK: true, Detail: "unknown: " + err.Error()}
	}
	free := st.Bavail * uint64(st.Bsize)
	return Check{
		Name:   "free disk",
		OK:     free >= want,
		Detail: fmt.Sprintf("%.1f GB free on /", float64(free)/(1<<30)),
		Fix:    "free space: `docker system prune`, or delete old Codespaces",
	}
}

func memCheck() Check {
	const want = 2 << 30
	if runtime.GOOS != "linux" {
		return Check{Name: "available memory", OK: true, Detail: "not checked on " + runtime.GOOS}
	}
	f, err := os.Open("/proc/meminfo")
	if err != nil {
		return Check{Name: "available memory", OK: true, Detail: "unknown: " + err.Error()}
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) >= 2 && fields[0] == "MemAvailable:" {
			kb, _ := strconv.ParseUint(fields[1], 10, 64)
			avail := kb << 10
			return Check{
				Name:   "available memory",
				OK:     avail >= want,
				Detail: fmt.Sprintf("%.1f GB available", float64(avail)/(1<<30)),
				Fix:    "stop programs you are not using, or pick a larger Codespace machine",
			}
		}
	}
	return Check{Name: "available memory", OK: true, Detail: "unknown"}
}

func errDetail(err error, ok string) string {
	if err != nil {
		return err.Error()
	}
	return ok
}
