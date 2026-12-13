package quest

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// Chaos is a failure quest injects when the learner's program reaches a
// phase. Programs mark phases with studio.phase(name): it writes
// <name>.reached into the run's phase directory and waits for <name>.go,
// which quest creates once the failure took effect. Failures land at the
// same point of the program on every machine, instead of after a delay that
// a fast run beats and a slow run misses.
type Chaos struct {
	On string `yaml:"on"`
	// Action is kill_server (the Spark Connect server's driver pod) or
	// kill_executors (every executor pod), both crashes: SIGKILL, no grace.
	Action string `yaml:"action"`
}

// phases runs the chaos of one program run.
type phases struct {
	dir   string
	chaos []Chaos
	out   func(format string, a ...any)

	mu    sync.Mutex
	fired map[string]bool
	err   error
}

func newPhases(root, tag string, chaos []Chaos, out func(string, ...any)) (*phases, error) {
	dir := filepath.Join(root, ".quest", "phases", tag)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &phases{dir: dir, chaos: chaos, out: out, fired: map[string]bool{}}, nil
}

// watch answers phases until ctx ends.
func (p *phases) watch(ctx context.Context) {
	for {
		entries, _ := os.ReadDir(p.dir)
		for _, e := range entries {
			name, ok := strings.CutSuffix(e.Name(), ".reached")
			if !ok || p.done(name) {
				continue
			}
			p.run(ctx, name)
			_ = os.WriteFile(filepath.Join(p.dir, name+".go"), nil, 0o644)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(300 * time.Millisecond):
		}
	}
}

func (p *phases) done(name string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.fired[name]
}

func (p *phases) run(ctx context.Context, name string) {
	p.mu.Lock()
	p.fired[name] = true
	p.mu.Unlock()
	for _, c := range p.chaos {
		if c.On != name {
			continue
		}
		p.out("   💥 phase %q: %s\n", name, c.Action)
		if err := act(ctx, c.Action, p.out); err != nil {
			p.mu.Lock()
			p.err = fmt.Errorf("%s at phase %q: %w", c.Action, name, err)
			p.mu.Unlock()
		}
	}
}

func (p *phases) error() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.err
}

// missed counts chaos steps whose phase the program never reached.
func (p *phases) missed() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for _, c := range p.chaos {
		if !p.fired[c.On] {
			n++
		}
	}
	return n
}

func act(ctx context.Context, action string, out func(string, ...any)) error {
	switch action {
	case "kill_server":
		old, err := podNames(ctx, "quest-role=connect-server")
		if err != nil {
			return err
		}
		if err := crash(ctx, "quest-role=connect-server"); err != nil {
			return err
		}
		// The program continues once the server is gone, not once it is
		// back: coming back (about a minute) is the program's problem.
		return waitGone(ctx, old)
	case "kill_executors":
		old, err := podNames(ctx, "quest-role=connect-executor")
		if err != nil {
			return err
		}
		if err := crash(ctx, "quest-role=connect-executor"); err != nil {
			return err
		}
		if err := waitGone(ctx, old); err != nil {
			return err
		}
		// The driver asks Kubernetes for replacements; the program
		// continues once they run, so the failure is the lost state, not
		// a cluster with no executors.
		out("   ⏳ waiting for replacement executors...\n")
		return waitRunning(ctx, "quest-role=connect-executor", len(old), 3*time.Minute)
	default:
		return fmt.Errorf("unknown chaos action %q", action)
	}
}

func kubectl(ctx context.Context, args ...string) (string, error) {
	cctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	out, err := exec.CommandContext(cctx, "kubectl", append([]string{"-n", Namespace}, args...)...).CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("kubectl %s: %v: %s", strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return strings.TrimSpace(string(out)), nil
}

func podNames(ctx context.Context, selector string) ([]string, error) {
	out, err := kubectl(ctx, "get", "pods", "-l", selector, "-o", "jsonpath={.items[*].metadata.name}")
	if err != nil {
		return nil, err
	}
	return strings.Fields(out), nil
}

// crash deletes pods without a grace period: their processes get SIGKILL,
// as in a node failure, so nothing shuts down cleanly (a graceful delete
// would let executors decommission and hide the lesson).
func crash(ctx context.Context, selector string) error {
	_, err := kubectl(ctx, "delete", "pods", "-l", selector, "--grace-period=0", "--force", "--wait=false")
	return err
}

func waitGone(ctx context.Context, pods []string) error {
	deadline := time.Now().Add(time.Minute)
	for {
		left := 0
		for _, p := range pods {
			if _, err := kubectl(ctx, "get", "pod", p, "-o", "name"); err == nil {
				left++
			}
		}
		if left == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%d pods still exist a minute after the crash", left)
		}
		time.Sleep(time.Second)
	}
}

func waitRunning(ctx context.Context, selector string, n int, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		out, err := kubectl(ctx, "get", "pods", "-l", selector, "--field-selector=status.phase=Running", "-o", "name")
		if err == nil && len(strings.Fields(out)) >= n {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("fewer than %d pods running after %s", n, timeout)
		}
		time.Sleep(2 * time.Second)
	}
}

// ensureServer waits until the Connect server is healthy, for runs that
// follow a boss fight which crashed it.
func ensureServer(ctx context.Context, out func(string, ...any)) error {
	deadline := time.Now().Add(5 * time.Minute)
	said := false
	for {
		state, _ := kubectl(ctx, "get", "sparkapp", "connect", "-o", "jsonpath={.status.currentState.currentStateSummary}")
		if state == "RunningHealthy" && dial("", ConnectAddr, "").OK {
			return nil
		}
		if !said {
			out("⏳ Waiting for the Spark Connect server (%s)...\n", orUnknown(state))
			said = true
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("the Spark Connect server is not healthy after 5 minutes (%s); try `make restart-connect`", orUnknown(state))
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(3 * time.Second):
		}
	}
}

func orUnknown(s string) string {
	if s == "" {
		return "state unknown"
	}
	return s
}
