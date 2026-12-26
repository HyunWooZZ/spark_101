package quest

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// TeamNamespace is where Act 5's learners submit their own applications,
// under a ResourceQuota (k8s/team-finance.yaml).
const TeamNamespace = "team-finance"

// codeDir is where the program and studio are mounted in the driver.
const codeDir = "/opt/quest"

// app submits the level's SparkApplication with Program as its main file,
// waits until it finished, and reports whether it succeeded. quest adds
// what the platform provides every team, the way a mutating admission
// policy would: the image, the lake's catalog, the event log, the code. The
// learner's manifest decides the rest: resources, executors, settings.
func (r *Runner) app(ctx context.Context, l *Level, run *Run, tag string) bool {
	ns := run.namespace()
	// A new name per run: a retained run's pods and config maps keep its
	// name, and the next run's driver would collide with them.
	level := "quest-" + strings.ToLower(l.ID)
	name := fmt.Sprintf("%s-%d", level, time.Now().Unix()%100000)
	manifest := filepath.Join(l.dir, run.Manifest)
	r.printf("▶️  Submitting %s as SparkApplication %s/%s (tag %s)\n", rel(r.Root, manifest), ns, name, tag)

	doc, err := r.appManifest(ctx, manifest, ns, name, level, run.Program, tag)
	if err != nil {
		r.printf("\n❌ %v\n", err)
		return false
	}
	if _, err := kubectlIn(ctx, ns, nil, "delete", "sparkapp", "-l", "quest/level="+level, "--wait=true", "--timeout=90s"); err != nil {
		r.printf("\n❌ removing the previous run: %v\n", err)
		return false
	}
	if err := r.appCode(ctx, ns, l, run.Program); err != nil {
		r.printf("\n❌ %v\n", err)
		return false
	}
	if out, err := kubectlIn(ctx, ns, doc, "apply", "-f", "-"); err != nil && ctx.Err() == nil {
		r.printf("\n❌ The API server refused the SparkApplication:\n%s\n", indent(out+err.Error()))
		return false
	}
	ok := r.waitApp(ctx, ns, name, run.timeLimit())
	if ctx.Err() != nil {
		// Interrupted (Ctrl+C): a running application would keep the
		// team's quota until it ends.
		r.printf("\n🧹 Interrupted: deleting SparkApplication %s/%s...\n", ns, name)
		r.stopApp(context.WithoutCancel(ctx), ns, name)
	}
	return ok
}

// appManifest reads the learner's SparkApplication and adds the platform's
// part. Settings the platform owns override the learner's.
func (r *Runner) appManifest(ctx context.Context, path, ns, name, level, program, tag string) ([]byte, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var app map[string]any
	if err := yaml.Unmarshal(b, &app); err != nil {
		return nil, fmt.Errorf("%s is not valid YAML: %w", filepath.Base(path), err)
	}
	if app["kind"] != "SparkApplication" {
		return nil, fmt.Errorf("%s must be a SparkApplication (kind: SparkApplication)", filepath.Base(path))
	}
	image, err := kubectl(ctx, "get", "sparkapp", "connect", "-o", `jsonpath={.spec.sparkConf.spark\.kubernetes\.container\.image}`)
	if err != nil || image == "" {
		return nil, fmt.Errorf("finding the lab's Spark image from the Connect server: %v (is the lab up? `quest doctor`)", err)
	}

	meta := child(app, "metadata")
	meta["name"] = name
	meta["namespace"] = ns
	child(meta, "labels")["quest/level"] = level
	spec := child(app, "spec")
	// The operator runs a Python application from pyFiles.
	delete(spec, "mainApplicationFile")
	spec["pyFiles"] = "local://" + codeDir + "/" + program
	child(spec, "runtimeVersions")["sparkVersion"] = "4.1.4"
	tol := child(spec, "applicationTolerations")
	child(tol, "restartConfig")["restartPolicy"] = "Never"
	// Keep the finished pods for kubectl logs; finished pods do not count
	// against the quota. The next run deletes the application.
	tol["resourceRetainPolicy"] = "Always"

	conf := child(spec, "sparkConf")
	for k, v := range platformConf(image, tag) {
		conf[k] = v
	}
	driver := child(child(child(spec, "driverSpec"), "podTemplateSpec"), "spec")
	driver["securityContext"] = map[string]any{"runAsUser": 185, "runAsGroup": os.Getgid()}
	driver["volumes"] = []any{
		map[string]any{"name": "quest-code", "configMap": map[string]any{"name": "quest-code"}},
		map[string]any{"name": "spark-events", "hostPath": map[string]any{"path": "/var/spark-events", "type": "Directory"}},
	}
	driver["containers"] = []any{map[string]any{
		"name": "spark-kubernetes-driver",
		"volumeMounts": []any{
			map[string]any{"name": "quest-code", "mountPath": codeDir},
			map[string]any{"name": "spark-events", "mountPath": "/var/spark-events"},
		},
	}}
	return yaml.Marshal(app)
}

// platformConf is what every team's application gets from the platform.
func platformConf(image, tag string) map[string]any {
	return map[string]any{
		"spark.kubernetes.container.image":                        image,
		"spark.kubernetes.authenticate.driver.serviceAccountName": "spark",
		"spark.kubernetes.driverEnv.QUEST_BATCH":                  "1",
		"spark.kubernetes.driverEnv.QUEST_TAG":                    tag,
		"spark.kubernetes.driverEnv.PYTHONPATH":                   codeDir,
		"spark.kubernetes.driverEnv.AWS_REGION":                   "us-east-1",
		"spark.executorEnv.AWS_REGION":                            "us-east-1",
		"spark.sql.session.timeZone":                              "UTC",
		"spark.eventLog.enabled":                                  "true",
		"spark.eventLog.dir":                                      "file:///var/spark-events",
		"spark.eventLog.compress":                                 "false",
		"spark.sql.extensions":                                    "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
		"spark.sql.defaultCatalog":                                "lake",
		"spark.sql.catalog.lake":                                  "org.apache.iceberg.spark.SparkCatalog",
		"spark.sql.catalog.lake.type":                             "rest",
		"spark.sql.catalog.lake.uri":                              "http://lakekeeper.spark.svc:8181/catalog",
		"spark.sql.catalog.lake.warehouse":                        "lake",
		"spark.sql.catalog.lake.io-impl":                          "org.apache.iceberg.aws.s3.S3FileIO",
		"spark.sql.catalog.lake.s3.endpoint":                      "http://rustfs.spark.svc:9000",
		"spark.sql.catalog.lake.s3.path-style-access":             "true",
		"spark.sql.catalog.lake.s3.access-key-id":                 "quest",
		"spark.sql.catalog.lake.s3.secret-access-key":             "questquest",
		"spark.sql.catalog.lake.client.region":                    "us-east-1",
	}
}

// appCode puts the program and studio into the ConfigMap the driver mounts.
func (r *Runner) appCode(ctx context.Context, ns string, l *Level, program string) error {
	args := []string{"create", "configmap", "quest-code",
		"--from-file=" + program + "=" + filepath.Join(l.dir, program),
		"--from-file=studio.py=" + filepath.Join(r.Root, "python", "studio", "__init__.py"),
		"--dry-run=client", "-o", "yaml"}
	cm, err := kubectlIn(ctx, ns, nil, args...)
	if err != nil {
		return fmt.Errorf("packing %s: %w", program, err)
	}
	if _, err := kubectlIn(ctx, ns, []byte(cm), "apply", "-f", "-"); err != nil {
		return fmt.Errorf("uploading %s: %w", program, err)
	}
	return nil
}

// waitApp follows the application until it finished. It stops early, with
// the reason, when the driver reports that the quota refused its executors:
// the application would otherwise wait for them until the timeout.
func (r *Runner) waitApp(ctx context.Context, ns, name string, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	driver := name + "-0-driver"
	last := ""
	nextLogCheck := time.Now().Add(20 * time.Second)
	for {
		state, _ := kubectlIn(ctx, ns, nil, "get", "sparkapp", name, "-o", "jsonpath={.status.currentState.currentStateSummary}")
		if state != last && state != "" {
			r.printf("   │ %s\n", state)
			last = state
		}
		switch state {
		case "Succeeded":
			r.driverLog(ctx, ns, driver)
			return true
		case "ResourceReleased", "TerminatedWithoutReleaseResources":
			// Polls can miss a short Succeeded: the history has it.
			history, _ := kubectlIn(ctx, ns, nil, "get", "sparkapp", name, "-o", "jsonpath={.status.stateTransitionHistory.*.currentStateSummary}")
			r.driverLog(ctx, ns, driver)
			return strings.Contains(history, "Succeeded")
		case "Failed", "SchedulingFailure", "DriverStartTimedOut", "ExecutorsStartTimedOut", "DriverEvicted", "DriverReadyTimedOut":
			r.driverLog(ctx, ns, driver)
			return false
		}
		if time.Now().After(nextLogCheck) {
			nextLogCheck = time.Now().Add(15 * time.Second)
			if log, err := kubectlIn(ctx, ns, nil, "logs", driver, "--tail=400"); err == nil && strings.Contains(log, "exceeded quota") {
				r.printf("\n❌ The namespace's ResourceQuota refuses the executor pods. From the driver's log:\n")
				for _, line := range strings.Split(log, "\n") {
					if strings.Contains(line, "exceeded quota") {
						r.printf("   │ %s\n", truncate(line, 300))
						break
					}
				}
				r.printf("   `kubectl -n %s describe resourcequota` shows what is used and what is allowed.\n", ns)
				r.stopApp(ctx, ns, name)
				return false
			}
		}
		if time.Now().After(deadline) {
			r.printf("\n❌ %s did not finish within %s (last state: %s)\n", name, timeout, orUnknown(last))
			r.driverLog(ctx, ns, driver)
			r.stopApp(ctx, ns, name)
			return false
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(3 * time.Second):
		}
	}
}

func (r *Runner) driverLog(ctx context.Context, ns, driver string) {
	log, err := kubectlIn(ctx, ns, nil, "logs", driver, "--tail=400")
	if err != nil || log == "" {
		return
	}
	lines := strings.Split(log, "\n")
	// The cause of a failure is the first exception, not the stack's end.
	for _, line := range lines {
		if strings.Contains(line, "Exception") && !strings.HasPrefix(strings.TrimSpace(line), "at ") {
			r.printf("   The driver's first error:\n   │ %s\n", truncate(line, 300))
			break
		}
	}
	r.printf("   The driver's last lines (`kubectl -n %s logs %s` has all):\n", ns, driver)
	for _, line := range lines[max(0, len(lines)-12):] {
		r.printf("   │ %s\n", truncate(line, 200))
	}
}

func (r *Runner) stopApp(ctx context.Context, ns, name string) {
	if out, err := kubectlIn(ctx, ns, nil, "delete", "sparkapp", name, "--ignore-not-found", "--wait=false"); err != nil {
		r.printf("   deleting %s: %v %s\n", name, err, out)
	}
}

// kubectlIn runs kubectl in namespace ns, with stdin if given.
func kubectlIn(ctx context.Context, ns string, stdin []byte, args ...string) (string, error) {
	cctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	cmd := exec.CommandContext(cctx, "kubectl", append([]string{"-n", ns}, args...)...)
	if stdin != nil {
		cmd.Stdin = strings.NewReader(string(stdin))
	}
	out, err := cmd.Output()
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			return strings.TrimSpace(string(ee.Stderr)), fmt.Errorf("kubectl %s: %v", args[0], err)
		}
		return "", err
	}
	return strings.TrimSpace(string(out)), nil
}

// child returns m[key] as a map, creating it if absent.
func child(m map[string]any, key string) map[string]any {
	if c, ok := m[key].(map[string]any); ok {
		return c
	}
	c := map[string]any{}
	m[key] = c
	return c
}

func indent(s string) string {
	return "   │ " + strings.ReplaceAll(strings.TrimSpace(s), "\n", "\n   │ ")
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}
