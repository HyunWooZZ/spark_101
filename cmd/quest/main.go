// quest is the learner's companion in the terminal.
//
//	quest doctor          diagnose the lab environment
//
// status, show, check, hint, pledge, reset, and save come with the first
// level, adapted from Kafka Quest.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"spark101/internal/quest"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "quest:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	root, err := findRoot()
	if err != nil {
		return err
	}
	cmd := "doctor"
	if len(args) > 0 {
		cmd = args[0]
	}
	switch cmd {
	case "doctor":
		return doctor(root)
	default:
		return fmt.Errorf("unknown command %q (doctor; the other commands come with the first level)", cmd)
	}
}

func doctor(root string) error {
	ok := true
	for _, c := range quest.Doctor(context.Background(), root) {
		mark := "✅"
		if !c.OK {
			mark, ok = "❌", false
		}
		fmt.Printf("%s %-22s %s\n", mark, c.Name, c.Detail)
		if !c.OK && c.Fix != "" {
			fmt.Printf("   ↳ %s\n", c.Fix)
		}
	}
	if !ok {
		return errors.New("some checks failed")
	}
	fmt.Println("\nAll good. Happy questing.")
	return nil
}

func findRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "k8s", "spark-connect.yaml")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", errors.New("run quest inside the Spark Quest repository (k8s/spark-connect.yaml not found)")
		}
		dir = parent
	}
}
