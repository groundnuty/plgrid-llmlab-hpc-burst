package main

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

// The table check (mutate-cel check-mapping): every CEL rule in the manifests has a row in hack/mutate-cel.sh's table,
// every row names a rule that exists, and every test a row names is a top-level test of the e2e package. It needs no
// control plane and no e2e build, so it runs in every CI run (hack/check.sh), not only when the full mutation run does:
// a new rule can't merge without its row. Every problem is reported in one pass.

const (
	tableStart = "table=$(cat <<'TABLE'"
	tableEnd   = "TABLE"
)

var (
	// rowTest is one alternative of a row's pattern: an anchored top-level test name.
	rowTest = regexp.MustCompile(`^\^(Test[A-Za-z0-9_]+)\$$`)
	// testFunc is a top-level test of a Go test file.
	testFunc = regexp.MustCompile(`(?m)^func (Test[A-Za-z0-9_]+)\(t \*testing\.T\)`)
)

// tableOf returns the rows of the table in the script's text: "id|pattern" lines between tableStart and tableEnd.
func tableOf(script string) ([]string, error) {
	lines := strings.Split(script, "\n")
	start := -1
	for i, l := range lines {
		if l == tableStart {
			start = i + 1
			break
		}
	}
	if start < 0 {
		return nil, fmt.Errorf("no line %q in the script", tableStart)
	}
	for i := start; i < len(lines); i++ {
		if lines[i] == tableEnd {
			var rows []string
			for _, r := range lines[start:i] {
				if strings.TrimSpace(r) != "" {
					rows = append(rows, r)
				}
			}
			return rows, nil
		}
	}
	return nil, fmt.Errorf("the table opened by %q is never closed by a line %q", tableStart, tableEnd)
}

// testsIn returns the top-level test names of the Go test files in dir.
func testsIn(dir string) (map[string]bool, error) {
	files, err := filepath.Glob(filepath.Join(dir, "*_test.go"))
	if err != nil {
		return nil, err
	}
	if len(files) == 0 {
		return nil, fmt.Errorf("no test files in %s", dir)
	}
	out := map[string]bool{}
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			return nil, err
		}
		for _, m := range testFunc.FindAllStringSubmatch(string(b), -1) {
			out[m[1]] = true
		}
	}
	return out, nil
}

// checkMapping returns every problem with the table, one line each, sorted: a rule with no row (UNMAPPED), a row for
// no rule (STALE), a row repeated (DUPLICATE), a pattern that is not anchored test names (BAD PATTERN), and a test that
// the e2e package does not define (UNKNOWN TEST). No problems: an empty list.
func checkMapping(ruleIDs []string, rows []string, tests map[string]bool) []string {
	var problems []string
	rules := map[string]bool{}
	for _, id := range ruleIDs {
		rules[id] = true
	}
	mapped := map[string]bool{}
	for _, row := range rows {
		id, pattern, ok := strings.Cut(row, "|")
		if !ok || id == "" {
			problems = append(problems, fmt.Sprintf("BAD ROW   %q: want rule-id|^TestName$[|^TestName$...]", row))
			continue
		}
		if mapped[id] {
			problems = append(problems, fmt.Sprintf("DUPLICATE %s: the table has more than one row for this rule", id))
		}
		mapped[id] = true
		if !rules[id] {
			problems = append(problems, fmt.Sprintf("STALE     %s: the table names a rule that is not in config/crd", id))
		}
		for _, alt := range strings.Split(pattern, "|") {
			m := rowTest.FindStringSubmatch(alt)
			switch {
			case m == nil:
				problems = append(problems, fmt.Sprintf("BAD PATTERN %s: %q is not an anchored test name (^TestName$)", id, alt))
			case !tests[m[1]]:
				problems = append(problems, fmt.Sprintf("UNKNOWN TEST %s: %s is not a test of api/v1alpha1/e2e", id, m[1]))
			}
		}
	}
	for _, id := range ruleIDs {
		if !mapped[id] {
			problems = append(problems, fmt.Sprintf("UNMAPPED  %s: no test is named for this rule in hack/mutate-cel.sh", id))
		}
	}
	sort.Strings(problems)
	return problems
}

// checkMappingCmd is "mutate-cel check-mapping CRDDIR SCRIPT E2EDIR".
func checkMappingCmd(crdDir, script, e2eDir string) error {
	crds, err := load(crdDir)
	if err != nil {
		return err
	}
	var ids []string
	for _, r := range rules(crds) {
		ids = append(ids, r.id)
	}
	text, err := os.ReadFile(script)
	if err != nil {
		return err
	}
	rows, err := tableOf(string(text))
	if err != nil {
		return err
	}
	tests, err := testsIn(e2eDir)
	if err != nil {
		return err
	}
	problems := checkMapping(ids, rows, tests)
	for _, p := range problems {
		fmt.Fprintln(os.Stderr, p)
	}
	if len(problems) > 0 {
		return fmt.Errorf("%d problems in the table of %s (%d rules in %s)", len(problems), script, len(ids), crdDir)
	}
	fmt.Printf("mutate-cel: %d rules, each mapped to tests that exist\n", len(ids))
	return nil
}
