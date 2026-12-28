package main

import (
	"fmt"
	"go/ast"
	"go/build"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// The table check (mutate-cel check-mapping): every CEL rule in the manifests has a row in hack/mutate-cel.sh's table,
// every row names a rule that exists, and every test a row names is a top-level test of the e2e package. It needs no
// control plane and no e2e build, so it runs in every CI run (hack/check.sh), not only when the full mutation run does:
// a new rule can't merge without its row. Every problem is reported in one pass.

const (
	tableStart = "table=$(cat <<'TABLE'"
	tableEnd   = "TABLE"
)

// isTestName reports whether go test runs a function of that name as a test: "Test", or "Test" followed by a rune that
// is not a lower-case letter (cmd/go's isTest). TestMain is one too when it takes a *testing.T; the TestMain that takes
// a *testing.M is the suite's entry point, and testsIn's parameter check leaves it out.
func isTestName(name string) bool {
	if !strings.HasPrefix(name, "Test") {
		return false
	}
	if len(name) == len("Test") {
		return true
	}
	r, _ := utf8.DecodeRuneInString(name[len("Test"):])
	return !unicode.IsLower(r)
}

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

// testsIn returns the top-level tests of the package in dir, as go test finds them: the test files go/build selects
// for this platform and its default build tags (a file a build constraint excludes doesn't count), parsed, so a test in a
// comment or a string doesn't count either; a function counts when it is a test by name (isTestName), has no receiver,
// no type parameters, no results and one parameter of type *testing.T, under whatever name the file imports testing as.
func testsIn(dir string) (map[string]bool, error) {
	pkg, err := build.Default.ImportDir(dir, 0)
	if err != nil {
		return nil, fmt.Errorf("read the package in %s: %w", dir, err)
	}
	files := append(append([]string(nil), pkg.TestGoFiles...), pkg.XTestGoFiles...)
	if len(files) == 0 {
		return nil, fmt.Errorf("no test files in %s", dir)
	}
	out := map[string]bool{}
	fset := token.NewFileSet()
	for _, name := range files {
		f, err := parser.ParseFile(fset, filepath.Join(dir, name), nil, parser.SkipObjectResolution)
		if err != nil {
			return nil, err
		}
		// Every name the file imports testing under (it may import it more than once), and whether it dot-imports it.
		names, dot := map[string]bool{}, false
		for _, imp := range f.Imports {
			path, err := strconv.Unquote(imp.Path.Value)
			if err != nil || path != "testing" {
				continue
			}
			switch {
			case imp.Name == nil:
				names["testing"] = true
			case imp.Name.Name == ".":
				dot = true
			case imp.Name.Name != "_":
				names[imp.Name.Name] = true
			}
		}
		if len(names) == 0 && !dot {
			continue
		}
		for _, d := range f.Decls {
			fn, ok := d.(*ast.FuncDecl)
			if !ok || fn.Recv != nil || fn.Type.TypeParams != nil || fn.Type.Results.NumFields() != 0 || !isTestName(fn.Name.Name) {
				continue
			}
			ps := fn.Type.Params.List
			if len(ps) != 1 || len(ps[0].Names) > 1 {
				continue
			}
			star, ok := ps[0].Type.(*ast.StarExpr)
			if !ok {
				continue
			}
			switch x := star.X.(type) {
			case *ast.SelectorExpr: // *testing.T, under any name testing is imported as
				if id, ok := x.X.(*ast.Ident); ok && names[id.Name] && x.Sel.Name == "T" {
					out[fn.Name.Name] = true
				}
			case *ast.Ident: // *T, with testing dot-imported
				if dot && x.Name == "T" {
					out[fn.Name.Name] = true
				}
			}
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
			name, anchored := strings.CutPrefix(alt, "^")
			name, closed := strings.CutSuffix(name, "$")
			switch {
			case !anchored || !closed || !token.IsIdentifier(name) || !isTestName(name):
				problems = append(problems, fmt.Sprintf("BAD PATTERN %s: %q is not an anchored test name (^TestName$)", id, alt))
			case !tests[name]:
				problems = append(problems, fmt.Sprintf("UNKNOWN TEST %s: %s is not a test of api/v1alpha1/e2e", id, name))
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

// mappingProblems runs the whole check on the files: the rules of the manifests in crdDir, the table of script, the
// tests of e2eDir. It returns the problems and how many rules it read.
func mappingProblems(crdDir, script, e2eDir string) (problems []string, nRules int, err error) {
	crds, err := load(crdDir)
	if err != nil {
		return nil, 0, err
	}
	var ids []string
	for _, r := range rules(crds) {
		ids = append(ids, r.id)
	}
	text, err := os.ReadFile(script)
	if err != nil {
		return nil, 0, err
	}
	rows, err := tableOf(string(text))
	if err != nil {
		return nil, 0, err
	}
	tests, err := testsIn(e2eDir)
	if err != nil {
		return nil, 0, err
	}
	return checkMapping(ids, rows, tests), len(ids), nil
}

// checkMappingCmd is "mutate-cel check-mapping CRDDIR SCRIPT E2EDIR": it prints every problem to stderr and fails when
// there is one.
func checkMappingCmd(crdDir, script, e2eDir string) error {
	problems, n, err := mappingProblems(crdDir, script, e2eDir)
	if err != nil {
		return err
	}
	for _, p := range problems {
		fmt.Fprintln(os.Stderr, p)
	}
	if len(problems) > 0 {
		return fmt.Errorf("%d problems in the table of %s (%d rules in %s)", len(problems), script, n, crdDir)
	}
	fmt.Printf("mutate-cel: %d rules, each mapped to tests that exist\n", n)
	return nil
}
