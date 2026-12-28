package main

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// The table check reports every problem in one pass: two unmapped rules, a stale row, a duplicate, a bad pattern and an
// unknown test, all at once, each by name.
func TestCheckMappingListsEveryProblemInOnePass(t *testing.T) {
	rules := []string{"a:$.spec#0", "a:$.spec#1", "b:$.spec#0", "c:$.spec#0"}
	rows := []string{
		"a:$.spec#0|^TestA$",
		"a:$.spec#0|^TestA$",            // duplicate
		"b:$.spec#0|^TestB$|^TestGone$", // one unknown test
		"c:$.spec#0|TestC",              // not anchored
		"z:$.spec#0|^TestA$",            // no such rule
	}
	tests := map[string]bool{"TestA": true, "TestB": true, "TestC": true}
	got := checkMapping(rules, rows, tests)
	want := []string{
		`BAD PATTERN c:$.spec#0: "TestC" is not an anchored test name (^TestName$)`,
		"DUPLICATE a:$.spec#0: the table has more than one row for this rule",
		"STALE     z:$.spec#0: the table names a rule that is not in config/crd",
		"UNKNOWN TEST b:$.spec#0: TestGone is not a test of api/v1alpha1/e2e",
		"UNMAPPED  a:$.spec#1: no test is named for this rule in hack/mutate-cel.sh",
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("problems:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if p := checkMapping([]string{"a:$.spec#0"}, []string{"a:$.spec#0|^TestA$|^TestB$"}, tests); len(p) != 0 {
		t.Errorf("a full, correct table reports %v, want nothing", p)
	}
}

// The repository's own table, through the command hack/check.sh runs: every rule in config/crd has a row naming tests of
// api/v1alpha1/e2e. So go test fails on a missing row too.
func TestTheRepositorysTableMapsEveryRule(t *testing.T) {
	root := filepath.Join("..", "..")
	crd, script, e2e := filepath.Join(root, "config", "crd"), filepath.Join(root, "hack", "mutate-cel.sh"), filepath.Join(root, "api", "v1alpha1", "e2e")
	problems, n, err := mappingProblems(crd, script, e2e)
	if err != nil {
		t.Fatal(err)
	}
	if n == 0 {
		t.Fatal("read no rules: the check would prove nothing")
	}
	for _, p := range problems {
		t.Error(p)
	}
	if err := run([]string{"check-mapping", crd, script, e2e}); err != nil {
		t.Errorf("mutate-cel check-mapping on the repository: %v", err)
	}
}

// The command on fixtures: a table whose rows name tests go test would not run fails, naming each. The e2e directory
// declares tests the ways go test accepts them (a named or unnamed *testing.T, testing imported under another name) and
// functions it doesn't run: one in a comment, one in a file a build constraint excludes, a lower-case helper, one with a
// result.
func TestCheckMappingOnFixtures(t *testing.T) {
	crd := writeFixture(t) // widgets:$.spec#0, widgets:$.spec#1, widgets:$.spec.list[]#0
	e2e := t.TempDir()
	files := map[string]string{
		"a_test.go": "package e2e\n\nimport \"testing\"\n\nfunc TestA(t *testing.T) {}\nfunc TestB(*testing.T)  {}\n\n/*\nfunc TestGone(t *testing.T) {}\n*/\n\nfunc Testhelper(t *testing.T) {}\nfunc TestWithResult(t *testing.T) int { return 0 }\n",
		"b_test.go": "package e2e\n\nimport tst \"testing\"\n\nfunc TestAliased(x *tst.T) {}\n",
		"c_test.go": "//go:build ignore\n\npackage e2e\n\nimport \"testing\"\n\nfunc TestIgnored(t *testing.T) {}\n",
	}
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(e2e, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	tests, err := testsIn(e2e)
	if err != nil {
		t.Fatal(err)
	}
	if want := map[string]bool{"TestA": true, "TestB": true, "TestAliased": true}; !reflect.DeepEqual(tests, want) {
		t.Errorf("tests %v, want %v", tests, want)
	}
	write := func(rows ...string) string {
		path := filepath.Join(t.TempDir(), "mutate-cel.sh")
		body := "#!/bin/sh\n" + tableStart + "\n" + strings.Join(rows, "\n") + "\n" + tableEnd + "\n)\n"
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		return path
	}
	good := write("widgets:$.spec#0|^TestA$", "widgets:$.spec#1|^TestB$|^TestAliased$", "widgets:$.spec.list[]#0|^TestA$")
	if err := run([]string{"check-mapping", crd, good, e2e}); err != nil {
		t.Errorf("a correct table: %v", err)
	}
	bad := write("widgets:$.spec#0|^TestGone$|^TestIgnored$", "widgets:$.spec#1|^Testhelper$|^TestWithResult$")
	if err := run([]string{"check-mapping", crd, bad, e2e}); err == nil {
		t.Error("a table naming tests go test doesn't run: the command passed")
	}
	problems, _, err := mappingProblems(crd, bad, e2e)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		`BAD PATTERN widgets:$.spec#1: "^Testhelper$" is not an anchored test name (^TestName$)`,
		"UNKNOWN TEST widgets:$.spec#0: TestGone is not a test of api/v1alpha1/e2e",
		"UNKNOWN TEST widgets:$.spec#0: TestIgnored is not a test of api/v1alpha1/e2e",
		"UNKNOWN TEST widgets:$.spec#1: TestWithResult is not a test of api/v1alpha1/e2e",
		"UNMAPPED  widgets:$.spec.list[]#0: no test is named for this rule in hack/mutate-cel.sh",
	}
	if !reflect.DeepEqual(problems, want) {
		t.Errorf("problems:\n%s\nwant:\n%s", strings.Join(problems, "\n"), strings.Join(want, "\n"))
	}
}

// tableOf finds the rows between the table's opening and closing lines, and refuses a script with no table or an
// unclosed one.
func TestTableOfReadsTheHeredoc(t *testing.T) {
	rows, err := tableOf("x\n" + tableStart + "\na|^TestA$\n\nb|^TestB$\n" + tableEnd + "\n)\n")
	if err != nil || !reflect.DeepEqual(rows, []string{"a|^TestA$", "b|^TestB$"}) {
		t.Errorf("rows %v, error %v", rows, err)
	}
	if _, err := tableOf("no table here"); err == nil {
		t.Error("a script with no table: no error")
	}
	if _, err := tableOf(tableStart + "\na|^TestA$\n"); err == nil {
		t.Error("an unclosed table: no error")
	}
}

// testsIn follows go test's own rule for the forms its first version missed: testing dot-imported, imported twice, or
// with a raw-string path; an empty result list; and a TestMain that takes a *testing.T (a test), unlike the one that
// takes a *testing.M (the suite's entry point).
func TestTestsInFollowsGoTestsRule(t *testing.T) {
	for _, c := range []struct {
		name, body string
		want       map[string]bool
	}{
		{"a dot import", "package e2e\n\nimport . \"testing\"\n\nfunc TestDot(t *T) {}\n", map[string]bool{"TestDot": true}},
		{"testing imported twice", "package e2e\n\nimport (\n\t\"testing\"\n\ttst \"testing\"\n)\n\nfunc TestDefault(t *testing.T) {}\nfunc TestAliased(t *tst.T)     {}\n", map[string]bool{"TestDefault": true, "TestAliased": true}},
		{"testing and a blank import of it", "package e2e\n\nimport (\n\t\"testing\"\n\t_ \"testing\"\n)\n\nfunc TestDefault(t *testing.T) {}\n", map[string]bool{"TestDefault": true}},
		{"a raw-string import path", "package e2e\n\nimport `testing`\n\nfunc TestRaw(t *testing.T) {}\n", map[string]bool{"TestRaw": true}},
		{"an empty result list", "package e2e\n\nimport \"testing\"\n\nfunc TestEmptyResult(t *testing.T) () {}\n", map[string]bool{"TestEmptyResult": true}},
		{"TestMain taking a *testing.T", "package e2e\n\nimport \"testing\"\n\nfunc TestMain(t *testing.T) {}\n", map[string]bool{"TestMain": true}},
		{"TestMain taking a *testing.M", "package e2e\n\nimport \"testing\"\n\nfunc TestMain(m *testing.M) {}\nfunc TestA(t *testing.T)     {}\n", map[string]bool{"TestA": true}},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "a_test.go"), []byte(c.body), 0o644); err != nil {
				t.Fatal(err)
			}
			got, err := testsIn(dir)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, c.want) {
				t.Errorf("tests %v, want %v", got, c.want)
			}
		})
	}
	if p := checkMapping([]string{"a:$.spec#0"}, []string{"a:$.spec#0|^TestMain$"}, map[string]bool{"TestMain": true}); len(p) != 0 {
		t.Errorf("a row naming a TestMain that takes a *testing.T: %v, want it accepted", p)
	}
}
