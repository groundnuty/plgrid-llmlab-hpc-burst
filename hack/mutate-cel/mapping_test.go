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

// The repository's own table: every rule in config/crd has a row naming tests of api/v1alpha1/e2e. This is the check
// hack/check.sh runs; it is here too, so go test fails on a missing row as well.
func TestTheRepositorysTableMapsEveryRule(t *testing.T) {
	root := filepath.Join("..", "..")
	crds, err := load(filepath.Join(root, "config", "crd"))
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, r := range rules(crds) {
		ids = append(ids, r.id)
	}
	script, err := os.ReadFile(filepath.Join(root, "hack", "mutate-cel.sh"))
	if err != nil {
		t.Fatal(err)
	}
	rows, err := tableOf(string(script))
	if err != nil {
		t.Fatal(err)
	}
	tests, err := testsIn(filepath.Join(root, "api", "v1alpha1", "e2e"))
	if err != nil {
		t.Fatal(err)
	}
	if len(ids) == 0 || len(rows) == 0 || len(tests) == 0 {
		t.Fatalf("read %d rules, %d rows, %d tests: the check would prove nothing", len(ids), len(rows), len(tests))
	}
	for _, p := range checkMapping(ids, rows, tests) {
		t.Error(p)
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
