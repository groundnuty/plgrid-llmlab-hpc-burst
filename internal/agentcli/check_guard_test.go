package agentcli

// The guard of hpcburst check's code, as light as internal/modelcheck's (the owner: security is not the main issue; the agent role grants reads only, and the front's key is
// a client key). It checks, by PARSING the command's files (go/parser, never grepping), that they cannot write: the command's own file may not call a write method, may not
// use the caller's client (the field .c) for anything but handing it to modelcheck.Inspect as the Reader, imports nothing that could make another request or start a process
// (no os, os/exec, syscall, net/http, client-go, controller-runtime's client), and calls into internal/modelcheck by a short list of names; the file of the private files
// may import os and syscall for what it needs and may use of them only what the list names. A glob that matches no file FAILS: a guard over no file passes on anything. The
// runtime half is check_writes_test.go, which watches the calls on the wire. The mutants run on the real source in memory: each adds one thing, and the guard must report it.

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
)

const (
	checkGlob      = "check*.go"
	checkCommandGo = "check.go"
	checkFilesGo   = "check_files.go"
	modelcheckPkg  = "github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/modelcheck"
)

const (
	guardCommand = iota
	guardFiles
)

var (
	// checkCommandImports are what the command's own file may import.
	checkCommandImports = []string{"context", "errors", "fmt", "io", "strings", modelcheckPkg}
	// checkFilesImports are what the file of the private files may import, and checkOSNames and checkSyscallNames what it may use of os and syscall.
	checkFilesImports  = []string{"errors", "fmt", "io", "os", "strings", "syscall", "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/hubfiles"}
	checkOSNames       = []string{"OpenFile", "O_RDONLY", "Getuid", "File"}
	checkSyscallNames  = []string{"O_NONBLOCK", "Stat_t"}
	checkWriteMethods  = []string{"Create", "Update", "Patch", "Delete", "DeleteAllOf", "Apply"}
	checkNamedImports  = []string{"os/exec", "syscall", "net", "net/http", "k8s.io/client-go", "sigs.k8s.io/controller-runtime", "plugin", "unsafe", "reflect"}
	checkModelcheckUse = []string{"Inspect", "Inspection", "HubTemplates", "Report", "ErrManaged", "ErrUsage", "VerdictPass", "VerdictFail", "CheckFront", "CheckName",
		"CheckResult", "CheckTimeout"}
)

// globNonTest is the non-test files that match pattern, and an error for a pattern that matches none.
func globNonTest(pattern string) ([]string, error) {
	m, err := filepath.Glob(pattern)
	if err != nil {
		return nil, err
	}
	var files []string
	for _, f := range m {
		if !strings.HasSuffix(f, "_test.go") {
			files = append(files, f)
		}
	}
	if len(files) == 0 {
		return nil, fmt.Errorf("the glob %s matches no file, so the guard covers nothing", pattern)
	}
	return files, nil
}

// guardCheckSource reports what is wrong with one of the command's files, as problems in words: nothing for a file that holds what it should.
func guardCheckSource(name string, src []byte, kind int) []string {
	var out []string
	add := func(format string, a ...any) { out = append(out, name+": "+fmt.Sprintf(format, a...)) }
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, name, src, parser.ParseComments)
	if err != nil {
		return []string{name + ": does not parse: " + err.Error()}
	}
	allowed := checkCommandImports
	if kind == guardFiles {
		allowed = checkFilesImports
	}
	local := map[string]string{} // the name an import is used under -> its path
	for _, im := range f.Imports {
		ip, _ := strconv.Unquote(im.Path.Value)
		switch {
		case im.Name != nil && im.Name.Name == ".":
			add("dot-imports %s, which hides the names it brings", ip)
		case kind == guardFiles && slices.Contains(checkFilesImports, ip):
		case slices.ContainsFunc(checkNamedImports, func(n string) bool { return ip == n || strings.HasPrefix(ip, n+"/") }):
			add("imports %s, which no file of the command may", ip)
		case !slices.Contains(allowed, ip):
			add("imports %s, which is not on the list of what this file may import", ip)
		}
		n := path.Base(ip)
		if im.Name != nil {
			n = im.Name.Name
		}
		local[n] = ip
	}
	nameOf := func(p string) string {
		for n, ip := range local {
			if ip == p {
				return n
			}
		}
		return ""
	}
	modelcheckName, osName, syscallName := nameOf(modelcheckPkg), nameOf("os"), nameOf("syscall")

	// The selector .c, the caller's client, may be the value of the Reader member of a modelcheck.Inspection literal, and nothing else.
	okC := map[*ast.SelectorExpr]bool{}
	ast.Inspect(f, func(n ast.Node) bool {
		if cl, ok := n.(*ast.CompositeLit); ok && modelcheckName != "" && exprStr(cl.Type) == modelcheckName+".Inspection" {
			for _, e := range cl.Elts {
				if kv, ok := e.(*ast.KeyValueExpr); ok && exprStr(kv.Key) == "Reader" {
					if sel, ok := kv.Value.(*ast.SelectorExpr); ok && sel.Sel.Name == "c" {
						okC[sel] = true
					}
				}
			}
		}
		return true
	})
	ast.Inspect(f, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.SelectorExpr:
			if slices.Contains(checkWriteMethods, x.Sel.Name) {
				add("uses .%s, a method that changes the API", x.Sel.Name)
			}
			if x.Sel.Name == "c" && !okC[x] {
				add("uses .c, the caller's client, other than as the Reader handed to modelcheck.Inspection")
			}
			// The command connects by connectNoProgram, which refuses a kubeconfig that runs a program for its credentials: never by connect, which allows one.
			if kind == guardCommand && x.Sel.Name == "connect" {
				add("uses .connect, the credential path that allows a program, where hpcburst check starts no process: it connects by .connectNoProgram")
			}
			if id, ok := x.X.(*ast.Ident); ok {
				switch {
				case modelcheckName != "" && id.Name == modelcheckName && !slices.Contains(checkModelcheckUse, x.Sel.Name):
					add("uses %s.%s, which is not on the list of what the command may call of internal/modelcheck", id.Name, x.Sel.Name)
				case osName != "" && id.Name == osName && !slices.Contains(checkOSNames, x.Sel.Name):
					add("uses %s.%s, which is more than reading a private file", id.Name, x.Sel.Name)
				case syscallName != "" && id.Name == syscallName && !slices.Contains(checkSyscallNames, x.Sel.Name):
					add("uses %s.%s, which is more than the file's mode and owner", id.Name, x.Sel.Name)
				}
			}
		case *ast.CallExpr:
			if sel, ok := x.Fun.(*ast.SelectorExpr); ok && (sel.Sel.Name == "Status" || sel.Sel.Name == "SubResource") {
				add("calls .%s(), which opens a sub-resource's client", sel.Sel.Name)
			}
		case *ast.TypeAssertExpr:
			// The file of the private files reads a file's owner from its Sys(): that assertion, and no other, is allowed there.
			if x.Type != nil && !(kind == guardFiles && syscallName != "" && exprStr(x.Type) == "*"+syscallName+".Stat_t") {
				add("asserts a type (%s), so that the Reader could be turned into something wider", exprStr(x.Type))
			}
		}
		return true
	})
	if kind == guardCommand && modelcheckName == "" {
		add("does not import internal/modelcheck, so it is not the command's file the guard is for")
	}
	sort.Strings(out)
	return slices.Compact(out)
}

// exprStr is an expression as the guard compares it.
func exprStr(e ast.Expr) string {
	switch x := e.(type) {
	case *ast.Ident:
		return x.Name
	case *ast.SelectorExpr:
		return exprStr(x.X) + "." + x.Sel.Name
	case *ast.StarExpr:
		return "*" + exprStr(x.X)
	}
	return "?"
}

// checkFiles are the command's files the guard covers: every non-test check*.go, which must include both of the two files it knows; a glob that finds none fails.
func checkFiles(t *testing.T) map[string]int {
	t.Helper()
	files, err := globNonTest(checkGlob)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]int{}
	for _, f := range files {
		out[f] = guardCommand
		if f == checkFilesGo {
			out[f] = guardFiles
		}
	}
	for _, need := range []string{checkCommandGo, checkFilesGo} {
		if _, ok := out[need]; !ok {
			t.Fatalf("%s is not among the files the guard covers: %v", need, files)
		}
	}
	return out
}

func TestCheckFilesCannotWrite(t *testing.T) {
	for f, kind := range checkFiles(t) {
		src, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range guardCheckSource(f, src, kind) {
			t.Error(p)
		}
	}
}

func TestTheCheckGuardsGlobFailsWhenItMatchesNoFile(t *testing.T) {
	if _, err := globNonTest("no-such-file-*.go"); err == nil {
		t.Errorf("a glob that matches no file is not an error")
	}
	if _, err := globNonTest("check_guard_test.go"); err == nil {
		t.Errorf("a glob that matches only a test file is not an error")
	}
}

// Each mutant of the real source is reported with what it adds, and the unmutated source is not.
func TestTheCheckGuardSeesWhatItIsMeantToSee(t *testing.T) {
	files := checkFiles(t)
	read := func(f string) string {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	for f, kind := range files {
		if base := guardCheckSource(f, []byte(read(f)), kind); len(base) != 0 {
			t.Fatalf("the unmutated %s is reported, so no mutant's report shows anything: %v", f, base)
		}
	}
	for _, m := range []struct {
		name, file, anchor, edit, want string
	}{
		{"a Delete on the caller's client", checkCommandGo, "", "\nfunc mutantDelete(cl *caller) { _ = cl.c.Delete(nil, nil) }\n", "uses .Delete, a method that changes the API"},
		{"the caller's client used for more than the hand-over", checkCommandGo, "", "\nfunc mutantC(cl *caller) { _ = cl.c }\n", "uses .c, the caller's client, other than as the Reader"},
		{"an Update", checkCommandGo, "", "\nfunc mutantUpdate(cl *caller) { cl.c.Update(nil, nil) }\n", "uses .Update, a method that changes the API"},
		{"a Patch", checkCommandGo, "", "\nfunc mutantPatch(cl *caller) { cl.c.Patch(nil, nil, nil) }\n", "uses .Patch, a method that changes the API"},
		{"a Create", checkCommandGo, "", "\nfunc mutantCreate(cl *caller) { cl.c.Create(nil, nil) }\n", "uses .Create, a method that changes the API"},
		{"a status update", checkCommandGo, "", "\nfunc mutantStatus(cl *caller) { cl.c.Status() }\n", "calls .Status(), which opens a sub-resource's client"},
		{"the credential path that allows a program", checkCommandGo, "", "\nfunc mutantConnect(rt *cli) { rt.connect(nil, \"\", nil) }\n", "uses .connect, the credential path that allows a program"},
		{"a type assertion", checkCommandGo, "", "\nfunc mutantAssert(x any) { _ = x.(int) }\n", "asserts a type"},
		{"os/exec", checkCommandGo, "\n// cmdCheck is", "\nimport _ \"os/exec\"\n", "imports os/exec, which no file of the command may"},
		{"net/http", checkCommandGo, "\n// cmdCheck is", "\nimport _ \"net/http\"\n", "imports net/http, which no file of the command may"},
		{"os in the command's own file", checkCommandGo, "\n// cmdCheck is", "\nimport _ \"os\"\n", "imports os, which is not on the list"},
		{"the REST client of client-go", checkCommandGo, "\n// cmdCheck is", "\nimport _ \"k8s.io/client-go/rest\"\n", "imports k8s.io/client-go/rest, which no file of the command may"},
		{"controller-runtime's client", checkCommandGo, "\n// cmdCheck is", "\nimport _ \"sigs.k8s.io/controller-runtime/pkg/client\"\n", "imports sigs.k8s.io/controller-runtime/pkg/client, which no file of the command may"},
		{"a call of the attach world's constructor", checkCommandGo, "", "\nfunc mutantWorld() { modelcheck.NewAttach(modelcheck.AttachConfig{}) }\n", "uses modelcheck.NewAttach, which is not on the list"},
		{"a call of the attach world with a Reader", checkCommandGo, "", "\nfunc mutantRun() { modelcheck.RunAttach(nil, nil, modelcheck.Settings{}, modelcheck.AttachIDs{}) }\n", "uses modelcheck.RunAttach, which is not on the list"},
		{"os.Remove in the private files", checkFilesGo, "", "\nfunc mutantRemove() { os.Remove(\"x\") }\n", "uses os.Remove, which is more than reading a private file"},
		{"os.WriteFile in the private files", checkFilesGo, "", "\nfunc mutantWrite() { os.WriteFile(\"x\", nil, 0) }\n", "uses os.WriteFile, which is more than reading a private file"},
		{"syscall.Exec in the private files", checkFilesGo, "", "\nfunc mutantExec() { syscall.Exec(\"x\", nil, nil) }\n", "uses syscall.Exec, which is more than the file's mode and owner"},
		{"os/exec in the private files", checkFilesGo, "\n// maxPrivateFile bounds", "\nimport _ \"os/exec\"\n", "imports os/exec, which no file of the command may"},
		{"net/http in the private files", checkFilesGo, "\n// maxPrivateFile bounds", "\nimport _ \"net/http\"\n", "imports net/http, which no file of the command may"},
		{"a type assertion in the private files that is not the owner's", checkFilesGo, "", "\nfunc mutantAssert(x any) { _ = x.(int) }\n", "asserts a type (int)"},
		{"a Delete in the private files", checkFilesGo, "", "\nfunc mutantDelete(c interface{ Delete() }) { c.Delete() }\n", "uses .Delete, a method that changes the API"},
	} {
		t.Run(m.name, func(t *testing.T) {
			src := read(m.file)
			if strings.HasPrefix(strings.TrimSpace(m.edit), "import ") {
				if strings.Count(src, m.anchor) != 1 {
					t.Fatalf("the anchor %q occurs %d times in %s", m.anchor, strings.Count(src, m.anchor), m.file)
				}
				src = strings.Replace(src, m.anchor, m.edit+m.anchor, 1)
			} else {
				src += m.edit
			}
			got := guardCheckSource(m.file, []byte(src), files[m.file])
			if !slices.ContainsFunc(got, func(p string) bool { return strings.Contains(p, m.want) }) {
				t.Errorf("the mutant %q is not reported with %q:\n%s", m.name, m.want, strings.Join(got, "\n"))
			}
		})
	}
}
