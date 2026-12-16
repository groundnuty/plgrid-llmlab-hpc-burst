package alpha

// The guard of the attach-mode world: the files of sanomodel_attach*.go are PARSED (go/parser, never grepped) and may not write to the service, start a
// process, hold a client wider than client.Reader, post anywhere but /v1/chat/completions, or import anything outside the list below. The rules are rules of
// the syntax tree, so a write method called through an interface, a type assertion to client.Client, or an import under another name is found as the
// call, the selector or the path it is.
//
// The mutants of the guard run on the real source in memory (attachGuardMutants): each adds one thing to it, and the guard must report that thing, while the
// unmutated source reports nothing. A guard that reports nothing on the real files proves nothing without them.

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

// attachAllowedImports are the packages the attach files may import: the standard library's parts that read and format, an HTTP client, the Kubernetes
// types and the Reader's client, and the framework's API types. The list is an allow-list, so a package that can write, start a process or open a shell is
// refused without being named; the named ones below are the reasons the list exists.
var attachAllowedImports = []string{
	"bufio", "context", "encoding/json", "errors", "fmt", "io", "net/http", "net/url", "regexp", "strconv", "strings", "sync", "time",
	"k8s.io/api/apps/v1",
	"k8s.io/apimachinery/pkg/runtime",
	"k8s.io/client-go/tools/clientcmd",
	"sigs.k8s.io/controller-runtime/pkg/client",
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1",
}

// attachNamedImports are what the brief names as never imported: the launcher, Slurm and the rehearsal stack, os/exec and ssh.
var attachNamedImports = []string{
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/launcher", "github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/slurm",
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/rehearsal", "os/exec", "golang.org/x/crypto/ssh",
}

// attachWriteMethods are the methods of controller-runtime's client that change the API, and of its sub-resource client.
var attachWriteMethods = []string{"Create", "Update", "Patch", "Delete", "DeleteAllOf", "Apply"}

// attachClientNames are the names of the client package that the attach files may use: the Reader, its constructor and options, and the types a Get and a
// List take. client.Client, client.Writer, client.StatusClient, client.SubResourceClient, client.WithWatch and the rest are not among them.
var attachClientNames = []string{"Reader", "New", "Options", "InNamespace", "MatchingLabels", "ObjectKey", "Object"}

// attachWorldFields are the types the world's fields may have.
var attachWorldFields = []string{
	"client.Reader", "*http.Client", "string", "func(format string, args ...any)", "v1alpha1.ModelDeployment", "v1alpha1.Instance", "sync.Mutex", "[]http.Header",
}

// attachWorldMethods are the methods the world must have: the seam of the sequencer and the one its attach-mode adds. A guard over a file that holds none of
// them would pass on a file that was emptied.
var attachWorldMethods = []string{"Start", "Chat", "Stream", "Record", "KVCacheTokens", "InstanceThroughput", "LoggedKV", "Staging", "End", "Attribution", "Attached"}

func exprString(e ast.Expr) string {
	switch x := e.(type) {
	case *ast.Ident:
		return x.Name
	case *ast.SelectorExpr:
		return exprString(x.X) + "." + x.Sel.Name
	case *ast.StarExpr:
		return "*" + exprString(x.X)
	case *ast.ArrayType:
		return "[]" + exprString(x.Elt)
	case *ast.Ellipsis:
		return "..." + exprString(x.Elt)
	case *ast.InterfaceType:
		return "any"
	case *ast.FuncType:
		var ps []string
		for _, f := range x.Params.List {
			t := exprString(f.Type)
			for _, n := range f.Names {
				ps = append(ps, n.Name+" "+t)
			}
			if len(f.Names) == 0 {
				ps = append(ps, t)
			}
		}
		return "func(" + strings.Join(ps, ", ") + ")"
	case *ast.StructType:
		return "struct{...}"
	case *ast.MapType:
		return "map[" + exprString(x.Key) + "]" + exprString(x.Value)
	case *ast.CallExpr:
		return exprString(x.Fun) + "(...)"
	case *ast.BasicLit:
		return x.Value
	case *ast.BinaryExpr:
		return exprString(x.X) + x.Op.String() + exprString(x.Y)
	}
	return "?"
}

// guardAttachSource reports what is wrong with one attach file's source, as problems in words. It reports nothing for a file that holds the world, and
// something for each thing the rules forbid.
func guardAttachSource(name string, src []byte, wantWorld bool) []string {
	return guardAttach(name, src, wantWorld, true)
}

// guardAttach is guardAttachSource; allowListed says every import must be on the list (the files that are not test files), or only the named ones refused
// (the live test's file, which reads the environment and files and builds the world).
func guardAttach(name string, src []byte, wantWorld, allowListed bool) []string {
	var out []string
	add := func(format string, a ...any) { out = append(out, name+": "+fmt.Sprintf(format, a...)) }
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, name, src, parser.ParseComments)
	if err != nil {
		return []string{name + ": does not parse: " + err.Error()}
	}
	// The imports: each in the allow-list, and the named ones named.
	local := map[string]string{} // the name an import is used under -> its path
	for _, im := range f.Imports {
		ip, _ := strconv.Unquote(im.Path.Value)
		switch {
		case slices.ContainsFunc(attachNamedImports, func(n string) bool { return ip == n || strings.HasPrefix(ip, n+"/") }):
			add("imports %s, which no attach-mode file may", ip)
		case allowListed && !slices.Contains(attachAllowedImports, ip):
			add("imports %s, which is not on the list of what an attach-mode file may import", ip)
		}
		n := path.Base(ip)
		if im.Name != nil {
			n = im.Name.Name
		}
		local[n] = ip
	}
	clientName := ""
	httpName := ""
	for n, p := range local {
		switch p {
		case "sigs.k8s.io/controller-runtime/pkg/client":
			clientName = n
		case "net/http":
			httpName = n
		}
	}

	var newRequests, doCalls int
	ast.Inspect(f, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.SelectorExpr:
			// A write method, called or not, on anything.
			if slices.Contains(attachWriteMethods, x.Sel.Name) {
				add("uses .%s, a method that changes the API", x.Sel.Name)
			}
			// The client package: only the names of the Reader.
			if id, ok := x.X.(*ast.Ident); ok && clientName != "" && id.Name == clientName && !slices.Contains(attachClientNames, x.Sel.Name) {
				add("uses %s.%s, which is wider than the Reader", id.Name, x.Sel.Name)
			}
			if id, ok := x.X.(*ast.Ident); ok && httpName != "" && id.Name == httpName {
				switch x.Sel.Name {
				case "Get", "Head", "Post", "PostForm", "NewRequest", "DefaultClient", "DefaultTransport", "DefaultServeMux", "ListenAndServe", "Handle", "HandleFunc":
					add("uses %s.%s, which is not the one POST the run sends", id.Name, x.Sel.Name)
				}
			}
		case *ast.CallExpr:
			sel, ok := x.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			// The Reader is asked Get and List; the HTTP client Do.
			if inner, ok := sel.X.(*ast.SelectorExpr); ok {
				switch {
				case inner.Sel.Name == "reader" && sel.Sel.Name != "Get" && sel.Sel.Name != "List":
					add("calls .reader.%s, and the Reader is asked Get and List alone", sel.Sel.Name)
				case inner.Sel.Name == "hc" && sel.Sel.Name != "Do":
					add("calls .hc.%s, and the HTTP client is asked Do alone", sel.Sel.Name)
				}
			}
			switch sel.Sel.Name {
			case "Status", "SubResource":
				add("calls .%s(), which opens a sub-resource's client", sel.Sel.Name)
			case "Post", "PostForm", "Head":
				add("calls .%s(), which is not the one POST the run sends", sel.Sel.Name)
			case "Do":
				doCalls++
			case "NewRequestWithContext":
				newRequests++
				// Exactly: (ctx, http.MethodPost, <front> + attachChatPath, body).
				okArgs := len(x.Args) == 4
				if okArgs {
					m, _ := x.Args[1].(*ast.SelectorExpr)
					b, _ := x.Args[2].(*ast.BinaryExpr)
					okArgs = m != nil && exprString(m) == httpName+".MethodPost" && b != nil && b.Op == token.ADD && exprString(b.Y) == "attachChatPath"
				}
				if !okArgs {
					add("builds a request that is not a POST of <front> + attachChatPath")
				}
			}
		case *ast.TypeAssertExpr:
			// A type assertion to anything wider than the Reader: written out, the type is a selector on the client package, found above; any assertion at all
			// is refused as well, since the world has no reason to ask what its Reader is.
			if x.Type != nil {
				add("asserts a type (%s), so that the Reader could be turned into something wider", exprString(x.Type))
			}
		case *ast.TypeSpec:
			if st, ok := x.Type.(*ast.StructType); ok {
				for _, fld := range st.Fields.List {
					t := exprString(fld.Type)
					if x.Name.Name == "attachWorld" && !slices.Contains(attachWorldFields, t) {
						add("the world's field of type %s is not one of %v", t, attachWorldFields)
					}
					if clientName != "" && strings.Contains(t, clientName+".") && t != clientName+".Reader" {
						add("a field of type %s holds more than a Reader", t)
					}
				}
			}
		}
		return true
	})
	if newRequests > 1 {
		add("builds %d requests, want at most the one POST", newRequests)
	}
	if doCalls > 1 {
		add("calls .Do %d times, want at most once", doCalls)
	}

	// The constants and the client of the HTTP side, and the world's own methods.
	var path string
	var redirect bool
	var methods []string
	var endBody []ast.Stmt
	for _, d := range f.Decls {
		switch x := d.(type) {
		case *ast.GenDecl:
			for _, sp := range x.Specs {
				if vs, ok := sp.(*ast.ValueSpec); ok && len(vs.Names) == 1 && vs.Names[0].Name == "attachChatPath" && len(vs.Values) == 1 {
					if lit, ok := vs.Values[0].(*ast.BasicLit); ok {
						path, _ = strconv.Unquote(lit.Value)
					}
				}
			}
		case *ast.FuncDecl:
			if x.Recv != nil && len(x.Recv.List) == 1 && exprString(x.Recv.List[0].Type) == "*attachWorld" {
				methods = append(methods, x.Name.Name)
				if x.Name.Name == "End" {
					endBody = x.Body.List
				}
			}
		}
	}
	ast.Inspect(f, func(n ast.Node) bool {
		if kv, ok := n.(*ast.KeyValueExpr); ok {
			if id, ok := kv.Key.(*ast.Ident); ok && id.Name == "CheckRedirect" {
				redirect = true
			}
		}
		return true
	})
	if wantWorld {
		if path != "/v1/chat/completions" {
			add("attachChatPath is %q, want /v1/chat/completions", path)
		}
		if !redirect {
			add("the HTTP client has no CheckRedirect, so it would follow a redirect with its key")
		}
		if newRequests != 1 || doCalls != 1 {
			add("builds %d requests and calls .Do %d times, want one of each", newRequests, doCalls)
		}
		for _, m := range attachWorldMethods {
			if !slices.Contains(methods, m) {
				add("the world has no method %s, so this is not the file the guard is for", m)
			}
		}
		// End does nothing: a body of one statement, return nil.
		if len(endBody) != 1 {
			add("End has %d statements, want the one return nil", len(endBody))
		} else if r, ok := endBody[0].(*ast.ReturnStmt); !ok || len(r.Results) != 1 || exprString(r.Results[0]) != "nil" {
			add("End does something besides return nil")
		}
	}
	sort.Strings(out)
	return slices.Compact(out)
}

// attachFiles are the files the guard covers: every non-test sanomodel_attach*.go of this directory, which must include the world's own file, and the live
// test's file, which builds the world and reads nothing from the API itself.
func attachFiles(t *testing.T) (world string, files []string) {
	t.Helper()
	m, err := filepath.Glob("sanomodel_attach*.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range m {
		if !strings.HasSuffix(f, "_test.go") {
			files = append(files, f)
		}
	}
	if !slices.Contains(files, "sanomodel_attach.go") {
		t.Fatalf("the world's file sanomodel_attach.go is not among the files the guard covers: %v", files)
	}
	return "sanomodel_attach.go", files
}

// The attach-mode files, as they are, report nothing; and the world's file is the one the guard knows.
func TestAttachFilesCannotWrite(t *testing.T) {
	world, files := attachFiles(t)
	for _, f := range files {
		src, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range guardAttachSource(f, src, f == world) {
			t.Error(p)
		}
	}
	// The live test's file is covered by the write and import rules too (it builds the world and judges, and holds no way to write), but it is not the world.
	for _, f := range []string{"sanomodel_attach_live_test.go"} {
		src, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range guardAttach(f, src, false, false) {
			t.Error(p)
		}
	}
}

// attachGuardMutants are the mutations the guard must see: each adds one thing to the real source of the world, and names the problem the guard must
// report for it. The call and the import are the two the brief names.
func attachGuardMutants() []struct{ name, edit, want string } {
	return []struct{ name, edit, want string }{
		{"a Delete call", "\nfunc mutantDelete(w *attachWorld) { _ = w.reader.Delete }\n", "uses .Delete, a method that changes the API"},
		{"a Delete call on a client asserted from the Reader", "\nfunc mutantAssert(w *attachWorld) {\n\t_ = w.reader.(client.Client).Delete(nil, nil)\n}\n", "uses .Delete, a method that changes the API"},
		{"a type assertion that widens the Reader", "\nfunc mutantWiden(w *attachWorld) { _ = w.reader.(client.Client) }\n", "uses client.Client, which is wider than the Reader"},
		{"an Update call", "\nfunc mutantUpdate(w *attachWorld) { w.reader.Update(nil, nil) }\n", "uses .Update, a method that changes the API"},
		{"a Patch call", "\nfunc mutantPatch(w *attachWorld) { w.reader.Patch(nil, nil, nil) }\n", "uses .Patch, a method that changes the API"},
		{"a Create call", "\nfunc mutantCreate(w *attachWorld) { w.reader.Create(nil, nil) }\n", "uses .Create, a method that changes the API"},
		{"a DeleteAllOf call", "\nfunc mutantDeleteAll(w *attachWorld) { w.reader.DeleteAllOf(nil, nil) }\n", "uses .DeleteAllOf, a method that changes the API"},
		{"a status update", "\nfunc mutantStatus(w *attachWorld) { w.reader.Status() }\n", "calls .Status(), which opens a sub-resource's client"},
		{"a sub-resource write", "\nfunc mutantSub(w *attachWorld) { w.reader.SubResource(\"status\") }\n", "calls .SubResource(), which opens a sub-resource's client"},
		{"an os/exec import", "\nimport _ \"os/exec\"\n", "imports os/exec, which no attach-mode file may"},
		{"an ssh import", "\nimport _ \"golang.org/x/crypto/ssh\"\n", "imports golang.org/x/crypto/ssh, which no attach-mode file may"},
		{"the launcher", "\nimport _ \"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/launcher\"\n", "imports github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/launcher, which no attach-mode file may"},
		{"Slurm", "\nimport _ \"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/slurm/sshrun\"\n", "internal/slurm/sshrun, which no attach-mode file may"},
		{"the rehearsal stack", "\nimport _ \"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/rehearsal/stack\"\n", "internal/rehearsal/stack, which no attach-mode file may"},
		{"os, which could write a file", "\nimport _ \"os\"\n", "imports os, which is not on the list"},
		{"a wider client in the world", "\ntype mutantWorld struct{ c client.Client }\n", "a field of type client.Client holds more than a Reader"},
		{"a second HTTP verb", "\nfunc mutantGet(w *attachWorld) { w.hc.Get(w.front) }\n", "calls .hc.Get, and the HTTP client is asked Do alone"},
		{"a Reader method that is not Get or List", "\nfunc mutantWatch(w *attachWorld) { w.reader.Watch() }\n", "calls .reader.Watch, and the Reader is asked Get and List alone"},
		{"the package-level http.Get", "\nfunc mutantHTTPGet(w *attachWorld) { http.Get(w.front) }\n", "uses http.Get, which is not the one POST the run sends"},
		{"a Post helper", "\nfunc mutantPost(w *attachWorld) { w.hc.Post(w.front, \"\", nil) }\n", "calls .Post(), which is not the one POST the run sends"},
		{"a second request", "\nfunc mutantReq(w *attachWorld) { http.NewRequestWithContext(nil, http.MethodPost, w.front+attachChatPath, nil) }\n", "builds 2 requests"},
	}
}

// replaceOnce replaces the one occurrence of old in src.
func replaceOnce(t *testing.T, src, old, new string) string {
	t.Helper()
	if strings.Count(src, old) != 1 {
		t.Fatalf("the source holds %d occurrences of %q, want exactly 1", strings.Count(src, old), old)
	}
	return strings.Replace(src, old, new, 1)
}

// Each mutant of the real world's source is reported, and the unmutated source is not: the baseline is run first, under the same guard, so a mutant that is
// reported is reported for what it added.
func TestTheAttachGuardSeesWhatItIsMeantToSee(t *testing.T) {
	world, _ := attachFiles(t)
	b, err := os.ReadFile(world)
	if err != nil {
		t.Fatal(err)
	}
	src := string(b)
	if base := guardAttachSource(world, b, true); len(base) != 0 {
		t.Fatalf("the unmutated world is reported, so no mutant's report shows anything: %v", base)
	}
	for _, m := range attachGuardMutants() {
		if m.edit == "" {
			continue
		}
		t.Run(m.name, func(t *testing.T) {
			mutated := src
			if strings.HasPrefix(strings.TrimSpace(m.edit), "import ") {
				// An import is added after the import block, as a declaration of its own.
				mutated = replaceOnce(t, src, "\n// attachChatPath is", m.edit+"\n// attachChatPath is")
			} else {
				mutated += m.edit
			}
			got := guardAttachSource(world, []byte(mutated), true)
			if !slices.ContainsFunc(got, func(p string) bool { return strings.Contains(p, m.want) }) {
				t.Errorf("the mutant %q is not reported with %q:\n%s", m.name, m.want, strings.Join(got, "\n"))
			}
		})
	}

	// Mutations of what the world already holds, each by one replacement.
	for _, m := range []struct{ name, old, new, want string }{
		{"the world's Reader widened to a client", "\treader client.Reader\n", "\treader client.Client\n", "the world's field of type client.Client is not one of"},
		{"the world holds a launcher-sized extra field", "\tname   string\n", "\tname   string\n\textra  map[string]string\n", "the world's field of type map[string]string is not one of"},
		{"the path is another", `const attachChatPath = "/v1/chat/completions"`, `const attachChatPath = "/v1/models"`, `attachChatPath is "/v1/models", want /v1/chat/completions`},
		{"the verb is GET", "http.MethodPost, w.front+attachChatPath", "http.MethodGet, w.front+attachChatPath", "builds a request that is not a POST of <front> + attachChatPath"},
		{"the URL is not the front's chat path", "http.MethodPost, w.front+attachChatPath", "http.MethodPost, w.front+\"/other\"", "builds a request that is not a POST of <front> + attachChatPath"},
		{"redirects are followed", "CheckRedirect:", "Dialer:", "the HTTP client has no CheckRedirect"},
		{"End does something", "func (w *attachWorld) End(context.Context) error { return nil }", "func (w *attachWorld) End(context.Context) error { w.mu.Lock(); return nil }", "End has 2 statements"},
		{"End returns something else", "func (w *attachWorld) End(context.Context) error { return nil }", "func (w *attachWorld) End(context.Context) error { return errors.New(\"x\") }", "End does something besides return nil"},
		{"a method is gone", "func (w *attachWorld) LoggedKV(", "func (w *attachWorld) loggedKV(", "the world has no method LoggedKV"},
	} {
		t.Run(m.name, func(t *testing.T) {
			got := guardAttachSource(world, []byte(replaceOnce(t, src, m.old, m.new)), true)
			if !slices.ContainsFunc(got, func(p string) bool { return strings.Contains(p, m.want) }) {
				t.Errorf("the mutant %q is not reported with %q:\n%s", m.name, m.want, strings.Join(got, "\n"))
			}
		})
	}
}
