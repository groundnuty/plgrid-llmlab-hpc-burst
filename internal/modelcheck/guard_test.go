package modelcheck

// The guard of the attach-mode code, light by design (the owner: security is not the main issue). What makes a write to the service impossible is server-side: the
// ServiceAccount of the kubeconfig can read and cannot write, and the front's key is a client key. This guard is a best-effort check of the CODE on top of that,
// and closes the cheap holes only: the files of this package's attach*.go (the world), internal/alpha's sanomodel_attach.go (the row's thin wrapper over it) and
// sanomodel_attach_live_test.go (the test that builds the world) are PARSED (go/parser, never grepped) and may not call a write method, hold a client wider than client.Reader, start a process, make a second HTTP client or a
// transport, post anywhere but /v1/chat/completions, or import anything outside their lists. It does not chase every way round: a call into another file of the
// package, or code that builds what it needs from the standard library's other parts, is not seen.
//
// The mutants of the guard run on the real source in memory (attachGuardMutants and the replacements below them): each adds or changes one thing, and the guard
// must report that thing, while the unmutated source reports nothing. A guard that reports nothing on the real files proves nothing without them.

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

// The kinds of file the guard covers: the world (attach.go, whose shape the guard also holds), any other non-test attach*.go of this package (the common rules
// alone), the row's wrapper in internal/alpha (the common rules, with its own import list), and the live test's file.
const (
	guardWorld = iota
	guardHelper
	guardWrapper
	guardLive
	// guardRecompute is recompute.go: the recompute of the deployment ID, which reads no API and sends nothing. guardHub is hub.go: the Hub read, which makes no HTTP
	// request of its own (pkg/hubfiles does) and may read a checkpoint's files only by Content. guardReport is report.go: the command's report, which holds the Reader
	// the world is given and nothing wider.
	guardRecompute
	guardHub
	guardReport
)

// attachAllowedImports are the packages the world's files may import: the standard library's parts that read and format, an HTTP client, the Kubernetes types
// and the Reader's client, and the framework's API types. The list is an allow-list, so a package that can write, start a process or open a shell is refused
// without being named; the named ones below say why it exists. crypto/rand is for the run's prefix of the session header of a run that judges more than one Instance
// (attach_spread.go, rand.Text): it reads the kernel's randomness and nothing else, and a prefix no other run shares puts each run's attempts at fresh places on the
// front's ring.
var attachAllowedImports = []string{
	"bufio", "context", "crypto/rand", "encoding/json", "errors", "fmt", "io", "net/http", "net/url", "regexp", "sort", "strconv", "strings", "sync", "time",
	"k8s.io/api/apps/v1",
	"k8s.io/apimachinery/pkg/api/errors",
	"k8s.io/apimachinery/pkg/runtime",
	"k8s.io/client-go/tools/clientcmd",
	"sigs.k8s.io/controller-runtime/pkg/client",
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1",
}

// attachLiveImports are the packages the live test's file may import: it reads the environment and two files, builds the world, runs it and writes the record.
// attachWrapperImports are the packages the row's wrapper in internal/alpha may import: this package, and context.
var (
	attachLiveImports    = []string{"context", "os", "strings", "testing", "github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/modelcheck"}
	attachWrapperImports = []string{"context", "github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/modelcheck"}
	// recomputeImports are what recompute.go may import: it parses a record's data, reads flags, and calls the controller's own functions for the ID.
	recomputeImports = []string{"context", "encoding/json", "errors", "fmt", "strings",
		"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1", "github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/deploymentspec", "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/deploymentid"}
	// hubImports are what hub.go may import: pkg/hubfiles, which makes the requests, and not net/http, which would make a second kind.
	hubImports = []string{"context", "errors", "fmt", "time", "unicode/utf8",
		"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1", "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/deploymentid", "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/hubfiles"}
	// reportImports are what report.go may import: the Reader's type and the standard library's formatting, and time for the run's deadline (Inspection.Timeout).
	reportImports = []string{"context", "errors", "fmt", "regexp", "strings", "time", "sigs.k8s.io/controller-runtime/pkg/client"}
	// hubForbiddenCalls are the calls of a pkg/hubfiles client that hub.go may not make: Files lists the checkpoint and downloads and hashes every file that is not in
	// LFS, which a check has no use for; the template files are read by Content.
	hubForbiddenCalls = []string{"Files", "TemplateSources"}
)

// attachNamedImports are what no attach-mode file may import, named: the launcher, Slurm and the rehearsal stack, os/exec and ssh, syscall, the REST client of
// client-go (which could send any verb), and the packages that reach round a type.
var attachNamedImports = []string{
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/launcher", "github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/slurm",
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/rehearsal", "os/exec", "golang.org/x/crypto/ssh", "syscall", "k8s.io/client-go/rest", "unsafe", "reflect", "plugin",
}

// attachWriteMethods are the methods of controller-runtime's client that change the API, and of its sub-resource client.
var attachWriteMethods = []string{"Create", "Update", "Patch", "Delete", "DeleteAllOf", "Apply"}

// attachClientNames are the names of the client package that the world may use: the Reader, its constructor and options, and the types a Get and a List take.
// client.Client, client.Writer, client.StatusClient, client.SubResourceClient, client.WithWatch and the rest are not among them.
var attachClientNames = []string{"Reader", "New", "Options", "InNamespace", "MatchingLabels", "ObjectKey", "Object", "GetOption", "ListOption", "ObjectList"}

// attachOSNames are what the live test's file may use of os: it reads an environment variable and a file.
var attachOSNames = []string{"Getenv", "ReadFile"}

// attachHTTPForbidden are the names of net/http that are not the one POST of the one client: the package-level requests, the default client and transport, a
// transport of its own and a server.
var attachHTTPForbidden = []string{"Get", "Head", "Post", "PostForm", "NewRequest", "DefaultClient", "DefaultTransport", "Transport", "RoundTripper", "DefaultServeMux", "ListenAndServe", "Handle", "HandleFunc"}

// attachWorldFields are the types the world's fields may have. The world holds Instances as the one it judges (v1alpha1.Instance) or, in a run that judges more than one
// (attach_spread.go), as the judged ones, each a spreadInstance whose fields spreadInstanceFields lists; the other Instances a reply named are held by UID as a name
// (map[string]string), never as objects. No slice or map of Instances: the world keeps no Instance it does not judge.
var attachWorldFields = []string{
	"client.Reader", "*http.Client", "string", "func(format string, args ...any)", "v1alpha1.ModelDeployment", "v1alpha1.Instance", "sync.Mutex", "[]http.Header",
	"TemplateReader", "[]byte", "bool", "int", "[]spreadInstance", "map[string]string",
}

// spreadInstanceFields are the types a judged Instance's fields may have: the Instance, its deployment ID as read, and whether the ID recomputed equals it.
var spreadInstanceFields = []string{"v1alpha1.Instance", "Identity", "bool"}

// attachWorldMethods are the methods the world must have: the seam of the sequencer and the one its attach-mode adds. A guard over a file that holds none of
// them would pass on a file that was emptied.
var attachWorldMethods = []string{"Start", "Chat", "Stream", "Record", "KVCacheTokens", "InstanceThroughput", "LoggedKV", "End", "Attribution", "Attached", "Deployment"}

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
	case *ast.CompositeLit:
		return exprString(x.Type) + "{...}"
	case *ast.UnaryExpr:
		return x.Op.String() + exprString(x.X)
	}
	return "?"
}

// guardAttachSource reports what is wrong with one attach file's source, as problems in words. It reports nothing for a file that holds what it should, and
// something for each thing the rules forbid. kind is guardWorld, guardHelper or guardLive.
func guardAttachSource(name string, src []byte, kind int) []string {
	var out []string
	add := func(format string, a ...any) { out = append(out, name+": "+fmt.Sprintf(format, a...)) }
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, name, src, parser.ParseComments)
	if err != nil {
		return []string{name + ": does not parse: " + err.Error()}
	}
	allowed := attachAllowedImports
	switch kind {
	case guardLive:
		allowed = attachLiveImports
	case guardWrapper:
		allowed = attachWrapperImports
	case guardRecompute:
		allowed = recomputeImports
	case guardHub:
		allowed = hubImports
	case guardReport:
		allowed = reportImports
	}
	// The imports: each in the allow-list, none a dot-import, and the named ones named.
	local := map[string]string{} // the name an import is used under -> its path
	for _, im := range f.Imports {
		ip, _ := strconv.Unquote(im.Path.Value)
		switch {
		case im.Name != nil && im.Name.Name == ".":
			add("dot-imports %s, which hides the names it brings", ip)
		case slices.ContainsFunc(attachNamedImports, func(n string) bool { return ip == n || strings.HasPrefix(ip, n+"/") }):
			add("imports %s, which no attach-mode file may", ip)
		case !slices.Contains(allowed, ip):
			add("imports %s, which is not on the list of what an attach-mode file may import", ip)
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
	clientName, httpName, osName := nameOf("sigs.k8s.io/controller-runtime/pkg/client"), nameOf("net/http"), nameOf("os")

	// The selectors .hc and .reader may be the receiver of Do, and of Get and List, and nothing else: no alias of them, no other method.
	okRecv := map[*ast.SelectorExpr]bool{}
	ast.Inspect(f, func(n ast.Node) bool {
		if call, ok := n.(*ast.CallExpr); ok {
			if sel, ok := call.Fun.(*ast.SelectorExpr); ok {
				if inner, ok := sel.X.(*ast.SelectorExpr); ok {
					if (inner.Sel.Name == "hc" && sel.Sel.Name == "Do") || (inner.Sel.Name == "reader" && (sel.Sel.Name == "Get" || sel.Sel.Name == "List")) {
						okRecv[inner] = true
					}
				}
			}
		}
		return true
	})

	var newRequests, doCalls, httpClients int
	ast.Inspect(f, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.SelectorExpr:
			if slices.Contains(attachWriteMethods, x.Sel.Name) {
				add("uses .%s, a method that changes the API", x.Sel.Name)
			}
			if (x.Sel.Name == "hc" || x.Sel.Name == "reader") && !okRecv[x] {
				add("uses .%s other than as the receiver of %s", x.Sel.Name, map[string]string{"hc": "Do", "reader": "Get and List"}[x.Sel.Name])
			}
			if id, ok := x.X.(*ast.Ident); ok {
				switch {
				case clientName != "" && id.Name == clientName && !slices.Contains(attachClientNames, x.Sel.Name):
					add("uses %s.%s, which is wider than the Reader", id.Name, x.Sel.Name)
				case httpName != "" && id.Name == httpName && slices.Contains(attachHTTPForbidden, x.Sel.Name):
					add("uses %s.%s, which is not the one POST of the one client", id.Name, x.Sel.Name)
				case osName != "" && id.Name == osName && !slices.Contains(attachOSNames, x.Sel.Name):
					add("uses %s.%s, which is more than reading the environment and a file", id.Name, x.Sel.Name)
				}
			}
		case *ast.CallExpr:
			sel, ok := x.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			if kind == guardHub && slices.Contains(hubForbiddenCalls, sel.Sel.Name) {
				add("calls .%s(), which lists the checkpoint and downloads every file of it: the template files are read by Content alone", sel.Sel.Name)
			}
			switch sel.Sel.Name {
			case "Status", "SubResource":
				add("calls .%s(), which opens a sub-resource's client", sel.Sel.Name)
			case "Post", "PostForm", "Head":
				add("calls .%s(), which is not the one POST of the one client", sel.Sel.Name)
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
			// A type assertion to anything: written out the type is a selector on the client package, found above; any assertion at all is refused as well,
			// since nothing here has a reason to ask what its Reader is.
			if x.Type != nil {
				add("asserts a type (%s), so that the Reader could be turned into something wider", exprString(x.Type))
			}
		case *ast.CompositeLit:
			if httpName != "" && exprString(x.Type) == httpName+".Client" {
				httpClients++
			}
		case *ast.TypeSpec:
			if st, ok := x.Type.(*ast.StructType); ok {
				for _, fld := range st.Fields.List {
					t := exprString(fld.Type)
					if x.Name.Name == "attachWorld" && !slices.Contains(attachWorldFields, t) {
						add("the world's field of type %s is not one of %v", t, attachWorldFields)
					}
					if x.Name.Name == "spreadInstance" && !slices.Contains(spreadInstanceFields, t) {
						add("a judged Instance's field of type %s is not one of %v", t, spreadInstanceFields)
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
	if httpClients > 1 {
		add("builds %d http.Client values, want at most the one of attachHTTPClient", httpClients)
	}
	if kind != guardWorld {
		sort.Strings(out)
		return slices.Compact(out)
	}

	// The world's own shape: the helper that makes the one HTTP client, the readOnlyAPI that is its Reader, the constants, and the methods.
	var chatPath string
	var methods, readOnlyMethods []string
	var endBody []ast.Stmt
	funcs := map[string]*ast.FuncDecl{}
	for _, d := range f.Decls {
		switch x := d.(type) {
		case *ast.GenDecl:
			for _, sp := range x.Specs {
				if vs, ok := sp.(*ast.ValueSpec); ok && len(vs.Names) == 1 && vs.Names[0].Name == "attachChatPath" && len(vs.Values) == 1 {
					if lit, ok := vs.Values[0].(*ast.BasicLit); ok {
						chatPath, _ = strconv.Unquote(lit.Value)
					}
				}
			}
		case *ast.FuncDecl:
			if x.Recv == nil {
				funcs[x.Name.Name] = x
				continue
			}
			switch exprString(x.Recv.List[0].Type) {
			case "*attachWorld":
				methods = append(methods, x.Name.Name)
				if x.Name.Name == "End" {
					endBody = x.Body.List
				}
			case "readOnlyAPI":
				readOnlyMethods = append(readOnlyMethods, x.Name.Name)
			}
		}
	}
	if chatPath != "/v1/chat/completions" {
		add("attachChatPath is %q, want /v1/chat/completions", chatPath)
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
	// The one HTTP client: made by attachHTTPClient alone, as the one literal there, whose CheckRedirect refuses every redirect.
	if h := funcs["attachHTTPClient"]; h == nil {
		add("there is no attachHTTPClient, the one helper that makes the HTTP client")
	} else {
		lits, refuses := 0, false
		ast.Inspect(h, func(n ast.Node) bool {
			if x, ok := n.(*ast.CompositeLit); ok && exprString(x.Type) == httpName+".Client" {
				lits++
				for _, e := range x.Elts {
					kv, ok := e.(*ast.KeyValueExpr)
					if !ok || exprString(kv.Key) != "CheckRedirect" {
						continue
					}
					if fl, ok := kv.Value.(*ast.FuncLit); ok && len(fl.Body.List) == 1 {
						if r, ok := fl.Body.List[0].(*ast.ReturnStmt); ok && len(r.Results) == 1 && exprString(r.Results[0]) == httpName+".ErrUseLastResponse" {
							refuses = true
						}
					}
				}
			}
			return true
		})
		if lits != 1 || httpClients != 1 {
			add("the http.Client is made %d times in attachHTTPClient and %d in the file, want once and only there", lits, httpClients)
		}
		if !refuses {
			add("attachHTTPClient's CheckRedirect does not return http.ErrUseLastResponse, so a redirect would be followed with the key")
		}
	}
	// The one Reader: attachReader returns a readOnlyAPI (or nil), and the world is made with a readOnlyAPI and attachHTTPClient's client.
	if r := funcs["attachReader"]; r == nil {
		add("there is no attachReader")
	} else {
		ast.Inspect(r, func(n ast.Node) bool {
			if ret, ok := n.(*ast.ReturnStmt); ok && len(ret.Results) > 0 {
				if e := exprString(ret.Results[0]); e != "nil" && e != "readOnlyAPI{...}" {
					add("attachReader returns %s, want a readOnlyAPI (or nil)", e)
				}
			}
			return true
		})
	}
	worldLits := 0
	ast.Inspect(f, func(n ast.Node) bool {
		cl, ok := n.(*ast.CompositeLit)
		if !ok || exprString(cl.Type) != "attachWorld" {
			return true
		}
		worldLits++
		got := map[string]string{}
		for _, e := range cl.Elts {
			if kv, ok := e.(*ast.KeyValueExpr); ok {
				got[exprString(kv.Key)] = exprString(kv.Value)
			}
		}
		if got["reader"] != "readOnlyAPI{...}" {
			add("the world is made with a reader that is %q, want a readOnlyAPI", got["reader"])
		}
		if got["hc"] != "attachHTTPClient(...)" {
			add("the world is made with an HTTP client that is %q, want attachHTTPClient's", got["hc"])
		}
		return true
	})
	if worldLits != 1 {
		add("the world is made %d times, want once", worldLits)
	}
	slices.Sort(readOnlyMethods)
	if !slices.Equal(readOnlyMethods, []string{"Get", "List"}) {
		add("readOnlyAPI has the methods %v, want Get and List and no others", readOnlyMethods)
	}
	sort.Strings(out)
	return slices.Compact(out)
}

// The files the guard covers, by their place: this package's attach*.go, the row's wrapper and the live test's file in internal/alpha.
const (
	attachGlob    = "attach*.go"
	attachWorldGo = "attach.go"
	recomputeGo   = "recompute.go"
	hubGo         = "hub.go"
	reportGo      = "report.go"
	wrapperGo     = "../alpha/sanomodel_attach.go"
	liveGo        = "../alpha/sanomodel_attach_live_test.go"
)

// globNonTest is the files that match pattern and are not tests, and an error for a pattern that matches none: a guard over no file passes on anything, so a
// glob that finds nothing (a file moved or renamed) fails the guard instead of passing it.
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

// attachFiles are the files the guard covers: every non-test attach*.go of this package, which must include the world's own file, the recompute's, the Hub read's and the
// report's (each by its own glob, which fails when it matches no file), the row's wrapper and the live test's file, which builds the world and reads nothing from the API
// itself. Each must exist: a missing file fails.
func attachFiles(t *testing.T) (world string, files []string, wrapper, live string) {
	t.Helper()
	files, err := globNonTest(attachGlob)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(files, attachWorldGo) {
		t.Fatalf("the world's file %s is not among the files the guard covers: %v", attachWorldGo, files)
	}
	for _, f := range []string{wrapperGo, liveGo} {
		if _, err := os.Stat(f); err != nil {
			t.Fatalf("the file %s the guard covers cannot be read: %v", f, err)
		}
	}
	return attachWorldGo, files, wrapperGo, liveGo
}

// kindedFiles are the files of this package that the guard covers beside the attach*.go ones, each with the kind of rules it is held to. Each glob must match: a file
// moved or renamed fails the guard instead of leaving it covering nothing.
func kindedFiles(t *testing.T) map[string]int {
	t.Helper()
	out := map[string]int{}
	for f, kind := range map[string]int{recomputeGo: guardRecompute, hubGo: guardHub, reportGo: guardReport} {
		m, err := globNonTest(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, g := range m {
			out[g] = kind
		}
	}
	return out
}

// A glob that matches nothing fails, and one that matches only tests fails too: the guard never passes by covering no file.
func TestTheGuardsGlobFailsWhenItMatchesNoFile(t *testing.T) {
	if _, err := globNonTest("no-such-file-*.go"); err == nil {
		t.Errorf("a glob that matches no file is not an error")
	}
	if _, err := globNonTest("guard_test.go"); err == nil {
		t.Errorf("a glob that matches only a test file is not an error")
	}
	if files, err := globNonTest(attachGlob); err != nil || !slices.Contains(files, attachWorldGo) {
		t.Errorf("the guard's own glob: %v, %v", files, err)
	}
}

// The attach-mode files, as they are, report nothing; and the world's file is the one the guard knows.
func TestAttachFilesCannotWrite(t *testing.T) {
	world, files, wrapper, live := attachFiles(t)
	for _, f := range files {
		src, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		kind := guardHelper
		if f == world {
			kind = guardWorld
		}
		for _, p := range guardAttachSource(f, src, kind) {
			t.Error(p)
		}
	}
	for f, kind := range kindedFiles(t) {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range guardAttachSource(f, b, kind) {
			t.Error(p)
		}
	}
	src, err := os.ReadFile(wrapper)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range guardAttachSource(wrapper, src, guardWrapper) {
		t.Error(p)
	}
	src, err = os.ReadFile(live)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range guardAttachSource(live, src, guardLive) {
		t.Error(p)
	}
}

// attachGuardMutant is one mutation the guard must see: an addition to the real source of the world (or, with live set, of the live test's file), and the
// problem the guard must report for it.
type attachGuardMutant struct {
	name, edit, want string
	live             bool
}

// attachGuardMutants are the additions: one at least for each rule.
func attachGuardMutants() []attachGuardMutant {
	return []attachGuardMutant{
		{"a Delete call", "\nfunc mutantDelete(w *attachWorld) { _ = w.reader.Delete }\n", "uses .Delete, a method that changes the API", false},
		{"a Delete call on a client asserted from the Reader", "\nfunc mutantAssert(w *attachWorld) {\n\t_ = w.reader.(client.Client).Delete(nil, nil)\n}\n", "uses .Delete, a method that changes the API", false},
		{"a type assertion that widens the Reader", "\nfunc mutantWiden(w *attachWorld) { _ = w.reader.(client.Client) }\n", "uses client.Client, which is wider than the Reader", false},
		{"a type assertion of any kind", "\nfunc mutantAssertAny(w *attachWorld) { _ = w.reader.(interface{}) }\n", "asserts a type", false},
		{"an Update call", "\nfunc mutantUpdate(w *attachWorld) { w.reader.Update(nil, nil) }\n", "uses .Update, a method that changes the API", false},
		{"a Patch call", "\nfunc mutantPatch(w *attachWorld) { w.reader.Patch(nil, nil, nil) }\n", "uses .Patch, a method that changes the API", false},
		{"a Create call", "\nfunc mutantCreate(w *attachWorld) { w.reader.Create(nil, nil) }\n", "uses .Create, a method that changes the API", false},
		{"a DeleteAllOf call", "\nfunc mutantDeleteAll(w *attachWorld) { w.reader.DeleteAllOf(nil, nil) }\n", "uses .DeleteAllOf, a method that changes the API", false},
		{"a status update", "\nfunc mutantStatus(w *attachWorld) { w.reader.Status() }\n", "calls .Status(), which opens a sub-resource's client", false},
		{"a sub-resource write", "\nfunc mutantSub(w *attachWorld) { w.reader.SubResource(\"status\") }\n", "calls .SubResource(), which opens a sub-resource's client", false},
		{"an os/exec import", "\nimport _ \"os/exec\"\n", "imports os/exec, which no attach-mode file may", false},
		{"an ssh import", "\nimport _ \"golang.org/x/crypto/ssh\"\n", "imports golang.org/x/crypto/ssh, which no attach-mode file may", false},
		{"the launcher", "\nimport _ \"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/launcher\"\n", "imports github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/launcher, which no attach-mode file may", false},
		{"Slurm", "\nimport _ \"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/slurm/sshrun\"\n", "internal/slurm/sshrun, which no attach-mode file may", false},
		{"the rehearsal stack", "\nimport _ \"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/rehearsal/stack\"\n", "internal/rehearsal/stack, which no attach-mode file may", false},
		{"os, which could write a file", "\nimport _ \"os\"\n", "imports os, which is not on the list", false},
		// The cheap holes of the review of PR 829: syscall, the REST client of client-go, reflect, and a dot-import that hides the client package's names.
		{"syscall, which could exec", "\nimport _ \"syscall\"\n", "imports syscall, which no attach-mode file may", false},
		{"the REST client of client-go", "\nimport _ \"k8s.io/client-go/rest\"\n", "imports k8s.io/client-go/rest, which no attach-mode file may", false},
		{"a dot-import of the client package", "\nimport . \"sigs.k8s.io/controller-runtime/pkg/client\"\n", "dot-imports sigs.k8s.io/controller-runtime/pkg/client", false},
		{"reflect, which could call a method by name", "\nimport _ \"reflect\"\n", "imports reflect, which no attach-mode file may", false},
		{"a wider client in the world", "\ntype mutantWorld struct{ c client.Client }\n", "a field of type client.Client holds more than a Reader", false},
		{"a judged Instance that holds other Instances", "\ntype spreadInstance struct{ others []v1alpha1.Instance }\n", "a judged Instance's field of type []v1alpha1.Instance is not one of", false},
		{"math/rand in place of the kernel's randomness", "\nimport _ \"math/rand\"\n", "imports math/rand, which is not on the list", false},
		// The one HTTP helper.
		{"a second HTTP verb", "\nfunc mutantGet(w *attachWorld) { w.hc.Get(w.front) }\n", "uses .hc other than as the receiver of Do", false},
		{"an alias of the HTTP client", "\nfunc mutantAlias(w *attachWorld) { hc := w.hc; hc.Get(w.front) }\n", "uses .hc other than as the receiver of Do", false},
		{"an alias of the Reader", "\nfunc mutantReader(w *attachWorld) { r := w.reader; _ = r }\n", "uses .reader other than as the receiver of Get and List", false},
		{"a Reader method that is not Get or List", "\nfunc mutantWatch(w *attachWorld) { w.reader.Watch() }\n", "uses .reader other than as the receiver of Get and List", false},
		{"the package-level http.Get", "\nfunc mutantHTTPGet(w *attachWorld) { http.Get(w.front) }\n", "uses http.Get, which is not the one POST of the one client", false},
		{"a Post helper", "\nfunc mutantPost(w *attachWorld) { w.hc.Post(w.front, \"\", nil) }\n", "calls .Post(), which is not the one POST of the one client", false},
		{"a transport of its own", "\nvar mutantTransport = &http.Transport{}\n", "uses http.Transport, which is not the one POST of the one client", false},
		{"a round trip of a request of another verb", "\nfunc mutantRT(t http.RoundTripper) { t.RoundTrip(&http.Request{Method: http.MethodDelete}) }\n", "uses http.RoundTripper, which is not the one POST of the one client", false},
		{"a second HTTP client", "\nvar mutantClient = &http.Client{}\n", "builds 2 http.Client values", false},
		{"a second request", "\nfunc mutantReq(w *attachWorld) { http.NewRequestWithContext(nil, http.MethodPost, w.front+attachChatPath, nil) }\n", "builds 2 requests", false},
		// The live test's file, under the same rules: no process, no HTTP, no second client, no more of os than reading.
		{"os.StartProcess in the live test", "\nfunc mutantStart() { os.StartProcess(\"x\", nil, nil) }\n", "uses os.StartProcess, which is more than reading the environment and a file", true},
		{"os.Remove in the live test", "\nfunc mutantRemove() { os.Remove(\"x\") }\n", "uses os.Remove, which is more than reading the environment and a file", true},
		{"os/exec in the live test", "\nimport _ \"os/exec\"\n", "imports os/exec, which no attach-mode file may", true},
		{"syscall in the live test", "\nimport _ \"syscall\"\n", "imports syscall, which no attach-mode file may", true},
		{"the REST client in the live test", "\nimport _ \"k8s.io/client-go/rest\"\n", "imports k8s.io/client-go/rest, which no attach-mode file may", true},
		{"net/http in the live test", "\nimport _ \"net/http\"\n", "imports net/http, which is not on the list", true},
		{"a Delete in the live test", "\nfunc mutantLiveDelete(w interface{ Delete() }) { w.Delete() }\n", "uses .Delete, a method that changes the API", true},
		{"a type assertion in the live test", "\nfunc mutantLiveAssert(w any) { _ = w.(interface{ Delete() }) }\n", "asserts a type", true},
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

// Each mutant of the real source is reported, and the unmutated source is not: the baseline is run first, under the same guard, so a mutant that is reported is
// reported for what it added.
func TestTheAttachGuardSeesWhatItIsMeantToSee(t *testing.T) {
	world, _, _, live := attachFiles(t)
	read := func(f string) string {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	wsrc, lsrc := read(world), read(live)
	if base := guardAttachSource(world, []byte(wsrc), guardWorld); len(base) != 0 {
		t.Fatalf("the unmutated world is reported, so no mutant's report shows anything: %v", base)
	}
	if base := guardAttachSource(live, []byte(lsrc), guardLive); len(base) != 0 {
		t.Fatalf("the unmutated live test is reported, so no mutant's report shows anything: %v", base)
	}
	apply := func(t *testing.T, src, edit, anchor string) string {
		if strings.HasPrefix(strings.TrimSpace(edit), "import ") {
			// An import is added after the import block, as a declaration of its own.
			return replaceOnce(t, src, anchor, edit+anchor)
		}
		return src + edit
	}
	for _, m := range attachGuardMutants() {
		t.Run(m.name, func(t *testing.T) {
			var got []string
			if m.live {
				got = guardAttachSource(live, []byte(apply(t, lsrc, m.edit, "\n// attachGate is")), guardLive)
			} else {
				got = guardAttachSource(world, []byte(apply(t, wsrc, m.edit, "\n// attachChatPath is")), guardWorld)
			}
			if !slices.ContainsFunc(got, func(p string) bool { return strings.Contains(p, m.want) }) {
				t.Errorf("the mutant %q is not reported with %q:\n%s", m.name, m.want, strings.Join(got, "\n"))
			}
		})
	}

	// Mutations of what the world already holds, each by one replacement.
	for _, m := range []struct{ name, old, new, want string }{
		{"the world's Reader widened to a client", "\treader client.Reader\n", "\treader client.Client\n", "the world's field of type client.Client is not one of"},
		{"the world holds an extra field", "\tname   string\n", "\tname   string\n\textra  map[string]v1alpha1.Instance\n", "the world's field of type map[string]v1alpha1.Instance is not one of"},
		{"the world holds Instances it does not judge", "\tname   string\n", "\tname   string\n\textra  []v1alpha1.Instance\n", "the world's field of type []v1alpha1.Instance is not one of"},
		{"the path is another", `const attachChatPath = "/v1/chat/completions"`, `const attachChatPath = "/v1/models"`, `attachChatPath is "/v1/models", want /v1/chat/completions`},
		{"the verb is GET", "http.MethodPost, w.front+attachChatPath", "http.MethodGet, w.front+attachChatPath", "builds a request that is not a POST of <front> + attachChatPath"},
		{"the URL is not the front's chat path", "http.MethodPost, w.front+attachChatPath", "http.MethodPost, w.front+\"/other\"", "builds a request that is not a POST of <front> + attachChatPath"},
		{"redirects are followed (no CheckRedirect)", "CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }", "Timeout: 0", "CheckRedirect does not return http.ErrUseLastResponse"},
		{"redirects are followed (CheckRedirect returns nil)", "return http.ErrUseLastResponse }}", "return nil }}", "CheckRedirect does not return http.ErrUseLastResponse"},
		{"End does something", "func (w *attachWorld) End(context.Context) error { return nil }", "func (w *attachWorld) End(context.Context) error { w.mu.Lock(); return nil }", "End has 2 statements"},
		{"End returns something else", "func (w *attachWorld) End(context.Context) error { return nil }", "func (w *attachWorld) End(context.Context) error { return errors.New(\"x\") }", "End does something besides return nil"},
		{"a method is gone", "func (w *attachWorld) LoggedKV(", "func (w *attachWorld) loggedKV(", "the world has no method LoggedKV"},
		// The Reader the world holds is a readOnlyAPI: not what client.New returned, not what a caller gave.
		{"attachReader returns the client it built", "return readOnlyAPI{r: c}, nil", "return c, nil", "attachReader returns c, want a readOnlyAPI (or nil)"},
		{"the world takes the Reader it was given", "reader: readOnlyAPI{r: rd}", "reader: rd", `the world is made with a reader that is "rd", want a readOnlyAPI`},
		{"the readOnlyAPI has a method more", "func (a readOnlyAPI) List(", "func (a readOnlyAPI) Watch() {}\n\nfunc (a readOnlyAPI) List(", "readOnlyAPI has the methods [Get List Watch], want Get and List and no others"},
		{"the readOnlyAPI holds a client", "type readOnlyAPI struct{ r client.Reader }", "type readOnlyAPI struct{ r client.Client }", "a field of type client.Client holds more than a Reader"},
		// The one HTTP helper: the world takes its client from it and from nowhere else.
		{"the world takes an HTTP client of its own", "hc: attachHTTPClient()", "hc: &http.Client{}", `the world is made with an HTTP client that is "&http.Client{...}", want attachHTTPClient's`},
		{"the helper is gone", "func attachHTTPClient() *http.Client {", "func attachHTTPClientX() *http.Client {", "there is no attachHTTPClient"},
	} {
		t.Run(m.name, func(t *testing.T) {
			got := guardAttachSource(world, []byte(replaceOnce(t, wsrc, m.old, m.new)), guardWorld)
			if !slices.ContainsFunc(got, func(p string) bool { return strings.Contains(p, m.want) }) {
				t.Errorf("the mutant %q is not reported with %q:\n%s", m.name, m.want, strings.Join(got, "\n"))
			}
		})
	}
}

// The mutants of the guard on the other files it covers: the recompute, the Hub read and the report. Each is added to the real source in memory, and the guard must report
// that thing; the unmutated sources report nothing.
func TestTheGuardSeesWhatItIsMeantToSeeInTheRecomputeTheHubReadAndTheReport(t *testing.T) {
	files := kindedFiles(t)
	read := func(f string) string {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	for _, f := range []string{recomputeGo, hubGo, reportGo} {
		if _, ok := files[f]; !ok {
			t.Fatalf("%s is not among the files the guard covers: %v", f, files)
		}
		if base := guardAttachSource(f, []byte(read(f)), files[f]); len(base) != 0 {
			t.Fatalf("the unmutated %s is reported, so no mutant's report shows anything: %v", f, base)
		}
	}
	for _, m := range []struct {
		name, file, anchor, edit, want string
	}{
		{"net/http in the Hub read", hubGo, "\n// The checkpoint-root files", "\nimport _ \"net/http\"\n", "imports net/http, which is not on the list"},
		{"os/exec in the Hub read", hubGo, "\n// The checkpoint-root files", "\nimport _ \"os/exec\"\n", "imports os/exec, which no attach-mode file may"},
		{"a listing of the whole checkpoint in the Hub read", hubGo, "", "\nfunc mutantFiles(c *hubfiles.Client) { c.Files(nil, \"\", \"\") }\n", "calls .Files()"},
		{"a TemplateSources call in the Hub read", hubGo, "", "\nfunc mutantTemplates(c *hubfiles.Client) { c.TemplateSources(nil, \"\", \"\", nil) }\n", "calls .TemplateSources()"},
		{"a second kind of request in the Hub read", hubGo, "", "\nfunc mutantPost(c interface{ Post() }) { c.Post() }\n", "calls .Post(), which is not the one POST of the one client"},
		{"net/http in the recompute", recomputeGo, "\n// TemplateReader reads", "\nimport _ \"net/http\"\n", "imports net/http, which is not on the list"},
		{"os/exec in the recompute", recomputeGo, "\n// TemplateReader reads", "\nimport _ \"os/exec\"\n", "imports os/exec, which no attach-mode file may"},
		{"a Delete in the recompute", recomputeGo, "", "\nfunc mutantDelete(c interface{ Delete() }) { c.Delete() }\n", "uses .Delete, a method that changes the API"},
		{"the REST client in the report", reportGo, "\n// Verdict is the verdict", "\nimport _ \"k8s.io/client-go/rest\"\n", "imports k8s.io/client-go/rest, which no attach-mode file may"},
		{"a client widened in the report", reportGo, "", "\nfunc mutantWiden(r client.Reader) { _ = r.(client.Client) }\n", "uses client.Client, which is wider than the Reader"},
		{"an Update in the report", reportGo, "", "\nfunc mutantUpdate(r client.Reader) { r.Update(nil, nil) }\n", "uses .Update, a method that changes the API"},
	} {
		t.Run(m.name, func(t *testing.T) {
			src := read(m.file)
			if strings.HasPrefix(strings.TrimSpace(m.edit), "import ") {
				src = replaceOnce(t, src, m.anchor, m.edit+m.anchor)
			} else {
				src += m.edit
			}
			got := guardAttachSource(m.file, []byte(src), files[m.file])
			if !slices.ContainsFunc(got, func(p string) bool { return strings.Contains(p, m.want) }) {
				t.Errorf("the mutant %q is not reported with %q:\n%s", m.name, m.want, strings.Join(got, "\n"))
			}
		})
	}
}
