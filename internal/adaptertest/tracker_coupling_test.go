package adaptertest

import (
	"bufio"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// couplingTrackerDir holds one package per tracker adapter.
const couplingTrackerDir = "internal/tracker"

// couplingRegistrationFile is the one file that may import a tracker
// adapter package, and only blank, to register its kind.
const couplingRegistrationFile = "cmd/sortie/main.go"

// couplingExcludedKinds are tracker kinds whose names core code may write,
// each with its reason.
var couplingExcludedKinds = map[string]string{
	// The file tracker's kind is an ordinary word: "file" URL schemes and
	// sentence text use it.
	"file": "an ordinary word",
}

type couplingReporter interface {
	Errorf(format string, args ...any)
}

// checkTrackerCoupling parses the non-test Go files of the module at root
// and reports each import of a tracker adapter package from outside that
// package, other than the blank registration imports, and each string
// literal outside the tracker adapters that names a tracker kind. Kinds are
// read from the registrations of the packages under internal/tracker.
// Comments are not read. It returns the number of files parsed.
func checkTrackerCoupling(r couplingReporter, root string) int {
	module, err := couplingModulePath(root)
	if err != nil {
		r.Errorf("read module path: %v", err)
		return 0
	}
	fset := token.NewFileSet()
	files := map[string]*ast.File{}
	err = filepath.WalkDir(root, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, relErr := filepath.Rel(root, p)
		if relErr != nil {
			return relErr
		}
		rel = filepath.ToSlash(rel)
		if d.IsDir() {
			if rel != "." && (d.Name() == "testdata" || d.Name() == "node_modules" || strings.HasPrefix(d.Name(), ".") ||
				couplingNestedModule(p)) {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(rel, ".go") || strings.HasSuffix(rel, "_test.go") {
			return nil
		}
		file, parseErr := parser.ParseFile(fset, p, nil, parser.SkipObjectResolution)
		if parseErr != nil {
			r.Errorf("parse %s: %v", rel, parseErr)
			return nil
		}
		files[rel] = file
		return nil
	})
	if err != nil {
		r.Errorf("walk %s: %v", root, err)
	}

	kinds := couplingTrackerKinds(r, fset, module, files)
	trackerPrefix := module + "/" + couplingTrackerDir + "/"
	names := slices.Sorted(func(yield func(string) bool) {
		for rel := range files {
			if !yield(rel) {
				return
			}
		}
	})
	for _, rel := range names {
		file := files[rel]
		dir := path.Dir(rel)
		inAdapter := strings.HasPrefix(rel, couplingTrackerDir+"/")
		for _, imp := range file.Imports {
			importPath, unquoteErr := strconv.Unquote(imp.Path.Value)
			if unquoteErr != nil || !strings.HasPrefix(importPath, trackerPrefix) {
				continue
			}
			if own := couplingAdapterTree(dir); own != "" && own == couplingAdapterTree(strings.TrimPrefix(importPath, module+"/")) {
				continue
			}
			if rel == couplingRegistrationFile && imp.Name != nil && imp.Name.Name == "_" {
				continue
			}
			r.Errorf("%s: imports the tracker adapter package %q; only %s registers adapters, with a blank import",
				fset.Position(imp.Pos()), importPath, couplingRegistrationFile)
		}
		if inAdapter {
			continue
		}
		ast.Inspect(file, func(n ast.Node) bool {
			if _, ok := n.(*ast.ImportSpec); ok {
				return false
			}
			lit, ok := n.(*ast.BasicLit)
			if !ok || lit.Kind != token.STRING {
				return true
			}
			s, unquoteErr := strconv.Unquote(lit.Value)
			if unquoteErr != nil {
				return true
			}
			if kind := strings.ToLower(s); kinds[kind] {
				r.Errorf("%s: the string literal %q names the tracker kind %q outside its adapter; core code reaches trackers through the registry",
					fset.Position(lit.Pos()), s, kind)
			}
			return true
		})
	}
	return len(files)
}

// couplingAdapterTree returns the directory of the tracker adapter that
// holds dir, internal/tracker/<adapter>, or "" outside the adapters. An
// adapter's own subpackages belong to it.
func couplingAdapterTree(dir string) string {
	rest, ok := strings.CutPrefix(dir, couplingTrackerDir+"/")
	if !ok {
		return ""
	}
	adapter, _, _ := strings.Cut(rest, "/")
	return couplingTrackerDir + "/" + adapter
}

// couplingNestedModule reports whether dir holds a go.mod of its own, a
// separate module this walk does not cover.
func couplingNestedModule(dir string) bool {
	_, err := os.Stat(filepath.Join(dir, "go.mod"))
	return err == nil
}

func couplingModulePath(root string) (string, error) {
	f, err := os.Open(filepath.Join(root, "go.mod"))
	if err != nil {
		return "", err
	}
	defer f.Close() //nolint:errcheck // read-only file
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		if rest, ok := strings.CutPrefix(strings.TrimSpace(scanner.Text()), "module "); ok {
			return strings.TrimSpace(rest), nil
		}
	}
	if err := scanner.Err(); err != nil {
		return "", err
	}
	return "", os.ErrNotExist
}

// couplingTrackerKinds reads the kind each package under internal/tracker
// registers with registry.Trackers. A kind given as an identifier is
// resolved to the string constant of that name in the same package; a
// kind that resolves to no string is reported, so no adapter is left out
// unnoticed. Excluded kinds are left out of the result.
func couplingTrackerKinds(r couplingReporter, fset *token.FileSet, module string, files map[string]*ast.File) map[string]bool {
	registryPath := module + "/internal/registry"
	consts := map[string]map[string]string{} // package dir -> constant -> value
	for rel, file := range files {
		if !strings.HasPrefix(rel, couplingTrackerDir+"/") {
			continue
		}
		dir := path.Dir(rel)
		for _, decl := range file.Decls {
			gen, ok := decl.(*ast.GenDecl)
			if !ok || gen.Tok != token.CONST {
				continue
			}
			for _, spec := range gen.Specs {
				vs := spec.(*ast.ValueSpec)
				for i, name := range vs.Names {
					if i >= len(vs.Values) {
						continue
					}
					if lit, ok := vs.Values[i].(*ast.BasicLit); ok && lit.Kind == token.STRING {
						if v, err := strconv.Unquote(lit.Value); err == nil {
							if consts[dir] == nil {
								consts[dir] = map[string]string{}
							}
							consts[dir][name.Name] = v
						}
					}
				}
			}
		}
	}

	kinds := map[string]bool{}
	for rel, file := range files {
		if !strings.HasPrefix(rel, couplingTrackerDir+"/") {
			continue
		}
		registryName := ""
		for _, imp := range file.Imports {
			if p, err := strconv.Unquote(imp.Path.Value); err == nil && p == registryPath {
				registryName = "registry"
				if imp.Name != nil {
					registryName = imp.Name.Name
				}
			}
		}
		if registryName == "" {
			continue
		}
		dir := path.Dir(rel)
		ast.Inspect(file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok || len(call.Args) == 0 {
				return true
			}
			method, ok := call.Fun.(*ast.SelectorExpr)
			if !ok || (method.Sel.Name != "Register" && method.Sel.Name != "RegisterWithMeta") {
				return true
			}
			family, ok := method.X.(*ast.SelectorExpr)
			if !ok || family.Sel.Name != "Trackers" {
				return true
			}
			if pkg, ok := family.X.(*ast.Ident); !ok || pkg.Name != registryName {
				return true
			}
			kind, resolved := "", false
			switch arg := call.Args[0].(type) {
			case *ast.BasicLit:
				if arg.Kind == token.STRING {
					kind, _ = strconv.Unquote(arg.Value)
					resolved = kind != ""
				}
			case *ast.Ident:
				kind, resolved = consts[dir][arg.Name]
			}
			if !resolved {
				r.Errorf("%s: cannot resolve the kind this registration names; write it as a string literal or a string constant of the package",
					fset.Position(call.Pos()))
				return true
			}
			if _, excluded := couplingExcludedKinds[strings.ToLower(kind)]; !excluded {
				kinds[strings.ToLower(kind)] = true
			}
			return true
		})
	}
	return kinds
}

// TestNoTrackerCouplingOutsideAdapters asserts that no code outside a
// tracker adapter's package imports that package, other than the blank
// registration imports, or names a tracker kind in a string literal.
func TestNoTrackerCouplingOutsideAdapters(t *testing.T) {
	root := filepath.Join("..", "..")
	if checkTrackerCoupling(t, root) == 0 {
		t.Fatal("checkTrackerCoupling parsed zero Go files, want the module's files")
	}
	module, err := couplingModulePath(root)
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	files := map[string]*ast.File{}
	for _, rel := range []string{"internal/tracker/huly/huly.go", "internal/tracker/planstore/planstore.go"} {
		f, err := parser.ParseFile(fset, filepath.Join(root, rel), nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		files[rel] = f
	}
	kinds := couplingTrackerKinds(t, fset, module, files)
	for _, want := range []string{"huly", "plan-store"} {
		if !kinds[want] {
			t.Errorf("tracker kinds read from the registrations = %v, want %q among them", kinds, want)
		}
	}
}

type couplingFakeReporter struct{ errors []string }

func (f *couplingFakeReporter) Errorf(format string, _ ...any) {
	f.errors = append(f.errors, format)
}

func writeCouplingFixture(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	files["go.mod"] = "module example.com/m\n\ngo 1.22\n"
	for rel, src := range files {
		p := filepath.Join(dir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(src), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

const couplingFixtureAdapter = `package acme

import "example.com/m/internal/registry"

// Kind is the kind this package registers.
const Kind = "acme"

func init() { registry.Trackers.RegisterWithMeta(Kind, nil, registry.TrackerMeta{}) }
`

// TestTrackerCoupling_CatchesRealBreaks proves the guard can fail: a core
// file that compares with a kind literal, or imports an adapter other than
// blank in the registration file, is reported; a comment naming the kind
// and the blank registration import are not.
func TestTrackerCoupling_CatchesRealBreaks(t *testing.T) {
	cases := []struct {
		name  string
		files map[string]string
		want  int
	}{
		{
			name: "literal in core",
			files: map[string]string{
				"internal/core/core.go": "package core\n\nfunc isAcme(kind string) bool { return kind == \"ACME\" }\n",
			},
			want: 1,
		},
		{
			name: "named import in core",
			files: map[string]string{
				"internal/core/core.go": "package core\n\nimport \"example.com/m/internal/tracker/acme\"\n\nvar _ = acme.Kind\n",
			},
			want: 1,
		},
		{
			name: "comment and registration import",
			files: map[string]string{
				"internal/core/core.go": "package core\n\n// An acme tracker reads each description separately.\nfunc f() {}\n",
				"cmd/sortie/main.go":    "package main\n\nimport _ \"example.com/m/internal/tracker/acme\"\n\nfunc main() {}\n",
			},
			want: 0,
		},
		{
			name: "adapter imports another adapter",
			files: map[string]string{
				"internal/tracker/other/other.go": "package other\n\nimport \"example.com/m/internal/tracker/acme\"\n\nvar _ = acme.Kind\n",
			},
			want: 1,
		},
		{
			name: "adapter imports its own subpackage",
			files: map[string]string{
				"internal/tracker/acme/markup/markup.go": "package markup\n",
				"internal/tracker/acme/render.go":        "package acme\n\nimport \"example.com/m/internal/tracker/acme/markup\"\n\nvar _ = markup.X\n",
			},
			want: 0,
		},
		{
			name: "unresolvable kind",
			files: map[string]string{
				"internal/tracker/other/other.go": "package other\n\nimport \"example.com/m/internal/registry\"\n\nfunc kind() string { return \"x\" }\n\nfunc init() { registry.Trackers.Register(kind(), nil) }\n",
			},
			want: 1,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tc.files["internal/tracker/acme/acme.go"] = couplingFixtureAdapter
			tc.files["internal/registry/registry.go"] = "package registry\n"
			r := &couplingFakeReporter{}
			if checkTrackerCoupling(r, writeCouplingFixture(t, tc.files)) == 0 {
				t.Fatal("parsed zero files")
			}
			if len(r.errors) != tc.want {
				t.Errorf("reported %d problems (%v), want %d", len(r.errors), r.errors, tc.want)
			}
		})
	}
}
