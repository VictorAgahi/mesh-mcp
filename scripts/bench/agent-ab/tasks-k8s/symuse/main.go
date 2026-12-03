// symuse prints the packages that call a package-level function, resolved with go/types (not by name matching).
//
//	zz-symuse PKGPATH:FUNC[,PKGPATH:FUNC...] IMPORTER...
//
// IMPORTER... are the packages to inspect (the direct importers of the PKGPATHs, from `go list`). A call is a call
// expression, in a non-test file built for the current GOOS/GOARCH, whose callee is the function FUNC of PKGPATH; the
// defining package itself is skipped. One output line "PKGPATH:FUNC caller" per calling package. The packages are
// type-checked from source (the vendored x/tools cannot read the export data of this Go release). Built inside the unsplit tree by truth.py (it needs the vendored x/tools).
package main

import (
	"fmt"
	"go/ast"
	"go/types"
	"os"
	"sort"
	"strings"

	"golang.org/x/tools/go/packages"
)

func callee(fun ast.Expr) *ast.Ident {
	for {
		switch f := fun.(type) {
		case *ast.ParenExpr:
			fun = f.X
		case *ast.IndexExpr:
			fun = f.X
		case *ast.IndexListExpr:
			fun = f.X
		case *ast.Ident:
			return f
		case *ast.SelectorExpr:
			return f.Sel
		default:
			return nil
		}
	}
}

func main() {
	if len(os.Args) < 3 {
		fmt.Fprintln(os.Stderr, "usage: symuse PKGPATH:FUNC[,...] IMPORTER...")
		os.Exit(2)
	}
	targets, pats := strings.Split(os.Args[1], ","), os.Args[2:]
	cfg := &packages.Config{Mode: packages.LoadAllSyntax, Tests: false}
	pkgs, err := packages.Load(cfg, pats...)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	var out []string
	bad := 0
	for _, p := range pkgs {
		if len(p.Errors) > 0 {
			bad++
			fmt.Fprintln(os.Stderr, "error in", p.PkgPath, p.Errors[0])
			continue
		}
		seen := map[string]bool{}
		for _, f := range p.Syntax {
			ast.Inspect(f, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				id := callee(call.Fun)
				if id == nil {
					return true
				}
				fn, ok := p.TypesInfo.Uses[id].(*types.Func)
				if !ok || fn.Pkg() == nil || fn.Pkg().Path() == p.PkgPath || fn.Type().(*types.Signature).Recv() != nil {
					return true
				}
				if key := fn.Pkg().Path() + ":" + fn.Name(); !seen[key] {
					for _, t := range targets {
						if t == key {
							seen[key] = true
							out = append(out, key+" "+p.PkgPath)
						}
					}
				}
				return true
			})
		}
	}
	sort.Strings(out)
	for _, o := range out {
		fmt.Println(o)
	}
	if bad > 0 {
		fmt.Fprintf(os.Stderr, "%d packages had load errors\n", bad)
		os.Exit(1)
	}
}
