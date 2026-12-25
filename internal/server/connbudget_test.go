package server

// The install's connection check counts with
// infra/ansible/roles/bbraft_server/files/connections.json. These tests hold
// that file to the server's code, to every place the code opens a connection,
// and to the figures of docs/server.md. None needs a database.

import (
	"encoding/json/v2"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/lifecycle"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
)

const (
	connBudgetRoot = "../.."
	connBudgetFile = connBudgetRoot + "/infra/ansible/roles/bbraft_server/files/connections.json"
	connBudgetDocs = connBudgetRoot + "/docs/server.md"
)

// connBudget is the content of the budget file.
type connBudget struct {
	PoolMin int                       `json:"pool_min"`
	Roles   map[string]connBudgetRole `json:"roles"`
}

// connBudgetRole is what one role holds: its pools, each "P" (the default
// size) or a number, and its connections outside them.
type connBudgetRole struct {
	Pools     []any          `json:"pools"`
	Dedicated map[string]int `json:"dedicated"`
	ACME      map[string]int `json:"acme"`
}

// connBudgetStore is a store a server role opens.
type connBudgetStore struct {
	name  string      // as the role passes it to openStore
	role  config.Role // what it is opened as
	entry string      // the entry of the file that counts its pool; "": none
}

func connBudgetStores() []connBudgetStore {
	return []connBudgetStore{
		{"config.RoleAPI", config.RoleAPI, "api"},
		{"roleAgentStream", roleAgentStream, "api"},
		{"config.RoleLifecycle", config.RoleLifecycle, "lifecycle"},
		{"roleAgentDispatch", roleAgentDispatch, "lifecycle"},
		{"config.RoleNodeHub", config.RoleNodeHub, "nodehub"},
		{"config.RoleEdge", config.RoleEdge, "edge"},
		{"config.RoleWebhooks", config.RoleWebhooks, "webhooks"},
		{"config.RoleLogs", config.RoleLogs, "logs"},
		{"roleLogsLeases", roleLogsLeases, "logs"},
		// The bbraft_server role does not run it.
		{"config.RoleAIProxy", config.RoleAIProxy, ""},
	}
}

// connBudgetSite is a function that opens connections outside the pools.
type connBudgetSite struct {
	calls       int    // the connect calls in it
	entry, name string // where the file counts the connection
}

func connBudgetSites() map[string]connBudgetSite {
	return map[string]connBudgetSite{
		"internal/db.AcquireSandboxGuard": {1, "lifecycle", "sandbox guards"},
		"internal/db.ListenJobs":          {1, "lifecycle", "job LISTEN"},
		// The same listener connecting again.
		"internal/db.receive":                 {1, "lifecycle", "job LISTEN"},
		"internal/db.ListenAgentCommands":     {1, "lifecycle", "agent command LISTEN"},
		"internal/db.ListenAgentStream":       {1, "api", "event stream LISTEN"},
		"internal/db.listenNodes":             {1, "api", "node change LISTEN"},
		"internal/db.ListenEdgeRoutes":        {1, "edge", "route LISTEN"},
		"internal/db.ListenEdgeCertificates":  {1, "edge", "certificate LISTEN"},
		"internal/db.TryLockEdgeCertificates": {1, "edge", "certificate renewal lock"},
		"internal/db.ListenSandboxEvents":     {1, "webhooks", "sandbox event LISTEN"},
		"internal/db.TryLockOutputJob":        {1, "logs", "job locks"},
	}
}

// connBudgetFromCode is the file as the code's constants make it.
func connBudgetFromCode() connBudget {
	want := connBudget{
		PoolMin: 4, // pgxpool's default is max(4, runtime.NumCPU())
		Roles: map[string]connBudgetRole{
			"api": {Dedicated: map[string]int{"node change LISTEN": 1, "event stream LISTEN": 1}},
			"lifecycle": {Dedicated: map[string]int{
				"job LISTEN":           lifecycle.JobListeners,
				"agent command LISTEN": 1,
				"sandbox guards":       lifecycle.GuardConnections(),
			}},
			"nodehub": {},
			"edge": {
				Dedicated: map[string]int{"route LISTEN": 1},
				ACME:      map[string]int{"certificate LISTEN": 1, "certificate renewal lock": 1},
			},
			// The webhook and the telemetry fan-out listen each.
			"webhooks": {Dedicated: map[string]int{"sandbox event LISTEN": 2}},
			"logs":     {Dedicated: map[string]int{"job locks": len(db.OutputLockJobs())}},
		},
	}
	for _, store := range connBudgetStores() {
		if store.entry == "" {
			continue
		}
		role := want.Roles[store.entry]
		var size any = "P"
		if n := poolSize(store.role); n != 0 {
			size = float64(n) // as JSON numbers decode
		}
		role.Pools = append(role.Pools, size)
		want.Roles[store.entry] = role
	}
	return want
}

func readConnBudget(t *testing.T) connBudget {
	t.Helper()
	data, err := os.ReadFile(connBudgetFile)
	if err != nil {
		t.Fatal(err)
	}
	var file connBudget
	if err := json.Unmarshal(data, &file); err != nil {
		t.Fatal(err)
	}
	return file
}

// connBudgetCalls counts, over the sources of internal and cmd outside the
// tests, the calls that key names, by what it returns for them.
func connBudgetCalls(t *testing.T, key func(dir, function string, call *ast.CallExpr) (string, bool)) map[string]int {
	t.Helper()
	found := map[string]int{}
	fset := token.NewFileSet()
	for _, tree := range []string{"internal", "cmd"} {
		err := filepath.WalkDir(filepath.Join(connBudgetRoot, tree), func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() {
				// dbtest is the tests' own.
				if entry.Name() == "testdata" || entry.Name() == "dbtest" {
					return filepath.SkipDir
				}
				return nil
			}
			if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
			if err != nil {
				return err
			}
			dir, err := filepath.Rel(connBudgetRoot, filepath.Dir(path))
			if err != nil {
				return err
			}
			for _, decl := range file.Decls {
				function := "(package)"
				if fn, ok := decl.(*ast.FuncDecl); ok {
					function = fn.Name.Name
				}
				ast.Inspect(decl, func(node ast.Node) bool {
					if call, ok := node.(*ast.CallExpr); ok {
						if name, ok := key(filepath.ToSlash(dir), function, call); ok {
							found[name]++
						}
					}
					return true
				})
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	return found
}

// TestConnectionBudgetFileMatchesCode holds every number of the budget file to
// the constant of the code it stands for.
func TestConnectionBudgetFileMatchesCode(t *testing.T) {
	file, want := readConnBudget(t), connBudgetFromCode()
	if file.PoolMin != want.PoolMin {
		t.Errorf("pool_min = %d, want %d", file.PoolMin, want.PoolMin)
	}
	if got, roles := slices.Sorted(maps.Keys(file.Roles)), slices.Sorted(maps.Keys(want.Roles)); !slices.Equal(got, roles) {
		t.Fatalf("the file has the roles %v, the code %v", got, roles)
	}
	for name, code := range want.Roles {
		got := file.Roles[name]
		if !slices.Equal(got.Pools, code.Pools) || !maps.Equal(got.Dedicated, code.Dedicated) || !maps.Equal(got.ACME, code.ACME) {
			t.Errorf("%s: the file has pools %v, dedicated %v, acme %v; the code has pools %v, dedicated %v, acme %v",
				name, got.Pools, got.Dedicated, got.ACME, code.Pools, code.Dedicated, code.ACME)
		}
	}
}

// TestConnectionBudgetCountsEveryConnection finds every place that opens a
// pool for a role or a connection outside the pools: a new one fails here
// until the budget file counts it.
func TestConnectionBudgetCountsEveryConnection(t *testing.T) {
	file := readConnBudget(t)

	sites := connBudgetSites()
	connects := connBudgetCalls(t, func(dir, function string, call *ast.CallExpr) (string, bool) {
		selector, ok := call.Fun.(*ast.SelectorExpr)
		if !ok || !strings.HasPrefix(selector.Sel.Name, "Connect") {
			return "", false
		}
		pkg, ok := selector.X.(*ast.Ident)
		return dir + "." + function, ok && (pkg.Name == "pgx" || pkg.Name == "pgconn")
	})
	for name, calls := range connects {
		site, ok := sites[name]
		switch {
		case !ok:
			t.Errorf("%s opens a connection outside the pools that the budget does not know: count it in %s and here", name, connBudgetFile)
		case calls != site.calls:
			t.Errorf("%s has %d connect calls, the budget counts %d", name, calls, site.calls)
		}
	}
	claimed := map[string]bool{}
	for name, site := range sites {
		if connects[name] == 0 {
			t.Errorf("%s opens no connection any more: correct the budget", name)
		}
		role := file.Roles[site.entry]
		if role.Dedicated[site.name] == 0 && role.ACME[site.name] == 0 {
			t.Errorf("%s: the file does not count %q of %s", name, site.name, site.entry)
		}
		claimed[site.entry+"/"+site.name] = true
	}
	for entry, role := range file.Roles {
		for _, counted := range []map[string]int{role.Dedicated, role.ACME} {
			for name := range counted {
				if !claimed[entry+"/"+name] {
					t.Errorf("the file counts %q of %s, which nothing opens", name, entry)
				}
			}
		}
	}

	stores := connBudgetCalls(t, func(dir, _ string, call *ast.CallExpr) (string, bool) {
		fun, ok := call.Fun.(*ast.Ident)
		if dir != "internal/server" || !ok || fun.Name != "openStore" || len(call.Args) != 2 {
			return "", false
		}
		return types.ExprString(call.Args[1]), true
	})
	known := map[string]bool{}
	for _, store := range connBudgetStores() {
		known[store.name] = true
		if stores[store.name] == 0 {
			t.Errorf("no role opens a store for %s any more: correct the budget", store.name)
		}
	}
	for name := range stores {
		if !known[name] {
			t.Errorf("openStore(ctx, %s) is a pool that the budget does not know: count it in %s and here", name, connBudgetFile)
		}
	}
}

// connBudgetTotal is what the roles of one process hold at once on a host of
// cpus, as the file counts it.
func connBudgetTotal(file connBudget, cpus int, edge, acme bool) int {
	p := max(file.PoolMin, cpus)
	total := 0
	for name, role := range file.Roles {
		if name == "edge" && !edge {
			continue
		}
		for _, size := range role.Pools {
			if n, ok := size.(float64); ok {
				total += int(n)
			} else {
				total += p
			}
		}
		for _, n := range role.Dedicated {
			total += n
		}
		if acme {
			for _, n := range role.ACME {
				total += n
			}
		}
	}
	return total
}

// connBudgetRoleCell is the "Most at once" cell of a role's row.
func connBudgetRoleCell(role connBudgetRole) string {
	fixed, p := 0, false
	for _, size := range role.Pools {
		if n, ok := size.(float64); ok {
			fixed += int(n)
		} else {
			p = true
		}
	}
	for _, n := range role.Dedicated {
		fixed += n
	}
	word := func(n int) string {
		switch {
		case !p:
			return strconv.Itoa(n)
		case n == 0:
			return "P"
		}
		return "P + " + strconv.Itoa(n)
	}
	cell := word(fixed)
	if len(role.ACME) != 0 {
		with := fixed
		for _, n := range role.ACME {
			with += n
		}
		cell += " (" + word(with) + " with acme)"
	}
	return cell
}

// TestConnectionBudgetDocumented holds the two tables of docs/server.md,
// "Database connections", to the budget file.
func TestConnectionBudgetDocumented(t *testing.T) {
	file := readConnBudget(t)
	data, err := os.ReadFile(connBudgetDocs)
	if err != nil {
		t.Fatal(err)
	}
	_, section, ok := strings.Cut(string(data), "\n## Database connections\n")
	if !ok {
		t.Fatal("docs/server.md has no section \"Database connections\"")
	}
	section, _, _ = strings.Cut(section, "\n## ")

	for name, role := range file.Roles {
		row := regexp.MustCompile("(?m)^\\| `" + name + "` \\|.*\\| ([^|]+) \\|$").FindStringSubmatch(section)
		if row == nil {
			t.Errorf("docs/server.md has no row for %s", name)
			continue
		}
		if want := connBudgetRoleCell(role); row[1] != want {
			t.Errorf("docs/server.md, %s: most at once = %q, want %q", name, row[1], want)
		}
	}

	rows := regexp.MustCompile(`(?m)^\| (\d+(?: or \d+)?) \| (\d+) \| (\d+) \| (\d+) \|$`).FindAllStringSubmatch(section, -1)
	if len(rows) < 4 {
		t.Fatalf("docs/server.md has %d rows of totals by CPUs, want at least 4", len(rows))
	}
	for _, row := range rows {
		for word := range strings.SplitSeq(row[1], " or ") {
			cpus, err := strconv.Atoi(word)
			if err != nil {
				t.Fatal(err)
			}
			want := []int{
				connBudgetTotal(file, cpus, false, false),
				connBudgetTotal(file, cpus, true, false),
				connBudgetTotal(file, cpus, true, true),
			}
			got := make([]int, 0, len(want))
			for _, cell := range row[2:] {
				n, err := strconv.Atoi(cell)
				if err != nil {
					t.Fatal(err)
				}
				got = append(got, n)
			}
			if !slices.Equal(got, want) {
				t.Errorf("docs/server.md, %d CPUs: totals %v (without the edge, with it, with ACME), want %v", cpus, got, want)
			}
		}
	}
}
