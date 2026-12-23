package qemu

import (
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// lazyBlockdevs returns the -blockdev values of argv in order.
func lazyBlockdevs(argv []string) []string {
	var out []string
	for i := 0; i+1 < len(argv); i++ {
		if argv[i] == "-blockdev" {
			out = append(out, argv[i+1])
		}
	}
	return out
}

// lazyWithout returns argv without its -blockdev options.
func lazyWithout(argv []string) []string {
	var out []string
	for i := 0; i < len(argv); i++ {
		if argv[i] == "-blockdev" {
			i++
			continue
		}
		out = append(out, argv[i])
	}
	return out
}

const lazyCacheOff = ",file.cache.direct=off,file.cache.no-flush=off"

// TestLazyArgsGolden pins the -blockdev graph of all four launch forms, with
// and without Config.Lazy, as literals; every other option must be the same
// with and without Lazy (nil Lazy is the 2a argv, byte for byte).
func TestLazyArgsGolden(t *testing.T) {
	cfg := testConfig(t)
	cfg.Network = testNetwork(t)
	cfg.BasePath = filepath.Join(filepath.Dir(cfg.DiskPath), "image", "root.qcow2")
	sock := filepath.Join(cfg.WorkDir, "lazy.sock")
	lazy := &LazyBacking{SocketPath: sock, ReconnectSeconds: 30}

	lazyNode := func(path string) string {
		return "driver=qcow2,node-name=lazy,read-only=on,backing=base,file.driver=nbd,file.node-name=lazyfile," +
			"file.server.type=unix,file.server.path=" + path + ",file.export=lazy,file.reconnect-delay=30"
	}
	jailedBase := func(fd string) string {
		return "driver=qcow2,node-name=base,read-only=on,file.driver=file,file.node-name=basefile,file.filename=/proc/self/fd/" + fd + lazyCacheOff
	}
	jailedOverlay := func(backing, fd string) string {
		return "driver=qcow2,node-name=rootdisk,lazy-refcounts=off,backing=" + backing +
			",file.driver=file,file.node-name=rootfile,file.filename=/proc/self/fd/" + fd + lazyCacheOff
	}
	plainRoot := "driver=qcow2,node-name=rootdisk,lazy-refcounts=off,file.driver=file,file.node-name=rootfile,file.filename=" + cfg.DiskPath + lazyCacheOff

	forms := []struct {
		name    string
		render  func(Config) ([]string, error)
		without []string // -blockdev values with Lazy nil
		with    []string // -blockdev values with Lazy set
	}{
		{"Args", Config.Args,
			[]string{plainRoot},
			[]string{
				"driver=qcow2,node-name=base,read-only=on,file.driver=file,file.node-name=basefile,file.filename=" + cfg.BasePath + lazyCacheOff,
				lazyNode(sock),
				"driver=qcow2,node-name=rootdisk,lazy-refcounts=off,backing=lazy,file.driver=file,file.node-name=rootfile,file.filename=" + cfg.DiskPath + lazyCacheOff,
			}},
		{"JailedArgs", Config.JailedArgs,
			[]string{jailedBase("8"), jailedOverlay("base", "9")},
			[]string{jailedBase("8"), lazyNode("/control/lazy.sock"), jailedOverlay("lazy", "9")}},
		{"MaintenanceArgs", Config.MaintenanceArgs,
			[]string{jailedBase("5"), jailedOverlay("base", "6")},
			[]string{jailedBase("5"), lazyNode("/control/lazy.sock"), jailedOverlay("lazy", "6")}},
		{"PlainMaintenanceArgs", Config.PlainMaintenanceArgs,
			[]string{plainRoot},
			[]string{
				"driver=qcow2,node-name=base,read-only=on,file.driver=file,file.node-name=basefile,file.filename=" + cfg.BasePath + lazyCacheOff,
				lazyNode(sock),
				"driver=qcow2,node-name=rootdisk,lazy-refcounts=off,backing=lazy,file.driver=file,file.node-name=rootfile,file.filename=" + cfg.DiskPath + lazyCacheOff,
			}},
	}
	for _, f := range forms {
		t.Run(f.name, func(t *testing.T) {
			plain, err := f.render(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if got := lazyBlockdevs(plain); !slices.Equal(got, f.without) {
				t.Fatalf("nil Lazy -blockdev\n got: %q\nwant: %q", got, f.without)
			}
			withLazy := cfg
			withLazy.Lazy = lazy
			got, err := f.render(withLazy)
			if err != nil {
				t.Fatal(err)
			}
			if gb := lazyBlockdevs(got); !slices.Equal(gb, f.with) {
				t.Fatalf("Lazy -blockdev\n got: %q\nwant: %q", gb, f.with)
			}
			if !slices.Equal(lazyWithout(got), lazyWithout(plain)) {
				t.Fatalf("Lazy changed another option\n got: %q\nwant: %q", lazyWithout(got), lazyWithout(plain))
			}
			// The graph sits where the disk was: before every -device.
			if i, j := slices.Index(got, "-blockdev"), slices.Index(got, "-device"); j >= 0 && i > j {
				t.Fatalf("-blockdev at %d after -device at %d", i, j)
			}
		})
	}
}

func TestLazyBackingValidation(t *testing.T) {
	cfg := testConfig(t)
	cfg.Network = testNetwork(t)
	cfg.BasePath = filepath.Join(cfg.WorkDir, "base.qcow2")
	good := filepath.Join(cfg.WorkDir, "lazy.sock")
	tests := []struct {
		name   string
		lazy   LazyBacking
		base   string
		reason string // for the non-jailed forms
		// jailedReason applies to the jailed forms, which ignore the path.
		jailedReason string
	}{
		{name: "valid", lazy: LazyBacking{SocketPath: good, ReconnectSeconds: 1}, base: cfg.BasePath},
		{name: "valid max", lazy: LazyBacking{SocketPath: good, ReconnectSeconds: 3600}, base: cfg.BasePath},
		{name: "delay zero", lazy: LazyBacking{SocketPath: good}, base: cfg.BasePath, reason: "reconnect delay 0", jailedReason: "reconnect delay 0"},
		{name: "delay 3601", lazy: LazyBacking{SocketPath: good, ReconnectSeconds: 3601}, base: cfg.BasePath, reason: "reconnect delay 3601", jailedReason: "reconnect delay 3601"},
		{name: "relative socket", lazy: LazyBacking{SocketPath: "lazy.sock", ReconnectSeconds: 5}, base: cfg.BasePath, reason: "not absolute"},
		{name: "empty socket", lazy: LazyBacking{ReconnectSeconds: 5}, base: cfg.BasePath, reason: "lazy socket"},
		{name: "unclean socket", lazy: LazyBacking{SocketPath: good + "/../x", ReconnectSeconds: 5}, base: cfg.BasePath, reason: "not clean"},
		{name: "comma in socket", lazy: LazyBacking{SocketPath: good + ",file.export=x", ReconnectSeconds: 5}, base: cfg.BasePath, reason: "option syntax"},
		{name: "missing base path", lazy: LazyBacking{SocketPath: good, ReconnectSeconds: 5}, reason: "BasePath"},
		{name: "comma in base path", lazy: LazyBacking{SocketPath: good, ReconnectSeconds: 5}, base: "/x,y", reason: "option syntax"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := cfg
			c.BasePath = tt.base
			c.Lazy = &tt.lazy
			for name, render := range map[string]func(Config) ([]string, error){
				"Args": Config.Args, "PlainMaintenanceArgs": Config.PlainMaintenanceArgs,
			} {
				_, err := render(c)
				if (tt.reason == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), tt.reason)) {
					t.Errorf("%s: err = %v, want %q", name, err, tt.reason)
				}
			}
			for name, render := range map[string]func(Config) ([]string, error){
				"JailedArgs": Config.JailedArgs, "MaintenanceArgs": Config.MaintenanceArgs,
			} {
				_, err := render(c)
				if (tt.jailedReason == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), tt.jailedReason)) {
					t.Errorf("%s: err = %v, want %q", name, err, tt.jailedReason)
				}
			}
		})
	}
}

// TestJailedLazyUsesJailerPath: the jailed forms render the jailer's constant,
// never SocketPath.
func TestJailedLazyUsesJailerPath(t *testing.T) {
	cfg := testConfig(t)
	cfg.Network = testNetwork(t)
	cfg.Lazy = &LazyBacking{SocketPath: "/host/only/lazy.sock", ReconnectSeconds: 7}
	for name, render := range map[string]func(Config) ([]string, error){"JailedArgs": Config.JailedArgs, "MaintenanceArgs": Config.MaintenanceArgs} {
		argv, err := render(cfg)
		if err != nil {
			t.Fatal(err)
		}
		joined := strings.Join(argv, " ")
		if !strings.Contains(joined, "file.server.path=/control/lazy.sock,") || strings.Contains(joined, "/host/only") {
			t.Errorf("%s: %q", name, joined)
		}
	}
}
