// Command logsfake is a stand-in for GET .../command-history/{id}/logs, for the
// self-test of the reader in e2e-p4-reader.sh. The command id picks what it
// does wrong (or right); every wrong answer must make the reader fail.
//
//	good       correct pages
//	small      correct pages of a 300-byte output (GET /blob?small=1 is its bytes)
//	gapped     bytes [100,200) are a gap, as the real API reports it
//	hole       a page's data is one byte shorter than its offsets say
//	overlap    the second page starts five bytes early
//	skip       the second page starts ten bytes late, with no gap declared
//	badhash    one byte of the output differs
//	stuck      empty pages that never end
//	earlydone  done before the end
//	live       all data, but never done
//	err500     HTTP 500
//	notjson    HTTP 200 with a body that is not JSON
//	badbase64  data that is not base64
//	wrongid    an answer for another command
//	NAME       with -dir, the bytes of NAME.stdout / NAME.stderr, paged correctly
//	utf8       ignores encoding=base64 and answers utf8
//
// GET /blob answers the bytes the good command has, so the self-test can hash
// them. -addr-file receives the listen address once it is ready.
package main

import (
	"encoding/base64"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
)

const fullSize = 10000

// blob is the output of a command: fullSize bytes, 300 for the commands whose
// id starts with "small".
func blob(small bool) []byte {
	n := fullSize
	if small {
		n = 300
	}
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i*31 + 7)
	}
	return b
}

// dir, when set, holds the output of commands as files NAME.stdout and
// NAME.stderr: a command with such a file serves it, correctly paged.
var dir string

func main() {
	listen := flag.String("listen", "127.0.0.1:0", "address")
	flag.StringVar(&dir, "dir", "", "directory of NAME.stdout and NAME.stderr files to serve")
	addrFile := flag.String("addr-file", "", "file that receives the address")
	flag.Parse()
	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		log.Fatal(err)
	}
	if *addrFile != "" {
		if err := os.WriteFile(*addrFile, []byte(ln.Addr().String()+"\n"), 0o600); err != nil {
			log.Fatal(err)
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /blob", func(w http.ResponseWriter, r *http.Request) { w.Write(blob(r.URL.Query().Get("small") != "")) })
	mux.HandleFunc("GET /api/v1/sandboxes/{sbx}/command-history/{cmd}/logs", logs)
	log.Fatal(http.Serve(ln, mux))
}

func logs(w http.ResponseWriter, r *http.Request) {
	cmd := r.PathValue("cmd")
	q := r.URL.Query()
	stream := q.Get("stream")
	offset, _ := strconv.Atoi(q.Get("offset"))
	limit, _ := strconv.Atoi(q.Get("limit"))
	if limit < 1 {
		limit = 1 << 20
	}
	data := blob(strings.HasPrefix(cmd, "small"))
	if dir != "" && stream != "" && !strings.ContainsAny(cmd+stream, "/\\.") {
		if b, err := os.ReadFile(dir + "/" + cmd + "." + stream); err == nil {
			data = b
		}
	}
	size := len(data)
	if cmd == "badhash" {
		data[5000] ^= 0x55
	}
	switch cmd {
	case "err500":
		http.Error(w, `{"ok":false,"status":500}`, http.StatusInternalServerError)
		return
	case "notjson":
		w.Write([]byte("<html>no</html>"))
		return
	}
	start := offset
	end := min(start+limit, size)
	done := false
	switch cmd {
	case "gapped":
		switch {
		case start >= 100 && start < 200:
			start = 200
			end = min(start+limit, size)
		case start < 100:
			end = min(end, 100)
		}
	case "overlap":
		if offset > 0 {
			start = offset - 5
			end = min(start+limit, size)
		}
	case "skip":
		if offset > 0 && offset+10 < size {
			start = offset + 10
			end = min(start+limit, size)
		}
	case "stuck":
		start, end = offset, offset
	case "earlydone":
		if start >= size/2 {
			end = start + 1
			done = true
		}
	}
	chunk := data[min(start, size):max(min(end, size), min(start, size))]
	next := end
	if next < start {
		next = start
	}
	if cmd == "hole" && start > 0 && len(chunk) > 1 {
		chunk = chunk[:len(chunk)-1]
	}
	if next >= size && cmd != "live" && cmd != "stuck" && cmd != "earlydone" {
		done = true
	}
	enc := "base64"
	text := base64.StdEncoding.EncodeToString(chunk)
	switch cmd {
	case "badbase64":
		text = "!!!not base64!!!"
	case "utf8":
		enc, text = "utf8", string(chunk)
	}
	id := cmd
	if cmd == "wrongid" {
		id = "someone-else"
	}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(map[string]any{
		"ok": true, "type": "command.logs", "commandId": id, "stream": stream,
		"offset": start, "nextOffset": next, "size": size, "encoding": enc,
		"data": text, "done": done,
	}); err != nil {
		fmt.Fprintln(os.Stderr, "logsfake:", err)
	}
}
