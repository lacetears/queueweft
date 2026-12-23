package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"time"
)

func (n *Node) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) { w.Write(encode(n.status())) })
	mux.HandleFunc("GET /explain", func(w http.ResponseWriter, r *http.Request) {
		n.mu.Lock()
		b := encode(n.q.explain(r.URL.Query().Get("id")))
		n.mu.Unlock()
		w.Write(b)
	})
	for _, path := range []string{"/peer", "/command"} {
		mux.HandleFunc("POST "+path, func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Content-Type") != "application/json" || r.Header.Get("Origin") != "" {
				http.Error(w, "local JSON only", 403)
				return
			}
			var m RPC
			var c Command
			var dst any = &m
			limit := int64(64 << 20)
			if path == "/command" {
				dst = &c
				limit = 4096
			}
			d := json.NewDecoder(http.MaxBytesReader(w, r.Body, limit))
			d.DisallowUnknownFields()
			if d.Decode(dst) != nil || d.Decode(&struct{}{}) != io.EOF {
				http.Error(w, "invalid request", 400)
				return
			}
			if path == "/peer" {
				w.Write(encode(n.receive(m)))
			} else {
				w.Write(encode(n.command(c)))
			}
		})
	}
	return mux
}
func serve(port, id int, dir string, init bool) {
	if id < 1 || id > 3 {
		log.Fatal("member must be 1, 2 or 3")
	}
	if init {
		if err := os.Mkdir(dir, 0700); err != nil {
			log.Fatal(err)
		}
	}
	lock, err := os.Open(dir)
	if err != nil {
		log.Fatal(err)
	}
	defer lock.Close()
	if syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) != nil {
		log.Fatal("cannot lock member directory")
	}
	path := filepath.Join(dir, "state")
	if init {
		if err = save(path, Disk{Member: id, Port: port, Image: Image{Snapshot: fresh()}}, nil); err != nil {
			log.Fatal(err)
		}
	}
	d, err := load(path)
	if err != nil {
		log.Fatal(err)
	}
	if d.Member != id || d.Port != port {
		log.Fatal("wrong member or port for directory")
	}
	n := &Node{path: path, d: d, q: d.Image.replay()}
	n.reset()
	go func() {
		for range time.Tick(85 * time.Millisecond) {
			n.tick()
		}
	}()
	s := http.Server{Addr: fmt.Sprintf("127.0.0.1:%d", port+id), Handler: n.handler(), ReadTimeout: 3 * time.Second, WriteTimeout: 5 * time.Second, IdleTimeout: 10 * time.Second}
	log.Fatal(s.ListenAndServe())
}
func get(endpoint string, dst any) bool {
	resp, err := transport.Get(endpoint)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	return json.NewDecoder(resp.Body).Decode(dst) == nil
}
func main() {
	log.SetFlags(0)
	a := os.Args[1:]
	if len(a) == 0 || a[0] == "--help" {
		fmt.Println("qw init|start MEMBER DIR | status | explain JOB | send JSON  (QW_PORT defaults to 9400)")
		return
	}
	port := 9400
	if s := os.Getenv("QW_PORT"); s != "" {
		port, _ = strconv.Atoi(s)
	}
	if port < 1024 || port > 65532 {
		log.Fatal("invalid QW_PORT")
	}
	switch a[0] {
	case "init", "start":
		if len(a) != 3 {
			log.Fatal("expected MEMBER DIR")
		}
		id, _ := strconv.Atoi(a[1])
		serve(port, id, a[2], a[0] == "init")
	case "status":
		count := 0
		leaders := 0
		for id := 1; id <= 3; id++ {
			var s Status
			if get(url(port, id)+"/status", &s) {
				fmt.Println(string(encode(s)))
				count++
				if s.RecentMajority {
					leaders++
				}
			} else {
				fmt.Printf("member %d unreachable\n", id)
			}
		}
		if count < 2 || leaders != 1 {
			fmt.Println("Check member processes and election progress. Avoid blind retries.")
			os.Exit(3)
		}
		if count < 3 {
			fmt.Println("Degraded redundancy. Check the missing member and its original data directory.")
			os.Exit(3)
		}
	case "explain", "send":
		if len(a) != 2 {
			log.Fatal("expected job ID or JSON command")
		}
		for id := 1; id <= 3; id++ {
			base := url(port, id)
			var s Status
			if !get(base+"/status", &s) || !s.Leader {
				continue
			}
			if a[0] == "explain" {
				if !label.MatchString(a[1]) {
					log.Fatal("invalid job ID")
				}
				var e Explanation
				if s.RecentMajority && get(base+"/explain?id="+a[1], &e) {
					fmt.Println(string(encode(e)))
					if e.Job == nil {
						os.Exit(2)
					}
					return
				}
			} else {
				if !json.Valid([]byte(a[1])) {
					log.Fatal("invalid JSON")
				}
				var r Result
				if post(base+"/command", json.RawMessage(a[1]), &r) == nil && r.Code != "not-leader" && r.Code != "unavailable" {
					fmt.Println(string(encode(r)))
					if r.Code != "ok" {
						os.Exit(2)
					}
					return
				}
			}
		}
		fmt.Println("No confirmed response. Check status and reuse the same request ID.")
		os.Exit(3)
	default:
		log.Fatal("unknown command. Use --help")
	}
}
