package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/fdcs99/biligo-lite/internal/httpapi"
	"github.com/fdcs99/biligo-lite/internal/store"
	"github.com/fdcs99/biligo-lite/internal/webui"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:18080", "HTTP listen address")
	dataDir := flag.String("data", "./data", "SQLite data directory")
	flag.Parse()

	dbPath := filepath.Join(*dataDir, "biligo-lite.db")
	st, err := store.Open(dbPath)
	if err != nil {
		log.Fatalf("open db failed: %v", err)
	}
	defer st.Close()

	webFS, err := webui.FS()
	if err != nil {
		log.Fatalf("load embedded web ui failed: %v", err)
	}

	rt := httpapi.NewRuntime(st, webFS)
	srv := &http.Server{
		Addr:              *addr,
		Handler:           rt.Router,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		log.Printf("Biligo Lite running at http://%s (db: %s)", *addr, dbPath)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http server failed: %v", err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop

	log.Println("Shutting down Biligo Lite...")
	rt.Runner.Shutdown()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)
}
