package main

import (
	"log"
	"net/http"
	"os"
)

func main() {
	addr := envOr("ADDR", ":8088")
	hub := NewHub(200)
	go hub.Run()

	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", handleHealth)
	mux.HandleFunc("POST /api/auth/token", handleIssueToken)
	mux.HandleFunc("GET /api/events", handleGetEvents(hub))
	mux.HandleFunc("GET /api/stats", handleStats(hub))
	mux.HandleFunc("GET /ws", handleWebSocket(hub))

	log.Printf("chat server listening on http://localhost%s", addr)
	log.Printf("  1) POST http://localhost%s/api/auth/token  → get JWT per user", addr)
	log.Printf("  2) WS    ws://localhost%s/ws  (Authorization: Bearer <jwt> on connect, or userId+username in body)", addr)

	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Fatal(err)
	}
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
