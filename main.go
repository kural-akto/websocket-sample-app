package main

import (
	"log"
	"net/http"
	"os"
)

func main() {
	addr := envOr("ADDR", ":8088")
	certFile := "cert.pem"
	keyFile := "key.pem"

	// Generate self-signed certificate if it doesn't exist
	if err := genSelfSignedCert(certFile, keyFile); err != nil {
		log.Fatalf("Failed to generate certificate: %v", err)
	}

	// Verify certificate can be loaded
	if err := verifyCertificate(certFile, keyFile); err != nil {
		log.Fatalf("Failed to load certificate: %v", err)
	}

	hub := NewHub(200)
	go hub.Run()

	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", handleHealth)
	mux.HandleFunc("POST /api/auth/token", handleIssueToken)
	mux.HandleFunc("GET /api/events", handleGetEvents(hub))
	mux.HandleFunc("GET /api/stats", handleStats(hub))
	mux.HandleFunc("GET /ws", handleWebSocket(hub))

	log.Printf("chat server listening on https://localhost%s", addr)
	log.Printf("  1) POST https://localhost%s/api/auth/token  → get JWT per user", addr)
	log.Printf("  2) WSS  wss://localhost%s/ws  (requestId in JSON body)", addr)

	if err := http.ListenAndServeTLS(addr, certFile, keyFile, mux); err != nil {
		log.Fatal(err)
	}
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
