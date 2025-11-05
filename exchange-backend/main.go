package main

import (
	"log"
	"net/http"
	"os"
	"time"

	"exchange.com/api"
	"exchange.com/engine"
	"exchange.com/persistence"
)

func main() {
	// --- Configuration from Environment Variables ---
	dbHost := os.Getenv("DB_HOST")
	dbPort := os.Getenv("DB_PORT")
	dbUser := os.Getenv("DB_USER")
	dbPassword := os.Getenv("DB_PASSWORD")
	dbName := os.Getenv("DB_NAME")
	redisHost := os.Getenv("REDIS_HOST")
	redisPort := os.Getenv("REDIS_PORT")
	instrument := os.Getenv("INSTRUMENT")

	if instrument == "" {
		instrument = "BTC-USD"
	}

	// --- 1. Initialize Persistence Layer (Postgres) ---
	postgresDB, err := persistence.NewPostgresDB(dbHost, dbPort, dbUser, dbPassword, dbName)
	if err != nil {
		log.Fatalf("FATAL: Could not initialize Postgres: %v", err)
	}

	// --- 2. Initialize Cache Layer (Redis) ---
	redisCache, err := persistence.NewRedisCache(redisHost, redisPort)
	if err != nil {
		// Log warning but continue if cache is not strictly required for core function
		log.Printf("WARNING: Could not initialize Redis: %v. Continuing without Redis cache.", err)
	}

	// --- 3. Initialize Matching Engine ---
	// The engine handles state recovery internally upon creation.
	matchingEngine := engine.NewMatchingEngine(instrument, postgresDB, redisCache)

	// Note: stream forwarding to clients is handled by the API layer (SSE),
	// so we no longer start the engine's internal StreamBroadcast logger here.

	// --- 4. Initialize HTTP API ---
	router := api.NewExchangeAPI(matchingEngine, postgresDB, redisCache, instrument)

	server := &http.Server{
		Addr:         ":8080",
		Handler:      router,
		ReadTimeout:  1 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	log.Printf("Starting Exchange Service for %s on port 8080...", instrument)

	// Start the HTTP server
	if err := server.ListenAndServe(); err != http.ErrServerClosed {
		log.Fatalf("FATAL: HTTP server failed: %v", err)
	}
}
