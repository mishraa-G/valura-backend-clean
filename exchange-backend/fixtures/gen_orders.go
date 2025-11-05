package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"math/rand"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/google/uuid"
)

// Order structure for submission (subset of models.Order)
type Order struct {
	ClientID   string  `json:"client_id"`
	Instrument string  `json:"instrument"`
	Side       string  `json:"side"`
	Type       string  `json:"type"`
	Price      float64 `json:"price,omitempty"`
	Quantity   float64 `json:"quantity"`
}

const (
	baseURL     = "http://localhost:8080/orders"
	instrument  = "BTC-USD"
	priceCenter = 70000.0
	priceRange  = 100.0
	clientCount = 1000
)

// default order count; can be overridden via ORDER_COUNT env var for safe testing
var orderCount = 100000
var submitDelayMs = 0 // milliseconds between submissions, can be set via SUBMIT_DELAY_MS env var

var clients []string

func init() {
	// Pre-generate client IDs
	for i := 0; i < clientCount; i++ {
		clients = append(clients, fmt.Sprintf("Client-%d", i))
	}
	rand.Seed(time.Now().UnixNano())

	// Allow overriding the order count with an env var for quicker tests
	if v := os.Getenv("ORDER_COUNT"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			orderCount = n
		}
	}
	if v := os.Getenv("SUBMIT_DELAY_MS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			submitDelayMs = n
		}
	}
}

func generateRandomOrder(isBuy bool) Order {
	side := "buy"
	if !isBuy {
		side = "sell"
	}

	// Generate price close to the center
	priceOffset := rand.Float64() * priceRange * 2
	price := priceCenter - priceRange + priceOffset

	// Quantities between 0.01 and 5.0
	// Round to 2 decimal places (previous code used math.Round which rounded to integer
	// and could produce 0.0 for small values). Use 2-decimal rounding to keep non-zero quantities.
	rawQty := rand.Float64()*4.99 + 0.01
	quantity := math.Round(rawQty*100) / 100

	return Order{
		ClientID:   clients[rand.Intn(clientCount)],
		Instrument: instrument,
		Side:       side,
		Type:       "limit",
		Price:      math.Round(price*100) / 100, // Round to 2 decimal places
		Quantity:   quantity,
	}
}

func submitOrder(order Order, idempotencyKey string) error {
	orderJSON, _ := json.Marshal(order)

	// Implement a small retry loop for transient 503/429 or network errors.
	// Use exponential backoff with jitter.
	maxAttempts := 5
	client := &http.Client{Timeout: 5 * time.Second}
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		req, err := http.NewRequest("POST", baseURL, bytes.NewBuffer(orderJSON))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", idempotencyKey)

		resp, err := client.Do(req)
		if err != nil {
			// Network error -> retry
			if attempt == maxAttempts {
				return fmt.Errorf("http error after %d attempts: %w", attempt, err)
			}
			backoff := time.Duration(math.Pow(2, float64(attempt))) * 50 * time.Millisecond
			// add jitter
			backoff += time.Duration(rand.Intn(100)) * time.Millisecond
			log.Printf("Network error submitting order (attempt %d/%d): %v; retrying in %s", attempt, maxAttempts, err, backoff)
			time.Sleep(backoff)
			continue
		}

		// Ensure body closed for each attempt
		var body map[string]interface{}
		json.NewDecoder(resp.Body).Decode(&body)
		resp.Body.Close()

		if resp.StatusCode == http.StatusCreated || resp.StatusCode == http.StatusAccepted {
			return nil
		}

		// On server busy (503) or too many requests (429) retry; else return error.
		if resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode == http.StatusTooManyRequests {
			if attempt == maxAttempts {
				return fmt.Errorf("failed submission, status: %d, body: %v", resp.StatusCode, body)
			}
			backoff := time.Duration(math.Pow(2, float64(attempt))) * 50 * time.Millisecond
			backoff += time.Duration(rand.Intn(100)) * time.Millisecond
			log.Printf("Server busy (status %d) on attempt %d/%d; retrying in %s", resp.StatusCode, attempt, maxAttempts, backoff)
			time.Sleep(backoff)
			continue
		}

		// Other non-retriable status: return error immediately
		return fmt.Errorf("failed submission, status: %d, body: %v", resp.StatusCode, body)
	}
	return fmt.Errorf("failed submission after %d attempts", maxAttempts)
}

func main() {
	log.Printf("Starting to submit %d limit orders...", orderCount)
	startTime := time.Now()

	buyCount := 0
	sellCount := 0

	for i := 0; i < orderCount; i++ {
		isBuy := rand.Intn(2) == 0
		if isBuy {
			buyCount++
		} else {
			sellCount++
		}

		order := generateRandomOrder(isBuy)
		idempotencyKey := uuid.New().String()

		if err := submitOrder(order, idempotencyKey); err != nil {
			log.Printf("Error submitting order %d: %v", i+1, err)
		}

		// Optional throttle between submissions to avoid overwhelming the server
		if submitDelayMs > 0 {
			time.Sleep(time.Duration(submitDelayMs) * time.Millisecond)
		}

		if (i+1)%10000 == 0 {
			log.Printf("... Submitted %d orders.", i+1)
		}
	}

	duration := time.Since(startTime)
	log.Printf("Completed submission of %d orders in %s (%.2f orders/sec).",
		orderCount, duration, float64(orderCount)/duration.Seconds())
	log.Printf("Bids: %d, Asks: %d", buyCount, sellCount)
	log.Println("Initial order book should now be primed. Run load test next.")

	// --- Burst of Market Orders to test matching ---
	log.Println("\nSubmitting a burst of market orders to test matching...")
	for i := 0; i < 500; i++ {
		side := "sell"
		if i%2 == 0 {
			side = "buy"
		}
		marketOrder := Order{
			ClientID:   clients[rand.Intn(clientCount)],
			Instrument: instrument,
			Side:       side,
			Type:       "market",
			Quantity:   0.05 + rand.Float64()*0.1, // Small random quantity
		}
		idempotencyKey := "market-burst-" + uuid.New().String()
		if err := submitOrder(marketOrder, idempotencyKey); err != nil {
			log.Printf("Error submitting market order %d: %v", i+1, err)
		}
	}
	log.Println("Market order burst complete.")
}
