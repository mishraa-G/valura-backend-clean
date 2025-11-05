package api

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"sync"
	"time"

	"exchange.com/engine"
	"exchange.com/metrics"
	"exchange.com/models"
	"exchange.com/persistence"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type ExchangeAPI struct {
	Engine     *engine.MatchingEngine
	DB         *persistence.PostgresDB
	Cache      *persistence.RedisCache
	Instrument string
	// SSE clients registry
	clients   map[chan string]struct{}
	clientsMu sync.RWMutex
}

// safeSend attempts a non-blocking send to the client channel and
// recovers from a panic if the channel has been closed concurrently.
// Returns (sent, closed) where closed=true means the channel was closed.
func (a *ExchangeAPI) safeSend(ch chan string, msg string) (bool, bool) {
	sent := false
	closed := false
	defer func() {
		if r := recover(); r != nil {
			// Likely send on closed channel
			closed = true
		}
	}()
	select {
	case ch <- msg:
		sent = true
	default:
		// drop for slow clients
	}
	return sent, closed
}

// NewExchangeAPI sets up the router and handlers.
func NewExchangeAPI(engine *engine.MatchingEngine, db *persistence.PostgresDB, cache *persistence.RedisCache, instrument string) http.Handler {
	a := &ExchangeAPI{
		Engine:     engine,
		DB:         db,
		Cache:      cache,
		Instrument: instrument,
		clients:    make(map[chan string]struct{}),
	}

	r := chi.NewRouter()

	// Public Read APIs
	r.Get("/healthz", a.HealthCheck)
	r.Handle("/metrics", promhttp.Handler())
	r.Get("/orderbook", a.GetOrderBook)
	r.Get("/trades", a.GetTrades)
	r.Get("/orders/{orderID}", a.GetOrderState)

	// Write APIs
	r.Post("/orders", a.PlaceOrder)
	r.Post("/orders/{orderID}/cancel", a.CancelOrder)
	r.Post("/admin/snapshot", a.RequestOrderBookSnapshot)

	// Streaming API
	r.Get("/stream", a.WebSocketHandler) // SSE endpoint

	// Start forwarding engine stream events to SSE clients
	a.startStreamForwarder()

	return r
}

// HealthCheck provides a simple operational status.
func (a *ExchangeAPI) HealthCheck(w http.ResponseWriter, r *http.Request) {
	// Check DB connection
	if err := a.DB.DB.Ping(); err != nil {
		http.Error(w, "Database connection failed", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("OK"))
}

// PlaceOrder handles POST /orders submissions.
func (a *ExchangeAPI) PlaceOrder(w http.ResponseWriter, r *http.Request) {
	var req models.Order

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	// 1. Mandatory Input Validation
	if req.ClientID == "" || req.Side == "" || req.Type == "" || req.Quantity <= 0 {
		http.Error(w, "Missing or invalid required fields (client_id, side, type, quantity)", http.StatusBadRequest)
		metrics.OrdersRejectedTotal.Inc()
		return
	}
	if req.Instrument != a.Instrument {
		http.Error(w, fmt.Sprintf("Unsupported instrument: %s", req.Instrument), http.StatusBadRequest)
		metrics.OrdersRejectedTotal.Inc()
		return
	}
	if req.Type == models.TypeLimit && req.Price <= 0 {
		http.Error(w, "Limit order requires a positive price", http.StatusBadRequest)
		metrics.OrdersRejectedTotal.Inc()
		return
	}
	if req.Type == models.TypeMarket && req.Price > 0 {
		// Allows for user to set a price for Market but we ignore it in matching
		req.Price = 0.0
	}

	// 2. Set/Validate IDs and Timestamps
	if req.OrderID == "" {
		req.OrderID = uuid.New().String() // Server-generated UUID if not client-provided
	}
	req.CreatedAt = time.Now()
	req.UpdatedAt = req.CreatedAt
	req.FilledQuantity = 0.0

	// 2b. Idempotency check: if client provided an Idempotency-Key, ensure it's
	// not already used. We store the key in Redis (if available) with a TTL.
	idemKey := r.Header.Get("Idempotency-Key")
	if idemKey != "" && a.Cache != nil {
		acquired, err := a.Cache.AcquireIdempotencyKey(r.Context(), idemKey, req.OrderID, 24*time.Hour)
		if err != nil {
			log.Printf("Idempotency check failed: %v", err)
			http.Error(w, "Internal error", http.StatusInternalServerError)
			return
		}
		if !acquired {
			// Key already exists: duplicate request
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusConflict)
			json.NewEncoder(w).Encode(map[string]string{"error": "Duplicate request - idempotency key already used"})
			return
		}
	}

	// 3. Prepare Command and Send to Engine
	// Buffered response channel so that async callers (who don't read the response)
	// don't block the engine when it attempts to send the result.
	respCh := make(chan models.OrderCommandResponse, 1)
	cmd := models.OrderCommand{
		Type:           models.CommandPlaceOrder,
		Order:          req,
		IdempotencyKey: r.Header.Get("Idempotency-Key"),
		Response:       respCh,
	}

	// This is the order acceptance point. Try to send to the engine channel.
	// If the channel is full we perform a few short retries (backoff) before
	// returning 503. This gives the engine a brief chance to catch up while
	// avoiding long HTTP handler blocks.
	maxTries := 3
	sent := false
	for i := 0; i < maxTries; i++ {
		select {
		case a.Engine.CommandCh <- cmd:
			metrics.OrdersReceivedTotal.WithLabelValues(req.Instrument, req.Type, req.Side).Inc()
			sent = true
		default:
			// small backoff
			time.Sleep(100 * time.Millisecond)
		}
		if sent {
			break
		}
	}
	if !sent {
		log.Printf("Service busy: engine command queue full after %d attempts; rejecting order %s", maxTries, req.OrderID)
		// Record enqueue rejection for observability
		metrics.EnqueueRejectsTotal.Inc()

		// Recommend clients retry after a short period. Use 1 second as a conservative default.
		w.Header().Set("Retry-After", "1")
		http.Error(w, "Service busy, retry after 1 second", http.StatusTooManyRequests)
		return
	}

	// Default behavior: accept the order asynchronously to avoid blocking during
	// heavy matching/persistence loads. If the client explicitly requests synchronous
	// confirmation (e.g., ?sync=true), we wait for the engine response with a timeout.
	if r.URL.Query().Get("sync") == "true" {
		// 4. Synchronous confirmation path
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()

		var response models.OrderCommandResponse
		select {
		case response = <-respCh:
			// Success or failure determined by response.Error
		case <-ctx.Done():
			http.Error(w, "Order processing timeout", http.StatusGatewayTimeout)
			return
		}

		if response.Error != nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusConflict)
			json.NewEncoder(w).Encode(map[string]string{"error": response.Error.Error(), "order_id": req.OrderID})
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		json.NewEncoder(w).Encode(response.Order)
		return
	}

	// 4b. Asynchronous acceptance: respond immediately with 202 Accepted and order id.
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	json.NewEncoder(w).Encode(map[string]string{"order_id": req.OrderID, "status": "accepted"})

	// Latency is now observed in the engine loop after persistence/broadcast for accuracy.
}

// CancelOrder handles POST /orders/{orderID}/cancel.
func (a *ExchangeAPI) CancelOrder(w http.ResponseWriter, r *http.Request) {
	orderID := chi.URLParam(r, "orderID")

	respCh := make(chan models.OrderCommandResponse)
	cmd := models.OrderCommand{
		Type:     models.CommandCancelOrder,
		Order:    models.Order{OrderID: orderID},
		Response: respCh,
	}

	// Send to engine
	a.Engine.CommandCh <- cmd

	ctx, cancel := context.WithTimeout(r.Context(), 500*time.Millisecond)
	defer cancel()

	var response models.OrderCommandResponse
	select {
	case response = <-respCh:
		// Success or failure determined by response.Error
	case <-ctx.Done():
		http.Error(w, "Cancel processing timeout", http.StatusGatewayTimeout)
		return
	}

	if response.Error != nil {
		http.Error(w, fmt.Sprintf("Cancellation failed: %v", response.Error), http.StatusConflict)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(response.Order)
}

// GetOrderBook handles GET /orderbook
func (a *ExchangeAPI) GetOrderBook(w http.ResponseWriter, r *http.Request) {
	levelsStr := r.URL.Query().Get("levels")
	levels := 10 // Default levels

	if levelsStr != "" {
		if l, err := strconv.Atoi(levelsStr); err == nil && l > 0 {
			levels = l
		}
	}

	response := a.Engine.GetOrderBook(levels)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(response)
}

// GetTrades handles GET /trades
func (a *ExchangeAPI) GetTrades(w http.ResponseWriter, r *http.Request) {
	limitStr := r.URL.Query().Get("limit")
	limit := 50 // Default limit

	if limitStr != "" {
		if l, err := strconv.Atoi(limitStr); err == nil && l > 0 {
			limit = l
		}
	}

	trades, err := a.DB.GetTrades(r.Context(), limit)
	if err != nil {
		log.Printf("Error fetching trades: %v", err)
		http.Error(w, "Failed to fetch trades", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(trades)
}

// GetOrderState handles GET /orders/{orderID}
func (a *ExchangeAPI) GetOrderState(w http.ResponseWriter, r *http.Request) {
	orderID := chi.URLParam(r, "orderID")

	order, err := a.DB.GetOrderState(r.Context(), orderID)
	if err != nil {
		log.Printf("Error fetching order %s: %v", orderID, err)
		http.Error(w, "Failed to fetch order state", http.StatusInternalServerError)
		return
	}
	if order == nil {
		http.Error(w, "Order not found", http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(order)
}

// RequestOrderBookSnapshot is an admin endpoint to force a durable snapshot save.
func (a *ExchangeAPI) RequestOrderBookSnapshot(w http.ResponseWriter, r *http.Request) {
	err := a.Engine.SaveSnapshotCommand(r.Context())
	if err != nil {
		log.Printf("Error saving snapshot: %v", err)
		http.Error(w, "Failed to save snapshot", http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("Snapshot successfully requested and persisted."))
}

// WebSocketHandler is a placeholder for the streaming connection.
func (a *ExchangeAPI) WebSocketHandler(w http.ResponseWriter, r *http.Request) {
	// Simple SSE implementation: register a client channel, stream JSON events
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "Streaming not supported", http.StatusInternalServerError)
		return
	}

	// Register client with a larger buffer to avoid transient drops
	clientCh := make(chan string, 1000)
	a.clientsMu.Lock()
	a.clients[clientCh] = struct{}{}
	a.clientsMu.Unlock()
	// Metric: one more SSE client connected
	metrics.SSEClientsConnected.Inc()
	defer func() {
		a.clientsMu.Lock()
		delete(a.clients, clientCh)
		a.clientsMu.Unlock()
		// Metric: SSE client disconnected
		metrics.SSEClientsConnected.Dec()
		close(clientCh)
	}()

	// Initial handshake
	fmt.Fprintf(w, "data: %s\n\n", `{"event":"handshake","message":"Connected to stream"}`)
	flusher.Flush()

	log.Println("New SSE client connected to /stream")

	// Heartbeat: send a comment frame periodically so proxies and clients
	// know the connection is alive. Stop when the request context is done.
	hbDone := make(chan struct{})
	go func() {
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				// comment frame (no event) to keep connection alive
				fmt.Fprintf(w, ": heartbeat\n\n")
				flusher.Flush()
			case <-hbDone:
				return
			}
		}
	}()

	// Listen for messages and client disconnect
	notify := r.Context().Done()
	for {
		select {
		case <-notify:
			log.Println("SSE client disconnected: context done (client closed or network)")
			close(hbDone)
			return
		case msg, ok := <-clientCh:
			if !ok {
				log.Println("SSE client disconnected: server closed client channel")
				close(hbDone)
				return
			}
			// Write SSE data frame
			fmt.Fprintf(w, "data: %s\n\n", msg)
			flusher.Flush()
		}
	}
}

// startStreamForwarder should be called once to forward engine events to SSE clients.
func (a *ExchangeAPI) startStreamForwarder() {
	go func() {
		defer func() {
			if r := recover(); r != nil {
				log.Printf("stream forwarder recovered from panic: %v", r)
			}
		}()
		for evt := range a.Engine.StreamCh {
			// Log the event type and number of clients for visibility
			a.clientsMu.RLock()
			clientsCount := len(a.clients)
			a.clientsMu.RUnlock()
			log.Printf("forwarder: received event type %T, forwarding to %d clients", evt, clientsCount)

			data, err := json.Marshal(evt)
			if err != nil {
				// Skip serialization errors but log for visibility
				log.Printf("failed to marshal stream event: %v", err)
				continue
			}
			msg := string(data)

			// Send to all clients; if a client channel is closed, remove it.
			a.clientsMu.Lock()
			for ch := range a.clients {
				sent, closed := a.safeSend(ch, msg)
				if closed {
					// Remove closed client
					delete(a.clients, ch)
					close(ch)
					continue
				}
				if !sent {
					// dropped for being slow; that's acceptable
				}
			}
			a.clientsMu.Unlock()
		}
	}()
}
