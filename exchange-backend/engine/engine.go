package engine

import (
	"context"
	"fmt"
	"log"
	"math"
	"sort"
	"sync"
	"time"

	"exchange.com/metrics"
	"exchange.com/models"
	"exchange.com/persistence"
	"github.com/google/uuid"
)

// OrderBook stores the live state of the instrument's bids and asks.
// Implements price-time priority: map key is price, value is an array of orders (time-sorted).
type OrderBook struct {
	Instrument string
	// Bids (Buy): Price -> Orders (descending price sort, then FIFO)
	Bids map[float64][]*models.Order
	// Asks (Sell): Price -> Orders (ascending price sort, then FIFO)
	Asks map[float64][]*models.Order

	// Sorted Price Levels for O(log n) best price lookup
	BidPrices []float64
	AskPrices []float64
}

// MatchingEngine is the heart of the system. It runs as a single goroutine.
type MatchingEngine struct {
	OrderBook *OrderBook
	Postgres  *persistence.PostgresDB
	Redis     *persistence.RedisCache
	// Single channel for command ingestion (enforces sequential processing)
	CommandCh chan models.OrderCommand
	// Persistence channel: non-blocking handoff for durable writes
	PersistenceCh chan persistencePersistenceEvent
	// Channel for broadcasting matched trades and order updates
	StreamCh chan interface{}
	// Stores all open orders for fast OrderID lookup (useful for cancellations and updates)
	OpenOrders map[string]*models.Order
	sync.RWMutex
}

// persistencePersistenceEvent represents a unit of work for durable storage.
type persistencePersistenceEvent struct {
	Orders   []*models.Order
	Trades   []*models.Trade
	Snapshot *models.OrderBookSnapshot
	Ctx      context.Context
}

// NewMatchingEngine initializes the engine and starts the recovery process.
func NewMatchingEngine(instrument string, db *persistence.PostgresDB, cache *persistence.RedisCache) *MatchingEngine {
	// Initial OrderBook setup
	ob := &OrderBook{
		Instrument: instrument,
		Bids:       make(map[float64][]*models.Order),
		Asks:       make(map[float64][]*models.Order),
	}

	engine := &MatchingEngine{
		OrderBook:  ob,
		Postgres:   db,
		Redis:      cache,
		CommandCh:  make(chan models.OrderCommand, 200000), // Buffered channel for high throughput (increased for load tests)
		StreamCh:   make(chan interface{}, 1000),           // For client event broadcasting
		OpenOrders: make(map[string]*models.Order),
	}

	// Recovery (runs synchronously before starting the command loop)
	if err := engine.recoverState(); err != nil {
		log.Fatalf("FATAL: Failed to recover engine state: %v", err)
	}

	// Start a small sampler goroutine to log queue depth periodically so we can
	// observe backpressure during heavy load (every 5s). Also set a Prometheus
	// gauge so the queue depth can be scraped and alerted on.
	go func(ch chan models.OrderCommand) {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			depth := len(ch)
			capc := cap(ch)
			log.Printf("Engine CommandCh depth: %d / %d", depth, capc)
			// Set Prometheus gauge for scraping
			metrics.EngineCommandQueueDepth.Set(float64(depth))
		}
	}(engine.CommandCh)

	// Persistence channel and worker: decouple DB writes from the matching loop.
	engine.PersistenceCh = make(chan persistencePersistenceEvent, 10000)
	go engine.persistenceWorker()

	// Start the single-threaded matching loop
	go engine.run()

	return engine
}

// recoverState loads the latest state from the database.
// Recovery Strategy: Load all open/partially filled orders and replay them to rebuild the in-memory book.
func (e *MatchingEngine) recoverState() error {
	log.Printf("Starting state recovery for %s...", e.OrderBook.Instrument)

	// In a real system, you might first check Redis/Snapshot table for a recent snapshot
	// and then replay unapplied events (Event Sourcing) for the highest performance.
	// Here, we follow the required simple persistence strategy: replay open orders.
	openOrders, err := e.Postgres.GetOpenOrdersForRecovery(context.Background(), e.OrderBook.Instrument)
	if err != nil {
		return err
	}

	log.Printf("Replaying %d open orders to reconstruct order book...", len(openOrders))
	for _, order := range openOrders {
		e.addOrderToBook(order) // No matching/trades generated during recovery
		e.OpenOrders[order.OrderID] = order
		metrics.CurrentOrderbookDepth.WithLabelValues(e.OrderBook.Instrument).Inc()
	}

	e.updatePriceLevels()
	log.Printf("Recovery complete. Order Book size: Bids: %d, Asks: %d", len(e.OrderBook.Bids), len(e.OrderBook.Asks))
	return nil
}

// run is the single-threaded core loop for the matching engine.
func (e *MatchingEngine) run() {
	log.Println("Matching Engine core loop started.")
	for cmd := range e.CommandCh {
		var (
			order         = cmd.Order
			trades        []*models.Trade
			updatedOrders []*models.Order
			err           error
		)

		startTime := time.Now()

		switch cmd.Type {
		case models.CommandPlaceOrder:
			// 1. Validation & Idempotency Check (Simplified: Check DB for existing order if order_id is provided)
			// In a real-world scenario, the idempotency key would be checked in a separate store (Redis/DB)
			// before even entering the channel. Here, we rely on the internal state check for simplicity.

			// 2. Matching and State Update
			trades, updatedOrders, err = e.matchAndProcessOrder(&order)
			if err == nil {
				// 3. Enqueue persistence work (async): we batch and persist in a separate worker
				evt := persistencePersistenceEvent{
					Orders: updatedOrders,
					Trades: trades,
					Ctx:    context.Background(),
				}
				// Try a few short attempts to enqueue to avoid blocking the engine.
				enqueued := false
				for i := 0; i < 3; i++ {
					select {
					case e.PersistenceCh <- evt:
						enqueued = true
					default:
						// small backoff
						time.Sleep(100 * time.Millisecond)
					}
					if enqueued {
						break
					}
				}
				if !enqueued {
					log.Printf("Persistence queue full for order %s after retries; marking order as REJECTED", order.OrderID)
					order.Status = models.StatusRejected
					err = fmt.Errorf("persistence queue full")
				}
			} else {
				// Log validation/logic error
				order.Status = models.StatusRejected
				log.Printf("Order %s rejected during matching: %v", order.OrderID, err)
			}

		case models.CommandCancelOrder:
			// Cancel order: find and remove from book if open, persist the state change,
			// and broadcast the update. This runs in the single-threaded engine loop
			// so it is safe to mutate in-memory structures directly.
			orderID := cmd.Order.OrderID
			if orderID == "" {
				err = fmt.Errorf("cancel request missing order_id")
				break
			}
			existing, ok := e.OpenOrders[orderID]
			if !ok {
				err = fmt.Errorf("order %s not found or not open", orderID)
				break
			}

			// Remove from order book and mark cancelled
			e.removeOrderFromBook(existing)
			existing.Status = models.StatusCancelled
			existing.UpdatedAt = time.Now()
			updatedOrders = append(updatedOrders, existing)
			// Decrement orderbook depth metric (removeOrderFromBook already removed from OpenOrders)
			metrics.CurrentOrderbookDepth.WithLabelValues(e.OrderBook.Instrument).Dec()

			// Persist the cancellation (no trades)
			if perr := e.Postgres.PersistOrderAndTrades(context.Background(), updatedOrders, nil); perr != nil {
				log.Printf("DB persistence failed while cancelling order %s: %v", orderID, perr)
				// Surface persistence error to caller
				err = perr
				break
			}

			// Broadcast cancelled order to subscribers
			e.StreamCh <- existing
			// Ensure the API response contains the updated order state
			order = *existing

		default:
			log.Printf("Unknown command type: %s", cmd.Type)
			err = fmt.Errorf("unknown command type")
		}

		// 4. Send response back to the API handler
		cmd.Response <- models.OrderCommandResponse{
			Order:  order,
			Trades: trades,
			Error:  err,
		}

		// 5. Broadcast updates
		if err == nil {
			for _, t := range trades {
				e.StreamCh <- t // New trade
			}
			for _, o := range updatedOrders {
				e.StreamCh <- o // Order state change
			}
			// Broadcast orderbook deltas (simplified: just broadcast the whole book for now)
			e.StreamCh <- e.GetOrderBook(10)

			// Update latency metric
			latency := time.Since(startTime).Seconds()
			metrics.OrderLatencySeconds.Observe(latency)
		}
	}
}

// matchAndProcessOrder contains the core matching logic.
func (e *MatchingEngine) matchAndProcessOrder(newOrder *models.Order) ([]*models.Trade, []*models.Order, error) {
	if newOrder.Type == models.TypeMarket && newOrder.Price != 0 {
		return nil, nil, fmt.Errorf("market order cannot have a price")
	}
	if newOrder.Quantity <= 0 {
		return nil, nil, fmt.Errorf("quantity must be positive")
	}
	if newOrder.Type == models.TypeLimit && newOrder.Price <= 0 {
		return nil, nil, fmt.Errorf("limit order price must be positive")
	}

	var (
		trades        = make([]*models.Trade, 0)
		updatedOrders = make([]*models.Order, 0)
		incomingSide  = newOrder.Side
	)

	newOrder.Status = models.StatusOpen // Start as open/to be matched
	updatedOrders = append(updatedOrders, newOrder)

	// incomingSide indicates whether this is a buy or sell; matching logic uses engine methods

	// 1. Continuous matching loop
	for newOrder.FilledQuantity < newOrder.Quantity {
		bestPrice, bestOrders, found := e.findBestMatch(incomingSide)
		if !found {
			break // No more matching orders
		}

		// Defensive: sometimes a price level key may exist with an empty slice.
		// Avoid indexing into an empty slice which causes a runtime panic.
		if len(bestOrders) == 0 {
			// remove the empty price level and refresh price lists
			if incomingSide == models.SideBuy {
				delete(e.OrderBook.Asks, bestPrice)
			} else {
				delete(e.OrderBook.Bids, bestPrice)
			}
			e.updatePriceLevels()
			continue
		}

		// Check if the order can match at the best price (Limit orders only)
		if newOrder.Type == models.TypeLimit {
			if incomingSide == models.SideBuy && newOrder.Price < bestPrice {
				break // Buy limit order is too low
			}
			if incomingSide == models.SideSell && newOrder.Price > bestPrice {
				break // Sell limit order is too high
			}
		}

		// Match against the first (time priority) order at the best price level
		restingOrder := bestOrders[0]
		matchQuantity := math.Min(newOrder.Quantity-newOrder.FilledQuantity, restingOrder.Quantity-restingOrder.FilledQuantity)
		tradePrice := bestPrice // Trade occurs at the resting order's price

		// 2. Perform the fill
		newOrder.FilledQuantity += matchQuantity
		restingOrder.FilledQuantity += matchQuantity

		// 3. Create Trade Record
		trade := &models.Trade{
			TradeID:    uuid.New().String(),
			Instrument: newOrder.Instrument,
			Price:      tradePrice,
			Quantity:   matchQuantity,
			Timestamp:  time.Now(),
		}
		if incomingSide == models.SideBuy {
			trade.BuyerOrderID = newOrder.OrderID
			trade.SellerOrderID = restingOrder.OrderID
		} else {
			trade.BuyerOrderID = restingOrder.OrderID
			trade.SellerOrderID = newOrder.OrderID
		}
		trades = append(trades, trade)
		metrics.OrdersMatchedTotal.Inc()

		// 4. Update status and remove/update orders
		ordersToUpdate := []*models.Order{restingOrder}
		if restingOrder.Quantity == restingOrder.FilledQuantity {
			restingOrder.Status = models.StatusFilled
			e.removeOrderFromBook(restingOrder)
			metrics.CurrentOrderbookDepth.WithLabelValues(e.OrderBook.Instrument).Dec()
		} else if restingOrder.FilledQuantity > 0 && restingOrder.Status == models.StatusOpen {
			restingOrder.Status = models.StatusPartiallyFilled
		}
		updatedOrders = append(updatedOrders, ordersToUpdate...)

		if newOrder.Quantity == newOrder.FilledQuantity {
			newOrder.Status = models.StatusFilled
			// New order is filled, no need to add to book, matching loop stops.
			break
		} else if newOrder.FilledQuantity > 0 && newOrder.Status == models.StatusOpen {
			newOrder.Status = models.StatusPartiallyFilled
		}
	}

	// If the new order is a Limit order and is not fully filled, add remaining quantity to the book
	if newOrder.Type == models.TypeLimit && newOrder.Status != models.StatusFilled && newOrder.Status != models.StatusRejected {
		e.addOrderToBook(newOrder)
		e.OpenOrders[newOrder.OrderID] = newOrder
		metrics.CurrentOrderbookDepth.WithLabelValues(e.OrderBook.Instrument).Inc()
	}

	e.updatePriceLevels() // Maintain sorted price levels
	return trades, updatedOrders, nil
}

// findBestMatch returns the best price level and the orders at that level.
func (e *MatchingEngine) findBestMatch(incomingSide string) (float64, []*models.Order, bool) {
	if incomingSide == models.SideBuy { // Best Ask (Lowest Price)
		if len(e.OrderBook.AskPrices) == 0 {
			return 0, nil, false
		}
		bestPrice := e.OrderBook.AskPrices[0]
		return bestPrice, e.OrderBook.Asks[bestPrice], true
	} else { // Best Bid (Highest Price)
		if len(e.OrderBook.BidPrices) == 0 {
			return 0, nil, false
		}
		bestPrice := e.OrderBook.BidPrices[0]
		return bestPrice, e.OrderBook.Bids[bestPrice], true
	}
}

// addOrderToBook adds an order to the internal OrderBook structure.
func (e *MatchingEngine) addOrderToBook(order *models.Order) {
	price := order.Price
	if order.Side == models.SideBuy {
		e.OrderBook.Bids[price] = append(e.OrderBook.Bids[price], order)
	} else {
		e.OrderBook.Asks[price] = append(e.OrderBook.Asks[price], order)
	}
}

// removeOrderFromBook removes an order from the internal OrderBook structure.
// NOTE: This assumes the order to be removed is the first (time priority) at its price level.
func (e *MatchingEngine) removeOrderFromBook(order *models.Order) {
	price := order.Price
	if order.Side == models.SideBuy {
		orders := e.OrderBook.Bids[price]
		if len(orders) > 0 && orders[0].OrderID == order.OrderID {
			// Remove the first element (the one that matched)
			e.OrderBook.Bids[price] = orders[1:]
			if len(e.OrderBook.Bids[price]) == 0 {
				delete(e.OrderBook.Bids, price)
			}
		}
	} else {
		orders := e.OrderBook.Asks[price]
		if len(orders) > 0 && orders[0].OrderID == order.OrderID {
			// Remove the first element
			e.OrderBook.Asks[price] = orders[1:]
			if len(e.OrderBook.Asks[price]) == 0 {
				delete(e.OrderBook.Asks, price)
			}
		}
	}
	delete(e.OpenOrders, order.OrderID)
}

// updatePriceLevels re-sorts the price levels lists.
func (e *MatchingEngine) updatePriceLevels() {
	e.OrderBook.BidPrices = make([]float64, 0, len(e.OrderBook.Bids))
	for price := range e.OrderBook.Bids {
		e.OrderBook.BidPrices = append(e.OrderBook.BidPrices, price)
	}
	sort.Sort(sort.Reverse(sort.Float64Slice(e.OrderBook.BidPrices))) // Bids: high to low

	e.OrderBook.AskPrices = make([]float64, 0, len(e.OrderBook.Asks))
	for price := range e.OrderBook.Asks {
		e.OrderBook.AskPrices = append(e.OrderBook.AskPrices, price)
	}
	sort.Float64s(e.OrderBook.AskPrices) // Asks: low to high
}

// GetOrderBook safely returns a snapshot of the order book for API consumption.
func (e *MatchingEngine) GetOrderBook(levels int) models.OrderBookResponse {
	// Function to convert map/slice to simplified API model
	toLevels := func(prices []float64, book map[float64][]*models.Order) []models.OrderBookLevel {
		levelsData := make([]models.OrderBookLevel, 0, levels)
		cumulativeQuantity := 0.0
		for i, price := range prices {
			if i >= levels {
				break
			}
			orders := book[price]
			levelQty := 0.0
			for _, order := range orders {
				levelQty += order.Quantity - order.FilledQuantity
			}
			cumulativeQuantity += levelQty
			levelsData = append(levelsData, models.OrderBookLevel{
				Price:    price,
				Quantity: levelQty,
				Count:    len(orders),
			})
		}
		return levelsData
	}

	return models.OrderBookResponse{
		Timestamp: time.Now(),
		Bids:      toLevels(e.OrderBook.BidPrices, e.OrderBook.Bids),
		Asks:      toLevels(e.OrderBook.AskPrices, e.OrderBook.Asks),
	}
}

// SaveSnapshotCommand sends a request to the engine to persist an order book snapshot.
func (e *MatchingEngine) SaveSnapshotCommand(ctx context.Context) error {
	// A more robust implementation would send a command to the engine's channel
	// to take the snapshot *safely* from the single-threaded context.
	// For simplicity, we implement the direct save here, assuming it's an admin-only endpoint
	// that doesn't conflict with the matching logic.

	e.Lock()
	defer e.Unlock() // Use mutex here to safely read the order book state

	// Create snapshot object from current state
	snapshot := &models.OrderBookSnapshot{
		Instrument: e.OrderBook.Instrument,
		Timestamp:  time.Now(),
		Bids:       e.OrderBook.Bids,
		Asks:       e.OrderBook.Asks,
	}

	if err := e.Postgres.SaveSnapshot(ctx, snapshot); err != nil {
		return fmt.Errorf("failed to save Postgres snapshot: %w", err)
	}
	if err := e.Redis.CacheOrderBookSnapshot(ctx, snapshot); err != nil {
		return fmt.Errorf("failed to save Redis snapshot: %w", err)
	}

	log.Printf("Order book snapshot saved successfully at %v", snapshot.Timestamp)
	return nil
}

// StreamBroadcast is a placeholder for the WebSocket/SSE broadcaster.
// It receives data from the engine and sends it to connected clients.
func (e *MatchingEngine) StreamBroadcast() {
	// In a real application, this would manage a pool of WebSocket connections.
	// For now, it just logs events to demonstrate the flow.
	for event := range e.StreamCh {
		switch v := event.(type) {
		case *models.Trade:
			log.Printf("STREAM: New Trade %s: %f @ %f", v.TradeID, v.Quantity, v.Price)
		case *models.Order:
			log.Printf("STREAM: Order State Change %s -> %s", v.OrderID, v.Status)
		case models.OrderBookResponse:
			// log.Printf("STREAM: Orderbook Delta (Bids: %d, Asks: %d)", len(v.Bids), len(v.Asks))
		default:
			// Unknown event type
		}
	}
}

// persistenceWorker consumes persistence events and writes them to Postgres in batches.
// It performs simple retry/backoff for transient DB issues. In production this should
// be enhanced with durable disk-backed queues or Redis-based work queues to avoid
// data loss when the process restarts.
func (e *MatchingEngine) persistenceWorker() {
	log.Println("Persistence worker started.")
	const (
		batchSize  = 64
		batchDelay = 50 * time.Millisecond
	)

	for {
		// Read first event (blocks until available)
		evt, ok := <-e.PersistenceCh
		if !ok {
			log.Println("Persistence channel closed; worker exiting")
			return
		}

		// Collect a batch starting with the first event
		ordersBatch := make([]*models.Order, 0)
		tradesBatch := make([]*models.Trade, 0)
		if evt.Orders != nil {
			ordersBatch = append(ordersBatch, evt.Orders...)
		}
		if evt.Trades != nil {
			tradesBatch = append(tradesBatch, evt.Trades...)
		}

		// Drain a few more events with a short timeout to build a batch
		drainTimer := time.NewTimer(batchDelay)
	drainLoop:
		for len(ordersBatch)+len(tradesBatch) < batchSize {
			select {
			case e2, ok2 := <-e.PersistenceCh:
				if !ok2 {
					break drainLoop
				}
				if e2.Orders != nil {
					ordersBatch = append(ordersBatch, e2.Orders...)
				}
				if e2.Trades != nil {
					tradesBatch = append(tradesBatch, e2.Trades...)
				}
			case <-drainTimer.C:
				break drainLoop
			}
		}
		if !drainTimer.Stop() {
			select {
			case <-drainTimer.C:
			default:
			}
		}

		// Attempt to persist the batch with a few retries
		ctx := context.Background()
		maxAttempts := 3
		var perr error
		for attempt := 1; attempt <= maxAttempts; attempt++ {
			perr = e.Postgres.PersistOrderAndTrades(ctx, ordersBatch, tradesBatch)
			if perr == nil {
				break
			}
			log.Printf("Persistence worker: attempt %d failed: %v", attempt, perr)
			time.Sleep(time.Duration(attempt) * 200 * time.Millisecond)
		}
		if perr != nil {
			log.Printf("Persistence worker: failed to persist batch after %d attempts: %v. Orders=%d Trades=%d",
				maxAttempts, perr, len(ordersBatch), len(tradesBatch))
			// NOTE: For now we log and drop; production should enqueue to durable retry store.
		}
	}
}
