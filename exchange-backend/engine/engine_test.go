package engine

import (
	"testing"
	"time"

	"exchange.com/models"
)

// helper to create a minimal engine for tests
func newTestEngine() *MatchingEngine {
	ob := &OrderBook{
		Instrument: "BTC-USD",
		Bids:       make(map[float64][]*models.Order),
		Asks:       make(map[float64][]*models.Order),
	}
	return &MatchingEngine{
		OrderBook:  ob,
		Postgres:   nil,
		Redis:      nil,
		CommandCh:  make(chan models.OrderCommand, 10),
		StreamCh:   make(chan interface{}, 10),
		OpenOrders: make(map[string]*models.Order),
	}
}

func TestFullFillRestingOrder(t *testing.T) {
	e := newTestEngine()

	resting := &models.Order{
		OrderID:        "rest1",
		ClientID:       "c1",
		Instrument:     "BTC-USD",
		Side:           models.SideSell,
		Type:           models.TypeLimit,
		Price:          100.0,
		Quantity:       1.0,
		FilledQuantity: 0.0,
		Status:         models.StatusOpen,
		CreatedAt:      time.Now(),
		UpdatedAt:      time.Now(),
	}
	e.addOrderToBook(resting)
	e.OpenOrders[resting.OrderID] = resting
	e.updatePriceLevels()

	incoming := &models.Order{
		OrderID:    "o1",
		ClientID:   "buyer",
		Instrument: "BTC-USD",
		Side:       models.SideBuy,
		Type:       models.TypeLimit,
		Price:      100.0,
		Quantity:   1.0,
	}

	trades, updated, err := e.matchAndProcessOrder(incoming)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(trades) != 1 {
		t.Fatalf("expected 1 trade, got %d", len(trades))
	}
	if trades[0].Quantity != 1.0 {
		t.Errorf("expected trade quantity 1.0, got %f", trades[0].Quantity)
	}
	if incoming.Status != models.StatusFilled {
		t.Errorf("expected incoming status filled, got %s", incoming.Status)
	}
	if resting.Status != models.StatusFilled {
		t.Errorf("expected resting status filled, got %s", resting.Status)
	}
	if _, exists := e.OpenOrders[resting.OrderID]; exists {
		t.Errorf("resting order should be removed from OpenOrders")
	}
	if len(e.OrderBook.Asks) != 0 {
		t.Errorf("expected asks map empty after fill, got %d price levels", len(e.OrderBook.Asks))
	}
	if len(updated) < 1 {
		t.Errorf("expected updated orders to include at least the new order")
	}
}

func TestPartialFillAndBookAdd(t *testing.T) {
	e := newTestEngine()
	resting := &models.Order{
		OrderID:        "rest2",
		ClientID:       "c2",
		Instrument:     "BTC-USD",
		Side:           models.SideSell,
		Type:           models.TypeLimit,
		Price:          100.0,
		Quantity:       0.5,
		FilledQuantity: 0.0,
		Status:         models.StatusOpen,
		CreatedAt:      time.Now(),
		UpdatedAt:      time.Now(),
	}
	e.addOrderToBook(resting)
	e.OpenOrders[resting.OrderID] = resting
	e.updatePriceLevels()

	incoming := &models.Order{
		OrderID:    "o2",
		ClientID:   "buyer2",
		Instrument: "BTC-USD",
		Side:       models.SideBuy,
		Type:       models.TypeLimit,
		Price:      100.0,
		Quantity:   1.0,
	}

	trades, updated, err := e.matchAndProcessOrder(incoming)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(trades) != 1 {
		t.Fatalf("expected 1 trade, got %d", len(trades))
	}
	if trades[0].Quantity != 0.5 {
		t.Errorf("expected trade quantity 0.5, got %f", trades[0].Quantity)
	}
	if incoming.FilledQuantity != 0.5 {
		t.Errorf("expected incoming filled_quantity 0.5, got %f", incoming.FilledQuantity)
	}
	if incoming.Status != models.StatusPartiallyFilled {
		t.Errorf("expected incoming status partially_filled, got %s", incoming.Status)
	}
	// New order should be added to book with remaining 0.5
	if _, ok := e.OrderBook.Bids[incoming.Price]; !ok {
		t.Errorf("expected incoming order added to bids at price %f", incoming.Price)
	}
	if len(e.OpenOrders) == 0 {
		t.Errorf("expected OpenOrders to contain orders")
	}
	if len(updated) < 1 {
		t.Errorf("expected updated orders returned")
	}
}

func TestPriceTimePriority(t *testing.T) {
	e := newTestEngine()
	// two asks at same price; first should be matched first
	a1 := &models.Order{OrderID: "a1", ClientID: "c1", Instrument: "BTC-USD", Side: models.SideSell, Type: models.TypeLimit, Price: 100.0, Quantity: 1.0, Status: models.StatusOpen, CreatedAt: time.Now().Add(-time.Minute)}
	a2 := &models.Order{OrderID: "a2", ClientID: "c2", Instrument: "BTC-USD", Side: models.SideSell, Type: models.TypeLimit, Price: 100.0, Quantity: 1.0, Status: models.StatusOpen, CreatedAt: time.Now()}
	e.addOrderToBook(a1)
	e.OpenOrders[a1.OrderID] = a1
	e.addOrderToBook(a2)
	e.OpenOrders[a2.OrderID] = a2
	e.updatePriceLevels()

	incoming := &models.Order{OrderID: "b1", ClientID: "buyer", Instrument: "BTC-USD", Side: models.SideBuy, Type: models.TypeLimit, Price: 100.0, Quantity: 1.0}
	trades, _, err := e.matchAndProcessOrder(incoming)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(trades) != 1 {
		t.Fatalf("expected 1 trade, got %d", len(trades))
	}
	if trades[0].SellerOrderID != "a1" {
		t.Errorf("expected first resting order a1 to be matched, got %s", trades[0].SellerOrderID)
	}
}

func TestMarketOrderMatching(t *testing.T) {
	e := newTestEngine()
	// place an ask
	a := &models.Order{OrderID: "am1", ClientID: "c1", Instrument: "BTC-USD", Side: models.SideSell, Type: models.TypeLimit, Price: 101.0, Quantity: 1.0, Status: models.StatusOpen, CreatedAt: time.Now()}
	e.addOrderToBook(a)
	e.OpenOrders[a.OrderID] = a
	e.updatePriceLevels()

	incoming := &models.Order{OrderID: "m1", ClientID: "mkt", Instrument: "BTC-USD", Side: models.SideBuy, Type: models.TypeMarket, Price: 0.0, Quantity: 1.0}
	trades, _, err := e.matchAndProcessOrder(incoming)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(trades) != 1 {
		t.Fatalf("expected 1 trade, got %d", len(trades))
	}
	if trades[0].Price != 101.0 {
		t.Errorf("expected trade price 101.0 for market match, got %f", trades[0].Price)
	}
}
