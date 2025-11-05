package models

import (
	"time"
)

// Define constants for validation and clarity
const (
	InstrumentBTCUSD = "BTC-USD"
	SideBuy          = "buy"
	SideSell         = "sell"
	TypeLimit        = "limit"
	TypeMarket       = "market"

	StatusOpen            = "open"
	StatusPartiallyFilled = "partially_filled"
	StatusFilled          = "filled"
	StatusCancelled       = "cancelled"
	StatusRejected        = "rejected"

	CommandPlaceOrder  = "PLACE_ORDER"
	CommandCancelOrder = "CANCEL_ORDER"
)

// OrderCommand is the internal structure used to pass requests to the matching engine goroutine.
type OrderCommand struct {
	Type           string // PLACE_ORDER or CANCEL_ORDER
	Order          Order
	IdempotencyKey string
	// Channel to send the result back to the API handler (synchronous confirmation)
	Response chan OrderCommandResponse
}

// OrderCommandResponse holds the result of a command execution.
type OrderCommandResponse struct {
	Order  Order
	Trades []*Trade
	Error  error
}

// Order represents the state of an order in the system.
type Order struct {
	OrderID        string    `json:"order_id"`
	ClientID       string    `json:"client_id"`
	Instrument     string    `json:"instrument"`
	Side           string    `json:"side"`            // buy | sell
	Type           string    `json:"type"`            // limit | market
	Price          float64   `json:"price,omitempty"` // for limit orders
	Quantity       float64   `json:"quantity"`
	FilledQuantity float64   `json:"filled_quantity"`
	Status         string    `json:"status"` // open, partially_filled, filled, cancelled, rejected
	CreatedAt      time.Time `json:"created_at"`
	UpdatedAt      time.Time `json:"updated_at"`
}

// Trade represents a successful match/execution between two orders.
type Trade struct {
	TradeID       string    `json:"trade_id"`
	BuyerOrderID  string    `json:"buyer_order_id"`
	SellerOrderID string    `json:"seller_order_id"`
	Instrument    string    `json:"instrument"`
	Price         float64   `json:"price"`
	Quantity      float64   `json:"quantity"`
	Timestamp     time.Time `json:"timestamp"`
}

// OrderBookSnapshot is used for persistence and recovery
type OrderBookSnapshot struct {
	Instrument string               `json:"instrument"`
	Timestamp  time.Time            `json:"timestamp"`
	Bids       map[float64][]*Order `json:"bids"` // Price -> Orders (pointers preserved)
	Asks       map[float64][]*Order `json:"asks"` // Price -> Orders (pointers preserved)
}

// OrderBookLevel represents a simplified view of a price level for API responses
type OrderBookLevel struct {
	Price    float64 `json:"price"`
	Quantity float64 `json:"quantity"`
	Count    int     `json:"count"`
}

// OrderBookResponse is the structure returned by the GET /orderbook API
type OrderBookResponse struct {
	Timestamp time.Time        `json:"timestamp"`
	Bids      []OrderBookLevel `json:"bids"`
	Asks      []OrderBookLevel `json:"asks"`
}
