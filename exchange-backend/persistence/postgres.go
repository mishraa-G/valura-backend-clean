package persistence

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"time"

	_ "github.com/lib/pq"
	"exchange.com/models" // Assuming 'exchange.com' is the module path
)

// PostgresDB handles all durable persistence operations.
type PostgresDB struct {
	DB *sql.DB
}

// NewPostgresDB initializes and connects to the Postgres database.
func NewPostgresDB(host, port, user, password, dbname string) (*PostgresDB, error) {
	connStr := fmt.Sprintf("host=%s port=%s user=%s password=%s dbname=%s sslmode=disable", host, port, user, password, dbname)
	db, err := sql.Open("postgres", connStr)
	if err != nil {
		return nil, fmt.Errorf("failed to open database connection: %w", err)
	}

	// Ping to ensure connection is established
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err = db.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("failed to ping database: %w", err)
	}

	log.Println("Successfully connected to Postgres.")

	p := &PostgresDB{DB: db}
	if err := p.initSchema(context.Background()); err != nil {
		return nil, fmt.Errorf("failed to initialize schema: %w", err)
	}

	return p, nil
}

// initSchema creates necessary tables.
func (p *PostgresDB) initSchema(ctx context.Context) error {
	queries := []string{
		// Orders table
		`CREATE TABLE IF NOT EXISTS orders (
			order_id TEXT PRIMARY KEY,
			client_id TEXT NOT NULL,
			instrument TEXT NOT NULL,
			side TEXT NOT NULL,
			type TEXT NOT NULL,
			price NUMERIC,
			quantity NUMERIC NOT NULL,
			filled_quantity NUMERIC NOT NULL,
			status TEXT NOT NULL,
			created_at TIMESTAMP WITH TIME ZONE NOT NULL,
			updated_at TIMESTAMP WITH TIME ZONE NOT NULL
		);`,
		// Trades table
		`CREATE TABLE IF NOT EXISTS trades (
			trade_id TEXT PRIMARY KEY,
			buyer_order_id TEXT NOT NULL REFERENCES orders(order_id),
			seller_order_id TEXT NOT NULL REFERENCES orders(order_id),
			instrument TEXT NOT NULL,
			price NUMERIC NOT NULL,
			quantity NUMERIC NOT NULL,
			timestamp TIMESTAMP WITH TIME ZONE NOT NULL
		);`,
		// Snapshots table (for recovery)
		`CREATE TABLE IF NOT EXISTS orderbook_snapshots (
			instrument TEXT PRIMARY KEY,
			timestamp TIMESTAMP WITH TIME ZONE NOT NULL,
			snapshot JSONB NOT NULL
		);`,
	}

	for _, query := range queries {
		_, err := p.DB.ExecContext(ctx, query)
		if err != nil {
			return fmt.Errorf("error executing schema query: %w", err)
		}
	}
	log.Println("Database schema initialized successfully.")
	return nil
}

// PersistOrderAndTrades performs a transaction to update order states and persist trades.
// This is the core durability logic for the matching engine.
func (p *PostgresDB) PersistOrderAndTrades(ctx context.Context, orders []*models.Order, trades []*models.Trade) error {
	tx, err := p.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return fmt.Errorf("failed to start transaction: %w", err)
	}

	defer func() {
		if r := recover(); r != nil {
			tx.Rollback()
			log.Printf("Panic during transaction, rolled back: %v", r)
		}
	}()

	// 1. Update/Insert Orders
	// We use INSERT ON CONFLICT for UPSERT behavior
	orderStmt, err := tx.PrepareContext(ctx, `
		INSERT INTO orders (order_id, client_id, instrument, side, type, price, quantity, filled_quantity, status, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
		ON CONFLICT (order_id) DO UPDATE SET
			filled_quantity = EXCLUDED.filled_quantity,
			status = EXCLUDED.status,
			updated_at = EXCLUDED.updated_at,
			price = EXCLUDED.price -- Update price in case of an update command (though not implemented here, good practice)
	`)
	if err != nil {
		tx.Rollback()
		return fmt.Errorf("failed to prepare order statement: %w", err)
	}
	defer orderStmt.Close()

	for _, order := range orders {
		_, err = orderStmt.ExecContext(ctx,
			order.OrderID, order.ClientID, order.Instrument, order.Side, order.Type,
			order.Price, order.Quantity, order.FilledQuantity, order.Status,
			order.CreatedAt, order.UpdatedAt,
		)
		if err != nil {
			tx.Rollback()
			return fmt.Errorf("failed to execute order UPSERT for %s: %w", order.OrderID, err)
		}
	}

	// 2. Insert Trades
	tradeStmt, err := tx.PrepareContext(ctx, `
		INSERT INTO trades (trade_id, buyer_order_id, seller_order_id, instrument, price, quantity, timestamp)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
	`)
	if err != nil {
		tx.Rollback()
		return fmt.Errorf("failed to prepare trade statement: %w", err)
	}
	defer tradeStmt.Close()

	for _, trade := range trades {
		_, err = tradeStmt.ExecContext(ctx,
			trade.TradeID, trade.BuyerOrderID, trade.SellerOrderID, trade.Instrument,
			trade.Price, trade.Quantity, trade.Timestamp,
		)
		if err != nil {
			tx.Rollback()
			return fmt.Errorf("failed to execute trade insert for %s: %w", trade.TradeID, err)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit transaction: %w", err)
	}

	return nil
}

// GetOpenOrdersForRecovery retrieves all orders that are not fully filled or cancelled.
func (p *PostgresDB) GetOpenOrdersForRecovery(ctx context.Context, instrument string) ([]*models.Order, error) {
	query := `
		SELECT order_id, client_id, instrument, side, type, price, quantity, filled_quantity, status, created_at, updated_at
		FROM orders
		WHERE instrument = $1 AND status IN ($2, $3)
		ORDER BY created_at ASC` // Replay in chronological order is crucial for price-time priority

	rows, err := p.DB.QueryContext(ctx, query, instrument, models.StatusOpen, models.StatusPartiallyFilled)
	if err != nil {
		return nil, fmt.Errorf("failed to query open orders: %w", err)
	}
	defer rows.Close()

	var orders []*models.Order
	for rows.Next() {
		o := &models.Order{}
		var price sql.NullFloat64 // Use NullFloat64 for optional price (Market Orders)
		if err := rows.Scan(
			&o.OrderID, &o.ClientID, &o.Instrument, &o.Side, &o.Type,
			&price, &o.Quantity, &o.FilledQuantity, &o.Status,
			&o.CreatedAt, &o.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("failed to scan order row: %w", err)
		}
		if price.Valid {
			o.Price = price.Float64
		}
		orders = append(orders, o)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("rows error during scan: %w", err)
	}

	return orders, nil
}

// SaveSnapshot persists the current state of the order book.
func (p *PostgresDB) SaveSnapshot(ctx context.Context, snapshot *models.OrderBookSnapshot) error {
	data, err := json.Marshal(snapshot)
	if err != nil {
		return fmt.Errorf("failed to marshal snapshot: %w", err)
	}

	// UPSERT the snapshot
	query := `
		INSERT INTO orderbook_snapshots (instrument, timestamp, snapshot)
		VALUES ($1, $2, $3)
		ON CONFLICT (instrument) DO UPDATE SET
			timestamp = EXCLUDED.timestamp,
			snapshot = EXCLUDED.snapshot
	`
	_, err = p.DB.ExecContext(ctx, query, snapshot.Instrument, snapshot.Timestamp, data)
	if err != nil {
		return fmt.Errorf("failed to save order book snapshot: %w", err)
	}
	return nil
}

// GetTrades retrieves the most recent trades.
func (p *PostgresDB) GetTrades(ctx context.Context, limit int) ([]*models.Trade, error) {
	query := `
		SELECT trade_id, buyer_order_id, seller_order_id, instrument, price, quantity, timestamp
		FROM trades
		ORDER BY timestamp DESC
		LIMIT $1`

	rows, err := p.DB.QueryContext(ctx, query, limit)
	if err != nil {
		return nil, fmt.Errorf("failed to query trades: %w", err)
	}
	defer rows.Close()

	var trades []*models.Trade
	for rows.Next() {
		t := &models.Trade{}
		if err := rows.Scan(
			&t.TradeID, &t.BuyerOrderID, &t.SellerOrderID, &t.Instrument,
			&t.Price, &t.Quantity, &t.Timestamp,
		); err != nil {
			return nil, fmt.Errorf("failed to scan trade row: %w", err)
		}
		trades = append(trades, t)
	}
	return trades, nil
}

// GetOrderState retrieves a single order's state.
func (p *PostgresDB) GetOrderState(ctx context.Context, orderID string) (*models.Order, error) {
	query := `
		SELECT order_id, client_id, instrument, side, type, price, quantity, filled_quantity, status, created_at, updated_at
		FROM orders
		WHERE order_id = $1`

	o := &models.Order{}
	var price sql.NullFloat64
	err := p.DB.QueryRowContext(ctx, query, orderID).Scan(
		&o.OrderID, &o.ClientID, &o.Instrument, &o.Side, &o.Type,
		&price, &o.Quantity, &o.FilledQuantity, &o.Status,
		&o.CreatedAt, &o.UpdatedAt,
	)

	if err == sql.ErrNoRows {
		return nil, nil // Order not found
	}
	if err != nil {
		return nil, fmt.Errorf("failed to query order state: %w", err)
	}
	if price.Valid {
		o.Price = price.Float64
	}
	return o, nil
}