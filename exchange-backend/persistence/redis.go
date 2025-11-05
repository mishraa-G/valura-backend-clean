package persistence

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"exchange.com/models"
	"github.com/go-redis/redis/v8"
)

// RedisCache handles fast lookups and caching for the order book.
type RedisCache struct {
	Client *redis.Client
}

// NewRedisCache initializes and connects to Redis.
func NewRedisCache(host, port string) (*RedisCache, error) {
	rdb := redis.NewClient(&redis.Options{
		Addr:     fmt.Sprintf("%s:%s", host, port),
		Password: "", // no password set
		DB:       0,  // use default DB
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := rdb.Ping(ctx).Result()
	if err != nil {
		return nil, fmt.Errorf("failed to connect to Redis: %w", err)
	}

	log.Println("Successfully connected to Redis.")
	return &RedisCache{Client: rdb}, nil
}

// GetCachedOrderBook is a placeholder for future complex caching.
// Currently, the live OrderBook is kept in-memory, but this can be used
// for quick orderbook delta responses or high-speed snapshot retrieval.
func (r *RedisCache) GetCachedOrderBook(ctx context.Context, instrument string) (*models.OrderBookResponse, error) {
	// In this implementation, we rely on the in-memory state of the Matching Engine.
	// This function is kept for the required Redis component, to be implemented for
	// non-core data.
	return nil, nil
}

// CacheOrderBookSnapshot is used to save the last known good state for faster recovery than Postgres.
func (r *RedisCache) CacheOrderBookSnapshot(ctx context.Context, snapshot *models.OrderBookSnapshot) error {
	key := fmt.Sprintf("orderbook:snapshot:%s", snapshot.Instrument)
	data, err := json.Marshal(snapshot)
	if err != nil {
		return fmt.Errorf("failed to marshal snapshot for caching: %w", err)
	}

	// Set with no expiry, as this is critical state data
	if err := r.Client.Set(ctx, key, data, 0).Err(); err != nil {
		return fmt.Errorf("failed to cache order book snapshot: %w", err)
	}
	return nil
}

// AcquireIdempotencyKey attempts to atomically set an idempotency key in Redis.
// Returns (true, nil) if the key was set (i.e. caller may proceed), (false, nil)
// if the key already exists (duplicate request), or (false, err) on error.
func (r *RedisCache) AcquireIdempotencyKey(ctx context.Context, key string, orderID string, ttl time.Duration) (bool, error) {
	if key == "" {
		return true, nil // no key provided, treat as non-duplicate
	}
	redisKey := fmt.Sprintf("idem:%s", key)
	// Use SETNX (Set if Not eXists) with TTL to claim the key
	ok, err := r.Client.SetNX(ctx, redisKey, orderID, ttl).Result()
	if err != nil {
		return false, fmt.Errorf("failed to acquire idempotency key: %w", err)
	}
	return ok, nil
}
