package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// Counters
	OrdersReceivedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "exchange_orders_received_total",
		Help: "Total number of orders received.",
	}, []string{"instrument", "type", "side"})

	OrdersMatchedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "exchange_orders_matched_total",
		Help: "Total number of successful matches (trades).",
	})

	OrdersRejectedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "exchange_orders_rejected_total",
		Help: "Total number of rejected orders (validation/state error).",
	})

	// Histogram
	OrderLatencySeconds = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "exchange_order_latency_seconds",
		Help:    "Latency (s) of order acceptance.",
		Buckets: []float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0}, // Sub-100ms target
	})

	// Gauge
	CurrentOrderbookDepth = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "exchange_current_orderbook_depth",
		Help: "Current total number of open orders in the book.",
	}, []string{"instrument"})

	// Enqueue rejects when the API couldn't deliver a command to the engine.
	EnqueueRejectsTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "exchange_enqueue_rejects_total",
		Help: "Total number of times the API failed to enqueue a command to the engine (backpressure).",
	})

	// Engine command queue depth gauge (current number of queued commands).
	EngineCommandQueueDepth = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "exchange_engine_command_queue_depth",
		Help: "Current depth (number of queued commands) of the engine command channel.",
	})

	// Number of currently connected SSE clients
	SSEClientsConnected = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "exchange_sse_clients_connected",
		Help: "Number of currently connected Server-Sent Events clients.",
	})
)
