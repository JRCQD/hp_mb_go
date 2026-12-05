package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"hp_go/broker"
	bus "hp_go/server"
)

func main() {
	addr := flag.String("addr", ":8080", "TCP listen address")
	metricsInterval := flag.Duration(
		"metrics-interval",
		10*time.Second,
		"interval for server throughput and latency logs; 0 disables metrics logs",
	)
	flag.Parse()

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	if err := run(ctx, *addr, *metricsInterval); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, addr string, metricsInterval time.Duration) error {
	registry := broker.NewRegistry()
	b := broker.NewBroker(ctx, registry)
	server := bus.NewServer(&b)
	if metricsInterval > 0 {
		go logMetrics(ctx, server, metricsInterval)
	}

	return server.ListenAndServe(ctx, addr)
}

func logMetrics(ctx context.Context, server *bus.Server, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	previous := server.Metrics()

	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			current := server.Metrics()
			seconds := now.Sub(previous.At).Seconds()
			if seconds <= 0 {
				continue
			}

			publishedRate := float64(current.PublishedMessages-previous.PublishedMessages) / seconds
			deliveredRate := float64(current.DeliveredMessages-previous.DeliveredMessages) / seconds
			log.Printf(
				"metrics active_connections=%d published=%d delivered=%d publish_rate=%.1f msg/s delivery_rate=%.1f msg/s avg_delivery_latency=%s max_delivery_latency=%s",
				current.ActiveConnections,
				current.PublishedMessages,
				current.DeliveredMessages,
				publishedRate,
				deliveredRate,
				current.AverageDeliveryLatency(),
				current.MaxDeliveryLatency,
			)
			previous = current
		}
	}
}
