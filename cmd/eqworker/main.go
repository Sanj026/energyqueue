package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.37.0"
)

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
func number(key, fallback string) float64 {
	n, err := strconv.ParseFloat(env(key, fallback), 64)
	if err != nil {
		log.Fatalf("invalid %s", key)
	}
	return n
}
func usage() syscall.Rusage {
	var r syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &r); err != nil {
		log.Fatal(err)
	}
	return r
}
func cpu(r syscall.Rusage) float64 { return float64(r.Utime.Nano()+r.Stime.Nano()) / 1e9 }

func configureTracing(ctx context.Context) (*sdktrace.TracerProvider, error) {
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") == "" {
		return nil, nil
	}
	exporter, err := otlptracegrpc.New(ctx)
	if err != nil {
		return nil, err
	}
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithResource(resource.NewWithAttributes(
			semconv.SchemaURL,
			semconv.ServiceName("energyqueue-go-worker"),
		)),
	)
	otel.SetTracerProvider(provider)
	return provider, nil
}

func main() {
	count := flag.Int("workers", 1, "concurrent consumers")
	lease := flag.Duration("lease", 30*time.Second, "lease duration, minimum 30ms")
	drain := flag.Bool("drain", false, "exit at first empty poll and emit timing data for bounded benchmark queues")
	flag.Parse()
	if *count < 1 || *lease < 30*time.Millisecond {
		log.Fatal("invalid workers or lease")
	}
	opt, err := redis.ParseURL(env("REDIS_URL", "redis://localhost:6379"))
	if err != nil {
		log.Fatal("invalid REDIS_URL")
	}
	opt.MaxRetries = -1
	db := redis.NewClient(opt)
	defer db.Close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	tracing, err := configureTracing(ctx)
	if err != nil {
		log.Fatalf("configure tracing: %v", err)
	}
	if tracing != nil {
		defer func() { _ = tracing.Shutdown(context.Background()) }()
	}
	if err = db.Ping(ctx).Err(); err != nil {
		log.Fatal(err)
	}
	w := worker{db: db, tracer: otel.Tracer("energyqueue.go-worker"), lease: *lease, zone: env("GRID_ZONE", "GB"), budget: number("ENERGY_BUDGET_GRAMS", "500"),
		run: number("CARBON_RUN_THRESHOLD", "150"), throttle: number("CARBON_THROTTLE_THRESHOLD", "250"),
		deferDeadlines: env("EQ_DEFER_DEADLINE_JOBS", "1") == "1"}
	type outcome struct {
		samples []float64
		err     error
	}
	done := make(chan outcome, *count)
	initial := usage()
	started := time.Now()
	for range *count {
		w.heartbeat(ctx)
		go func() { s, e := w.loop(ctx, *drain); done <- outcome{s, e} }()
	}
	var samples []float64
	for range *count {
		result := <-done
		if result.err != nil {
			log.Fatal(result.err)
		}
		samples = append(samples, result.samples...)
	}
	if *drain {
		seconds := time.Since(started).Seconds()
		r := usage()
		if err := json.NewEncoder(os.Stdout).Encode(map[string]any{"seconds": seconds, "cpu": cpu(r) - cpu(initial), "rss": r.Maxrss, "samples": samples}); err != nil {
			log.Fatal(err)
		}
	}
}
