package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"math/rand/v2"
	"strconv"
	"time"

	"github.com/Sanj026/energyqueue/broker/lua"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

const deadKey = "queue:dead_letter"
const historyKey = "energy:history:inference"
const budgetKey = "energy:budget:consumed"

var stale = errors.New("lost ownership")

type job struct {
	ID        string          `json:"id"`
	Priority  string          `json:"priority"`
	Payload   json.RawMessage `json:"payload"`
	Deadline  float64         `json:"deadline_at"`
	Submitted float64         `json:"submitted_at"`
	Estimate  float64         `json:"estimated_seconds"`
}
type claim struct {
	job
	token   int64
	pending int64
	raw     string
}
type worker struct {
	db                    *redis.Client
	lease                 time.Duration
	zone                  string
	budget, run, throttle float64
	deferDeadlines        bool
	tracer                trace.Tracer
}

func (w *worker) heartbeat(ctx context.Context) {
	workerID := env("EQ_WORKER_ID", "go-worker")
	key := "observability:worker:" + workerID
	w.db.HSet(ctx, key, "language", "go", "last_seen", float64(time.Now().UnixMilli())/1000)
	w.db.Expire(ctx, key, 30*time.Second)
}

func (w *worker) event(ctx context.Context, name string) {
	w.db.HIncrBy(ctx, "observability:events", "go:"+name, 1)
}

func (w *worker) take(ctx context.Context) (*claim, error) {
	values, err := w.db.Eval(ctx, lua.Claim, []string{"queue:high", "queue:medium", "queue:low"},
		w.lease.Milliseconds(), deadKey, 8, "inference").Slice()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	c := &claim{raw: values[0].(string), token: values[1].(int64), pending: values[2].(int64)}
	if err = json.Unmarshal([]byte(c.raw), &c.job); err != nil {
		return nil, err
	}
	return c, nil
}

func (w *worker) apply(ctx context.Context, c *claim, keys []string, action string, args ...any) error {
	params := append([]any{c.ID, c.token, action}, args...)
	n, err := w.db.Eval(ctx, lua.Transition, keys, params...).Int()
	if err == nil && n != 1 {
		return stale
	}
	return err
}

func (w *worker) retry(ctx context.Context, c *claim) error {
	var dead map[string]json.RawMessage
	if err := json.Unmarshal([]byte(c.raw), &dead); err != nil {
		return err
	}
	dead["status"] = json.RawMessage(`"dead"`)
	dead["dead_letter_reason"] = json.RawMessage(`"invalid inference payload"`)
	dead["dead_letter_at"], _ = json.Marshal(time.Now().UTC())
	raw, err := json.Marshal(dead)
	if err != nil {
		return err
	}
	return w.apply(ctx, c, []string{deadKey}, "retry", raw, 3, 750+rand.IntN(501))
}

func (w *worker) complete(ctx context.Context, c *claim, batch int, duration float64) error {
	kwh := float64(batch) * .001
	energy := map[string]any{"energy_kwh": kwh, "co2_grams": 0}
	e, _ := json.Marshal(energy)
	h, _ := json.Marshal(map[string]any{"kwh": kwh, "co2_grams": 0, "duration": duration})
	energy["job_id"] = c.ID
	energy["type"] = "inference"
	energy["duration"] = duration
	record, _ := json.Marshal(energy)
	return w.apply(ctx, c, []string{budgetKey, historyKey}, "complete", 0, h, 20, e, record)
}

// The Python carbon client owns API access. A cold cache uses its 200 g/kWh fallback.
func (w *worker) delay(ctx context.Context, c *claim) (int, error) {
	used, err := w.db.Get(ctx, budgetKey).Float64()
	if err != nil && !errors.Is(err, redis.Nil) {
		return 0, err
	}
	if used >= w.budget {
		return 1, nil
	}
	if c.Deadline > 0 && !w.deferDeadlines {
		return 0, nil
	}
	intensity, err := w.db.Get(ctx, "cache:carbon_intensity:"+w.zone).Float64()
	if errors.Is(err, redis.Nil) {
		intensity = 200
	} else if err != nil {
		return 0, err
	}
	if c.Deadline > 0 {
		now := float64(time.Now().UnixMilli()) / 1000
		if c.Priority != "HIGH" && intensity >= w.run && c.pending < 8 && now+300 <= c.Submitted+3600 &&
			c.Deadline-now-c.Estimate >= 300+math.Max(900, c.Estimate*.2) {
			return 300, nil
		}
		return 0, nil
	}
	if intensity < w.run {
		return 0, nil
	}
	if c.Priority == "LOW" {
		return 300, nil
	}
	if intensity >= w.throttle {
		if c.Priority == "HIGH" {
			return 0, nil
		}
		return 1, nil
	}
	samples, err := w.db.LRange(ctx, historyKey, 0, 19).Result()
	if err != nil {
		return 0, err
	}
	sum, n := 0., 0
	for _, s := range samples {
		var sample struct{ Kwh float64 }
		if json.Unmarshal([]byte(s), &sample) == nil {
			sum += sample.Kwh
			n++
		}
	}
	if n >= 3 && sum/float64(n)*intensity > 50 {
		return 1, nil
	}
	return 0, nil
}

func batchSize(payload json.RawMessage) (int, error) {
	var p map[string]json.RawMessage
	if err := json.Unmarshal(payload, &p); err != nil || p == nil {
		return 0, errors.New("invalid payload")
	}
	batch := 1
	for _, field := range []string{"batch_size", "input_size"} {
		raw, ok := p[field]
		if !ok {
			continue
		}
		var str string
		if json.Unmarshal(raw, &str) != nil {
			str = string(raw)
		}
		n, err := strconv.Atoi(str)
		if err != nil {
			return 0, err
		}
		if field == "batch_size" {
			batch = n
		}
	}
	if batch < 0 || int64(batch) > math.MaxInt64/int64(10*time.Millisecond) {
		return 0, fmt.Errorf("invalid batch size %d", batch)
	}
	return batch, nil
}

func (w *worker) process(ctx context.Context, c *claim) error {
	if w.tracer != nil {
		var span trace.Span
		ctx, span = w.tracer.Start(ctx, "energyqueue.job")
		span.SetAttributes(
			attribute.String("energyqueue.job_id", c.ID),
			attribute.String("energyqueue.job_type", "inference"),
			attribute.String("energyqueue.priority", c.Priority),
			attribute.String("energyqueue.worker_language", "go"),
		)
		defer span.End()
	}
	delay, err := w.delay(ctx, c)
	if err != nil {
		return err
	}
	if delay > 0 {
		return w.apply(ctx, c, nil, "delay", delay*1000)
	}
	renew := func() error { return w.apply(ctx, c, nil, "renew", w.lease.Milliseconds()) }
	if err := renew(); err != nil {
		return err
	}
	start := time.Now()
	batch, err := batchSize(c.Payload)
	if err != nil {
		return w.retry(ctx, c)
	}
	// Same simulated work as jobs/inference_job.py. A timer keeps renewals responsive.
	timer := time.NewTimer(time.Duration(batch) * 10 * time.Millisecond)
	defer timer.Stop()
	ticker := time.NewTicker(w.lease / 3)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if err := renew(); err != nil {
				return err
			}
		case <-timer.C:
			return w.complete(ctx, c, batch, time.Since(start).Seconds())
		}
	}
}

// Cancellation stops new claims. Finish any claim already returned by Redis.
func (w *worker) loop(ctx context.Context, drain bool) ([]float64, error) {
	var elapsed []float64
	for ctx.Err() == nil {
		start := time.Now()
		c, err := w.take(ctx)
		if err == nil && c != nil {
			w.event(ctx, "claimed")
			err = w.process(context.WithoutCancel(ctx), c)
			if err == nil {
				w.event(ctx, "completed")
				if drain {
					elapsed = append(elapsed, time.Since(start).Seconds()*1000)
				}
				continue
			}
		}
		if drain {
			return elapsed, err
		}
		if err != nil {
			w.event(ctx, "errors")
			log.Printf("worker: %v", err)
		}
		select {
		case <-ctx.Done():
			return elapsed, nil
		case <-time.After(time.Second):
		}
		w.heartbeat(ctx)
	}
	return elapsed, nil
}
