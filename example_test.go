package xinbox_test

import (
	"context"
	"fmt"

	"github.com/Ali127Dev/xinbox"
	"github.com/Ali127Dev/xinbox/memstore"
)

// A durable inbox: consumers store messages with an Enqueuer (duplicates are
// dropped), and a Worker processes each one exactly once.
func Example() {
	ctx := context.Background()

	// In production: postgres.New(db), mysql.New(db) or sqlite.New(db).
	store := memstore.New()

	mux := xinbox.NewMux()
	mux.RegisterFunc("order.paid", func(ctx context.Context, tx xinbox.Tx, m xinbox.Message) error {
		// Write through tx: these writes commit together with the inbox record.
		fmt.Printf("shipping order %s (key %s)\n", m.Payload, m.Key)
		return nil
	})
	worker := xinbox.NewWorker(store, mux)

	// In production a broker consumer (kafka.New, nats.New, sqs.New, ...)
	// feeds the Enqueuer; here we deliver the same message twice.
	enqueue := xinbox.NewEnqueuer(store, db(), xinbox.WithNotify(worker.Notify))
	m := xinbox.NewMessage("evt-42", "payments", "order.paid", []byte("42")).WithKey("customer-7")
	_ = enqueue.Receive(ctx, m)
	_ = enqueue.Receive(ctx, m) // redelivery: skipped

	_, _ = worker.RunOnce(ctx) // in production: go worker.Run(ctx)
	// Output: shipping order 42 (key customer-7)
}

// Inline processing inside a consumer callback: no worker, the broker is
// acknowledged after Process returns nil.
func ExampleProcessor() {
	ctx := context.Background()
	store := memstore.New()
	p := xinbox.NewProcessor(store, xinbox.HandlerFunc(func(ctx context.Context, tx xinbox.Tx, m xinbox.Message) error {
		fmt.Println("charging", string(m.Payload))
		return nil
	}))
	m := xinbox.NewMessage("payment-1", "payments", "charge", []byte("$10"))
	for range 2 {
		out, err := p.Process(ctx, m)
		fmt.Println(out, err)
	}
	// Output:
	// charging $10
	// processed <nil>
	// duplicate <nil>
}

// db stands in for the *sql.DB a SQL store writes through; memstore ignores it.
func db() xinbox.Execer { return nopExecer{} }
