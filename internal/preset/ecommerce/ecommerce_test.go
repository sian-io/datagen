package ecommerce

import (
	"math"
	"slices"
	"testing"
	"time"

	"github.com/sian-io/datagen/internal/engine"
)

func TestEcommerceGenerator_FunnelAndReferentialConsistency(t *testing.T) {
	ts := time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)
	g := New(200, 50, 42)
	rng := engine.NewBlockRNG(42, 0)

	stageOrder := map[string]int{
		"page_view":          0,
		"add_to_cart":        1,
		"checkout_started":   2,
		"purchase_completed": 3,
	}

	type sessionInfo struct {
		userID    string
		productID string
		orderID   string
		stage     int
	}
	sessions := make(map[string]sessionInfo)
	seenPurchase := false

	for i := range uint64(5000) {
		ev := g.Next(rng, ts.Add(time.Duration(i)*time.Second), 0, i)
		eventType := ev.Fields["event_type"].(string)
		userID := ev.Fields["user_id"].(string)
		sessionID := ev.Fields["session_id"].(string)
		productID := ev.Fields["product_id"].(string)
		qty := ev.Fields["quantity"].(int)
		unitPrice := ev.Fields["unit_price"].(float64)
		totalAmount := ev.Fields["total_amount"].(float64)

		stage, ok := stageOrder[eventType]
		if !ok {
			t.Fatalf("unexpected event_type %q", eventType)
		}
		wantTotal := math.Round(float64(qty)*unitPrice*100) / 100
		if totalAmount != wantTotal {
			t.Fatalf("total_amount mismatch: got %v, want %v (qty=%d unit=%v)", totalAmount, wantTotal, qty, unitPrice)
		}

		orderVal := ev.Fields["order_id"]
		var orderID string
		if orderVal != nil {
			orderID = orderVal.(string)
		}
		if stage < 2 && orderID != "" {
			t.Fatalf("expected nil order_id before checkout_started, got %q at %s", orderID, eventType)
		}
		if stage >= 2 && orderID == "" {
			t.Fatalf("expected non-empty order_id at %s", eventType)
		}

		prev, exists := sessions[sessionID]
		if !exists {
			if stage != 0 {
				t.Fatalf("session %s started at stage %s instead of page_view", sessionID, eventType)
			}
			sessions[sessionID] = sessionInfo{userID: userID, productID: productID, orderID: orderID, stage: stage}
			continue
		}

		if stage != prev.stage+1 {
			t.Fatalf("session %s invalid transition %d -> %d (%s)", sessionID, prev.stage, stage, eventType)
		}
		if prev.userID != userID || prev.productID != productID {
			t.Fatalf("session %s referential mismatch: prev=%+v cur user=%s prod=%s", sessionID, prev, userID, productID)
		}
		if prev.stage == 2 && stage == 3 {
			if prev.orderID != orderID {
				t.Fatalf("session %s order_id changed from %q to %q on purchase_completed", sessionID, prev.orderID, orderID)
			}
			seenPurchase = true
		}
		sessions[sessionID] = sessionInfo{userID: userID, productID: productID, orderID: orderID, stage: stage}
	}

	if !seenPurchase {
		t.Fatal("expected at least one purchase_completed event in 5000 events")
	}
}

func TestEcommerceGenerator_ZipfSkew(t *testing.T) {
	ts := time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)
	const products = 200
	g := New(500, products, 99)
	rng := engine.NewBlockRNG(99, 0)

	counts := make(map[string]int, products)
	total := 0
	for i := range uint64(20_000) {
		ev := g.Next(rng, ts.Add(time.Duration(i)*time.Second), 0, i)
		if ev.Fields["event_type"] == "page_view" {
			pid := ev.Fields["product_id"].(string)
			counts[pid]++
			total++
		}
	}

	vals := make([]int, 0, len(counts))
	for _, c := range counts {
		vals = append(vals, c)
	}
	slices.SortFunc(vals, func(a, b int) int { return b - a })

	topN := min(products/5, len(vals))
	topSum := 0
	for _, c := range vals[:topN] {
		topSum += c
	}
	share := float64(topSum) / float64(total)
	if share <= 0.45 {
		t.Fatalf("expected top 20%% of products to exceed 45%% share, got %.2f%% (%d/%d)", share*100, topSum, total)
	}
}

func TestEcommerceGenerator_Deterministic(t *testing.T) {
	ts := time.Date(2026, 1, 1, 8, 0, 0, 0, time.UTC)
	ga := New(100, 50, 42)
	gb := New(100, 50, 42)
	ra := engine.NewBlockRNG(42, 0)
	rb := engine.NewBlockRNG(42, 0)

	for i := range uint64(200) {
		ea := ga.Next(ra, ts.Add(time.Duration(i)*time.Second), 0, i)
		eb := gb.Next(rb, ts.Add(time.Duration(i)*time.Second), 0, i)
		if ea.EventID != eb.EventID {
			t.Fatalf("seq %d: EventID mismatch %q != %q", i, ea.EventID, eb.EventID)
		}
		for _, col := range ga.Columns() {
			if col == "event_id" || col == "event_time" || col == "ingested_at" {
				continue
			}
			if ea.Fields[col] != eb.Fields[col] {
				t.Fatalf("seq %d col %s: %v != %v", i, col, ea.Fields[col], eb.Fields[col])
			}
		}
	}
}

func TestCatalog_SharedSlicesAndLowAlloc(t *testing.T) {
	cat := NewCatalog(10_000, 1_000, 42)
	ga := cat.NewGenerator()
	gb := cat.NewGenerator()

	if !slices.Equal(Columns(), ga.Columns()) {
		t.Fatalf("Columns() mismatch: %v vs %v", Columns(), ga.Columns())
	}
	if !slices.Equal(CriticalFields(), ga.CriticalFields()) {
		t.Fatalf("CriticalFields() mismatch: %v vs %v", CriticalFields(), ga.CriticalFields())
	}

	ts := time.Date(2026, 1, 1, 8, 0, 0, 0, time.UTC)
	ra := engine.NewBlockRNG(42, 0)
	rb := engine.NewBlockRNG(42, 0)
	ea := ga.Next(ra, ts, 0, 0)
	eb := gb.Next(rb, ts, 0, 0)
	if ea.EventID != eb.EventID || ea.Fields["user_id"] != eb.Fields["user_id"] {
		t.Fatalf("expected identical catalog streams, got %+v vs %+v", ea.Fields, eb.Fields)
	}

	allocs := testing.AllocsPerRun(50, func() {
		_ = cat.NewGenerator()
	})
	if allocs > 2 {
		t.Fatalf("expected cat.NewGenerator() allocs <= 2, got %.1f", allocs)
	}
}

func TestEcommerceGenerator_FullUUIDSessionAndOrderIDs(t *testing.T) {
	ts := time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)
	g := New(100, 50, 42)
	rng := engine.NewBlockRNG(42, 0)

	seenOrder := false
	for i := range uint64(500) {
		ev := g.Next(rng, ts.Add(time.Duration(i)*time.Second), 0, i)
		sid := ev.Fields["session_id"].(string)
		if len(sid) != len("sess-")+36 {
			t.Fatalf("expected full UUID session_id (len %d), got %q (len %d)", len("sess-")+36, sid, len(sid))
		}
		if oid, ok := ev.Fields["order_id"].(string); ok {
			seenOrder = true
			if len(oid) != len("ord-")+36 {
				t.Fatalf("expected full UUID order_id (len %d), got %q (len %d)", len("ord-")+36, oid, len(oid))
			}
		}
	}
	if !seenOrder {
		t.Fatal("expected at least one order_id in 500 events")
	}
}
