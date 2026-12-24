package ecommerce

import (
	"fmt"
	"math"
	"math/rand/v2"
	"time"

	"github.com/sian-io/datagen/internal/preset"
)

var (
	categories = []string{"electronics", "apparel", "home", "beauty", "sports", "books"}
	columns    = []string{
		"event_id",
		"event_type",
		"event_time",
		"ingested_at",
		"user_id",
		"session_id",
		"order_id",
		"product_id",
		"category",
		"quantity",
		"unit_price",
		"total_amount",
	}
	criticalFields = []string{
		"user_id",
		"product_id",
		"total_amount",
	}
)

type product struct {
	id        string
	category  string
	unitPrice float64
}

type sessionState struct {
	active    bool
	stage     int // 0=page_view, 1=add_to_cart, 2=checkout_started, 3=purchase_completed
	sessionID string
	userID    string
	orderID   string
	prod      product
	quantity  int
}

type Catalog struct {
	users    []string
	products []product
}

func Columns() []string {
	out := make([]string, len(columns))
	copy(out, columns)
	return out
}

func CriticalFields() []string {
	out := make([]string, len(criticalFields))
	copy(out, criticalFields)
	return out
}

func NewCatalog(userCount, productCount int, seed uint64) *Catalog {
	if userCount <= 0 {
		userCount = 1000
	}
	if productCount <= 0 {
		productCount = 200
	}

	rng := rand.New(rand.NewPCG(seed, 0xEC0))
	users := make([]string, userCount)
	for i := range userCount {
		users[i] = fmt.Sprintf("user-%05d", i+1)
	}

	products := make([]product, productCount)
	for i := range productCount {
		products[i] = product{
			id:        fmt.Sprintf("prod-%04d", i+1),
			category:  categories[i%len(categories)],
			unitPrice: round2(9.99 + rng.Float64()*240.0),
		}
	}

	return &Catalog{
		users:    users,
		products: products,
	}
}

func (c *Catalog) NewGenerator() *Generator {
	return &Generator{
		users:    c.users,
		products: c.products,
	}
}

type Generator struct {
	users    []string
	products []product
	session  sessionState
	lastRNG  *rand.Rand
	zipf     *rand.Zipf
}

func New(userCount, productCount int, seed uint64) *Generator {
	return NewCatalog(userCount, productCount, seed).NewGenerator()
}

func (g *Generator) Name() string { return "ecommerce" }

func (g *Generator) Columns() []string {
	return Columns()
}

func (g *Generator) CriticalFields() []string {
	return CriticalFields()
}

func (g *Generator) pickProduct(rng *rand.Rand) product {
	if len(g.products) == 1 {
		return g.products[0]
	}
	if g.lastRNG != rng || g.zipf == nil {
		g.lastRNG = rng
		g.zipf = rand.NewZipf(rng, 1.2, 1.0, uint64(len(g.products)-1))
	}
	return g.products[g.zipf.Uint64()]
}

func (g *Generator) Next(rng *rand.Rand, now time.Time, blockID, seq uint64) preset.Event {
	utc := now.UTC()

	if !g.session.active {
		g.session = sessionState{
			active:    true,
			stage:     0,
			sessionID: "sess-" + preset.FormatUUID(rng)[:12],
			userID:    g.users[rng.IntN(len(g.users))],
			prod:      g.pickProduct(rng),
			quantity:  0,
		}
	} else {
		g.session.stage++
		switch g.session.stage {
		case 1:
			g.session.quantity = 1 + rng.IntN(5)
		case 2:
			g.session.orderID = "ord-" + preset.FormatUUID(rng)[:8]
		}
	}

	var eventType string
	var orderVal any
	var qty int
	switch g.session.stage {
	case 0:
		eventType = "page_view"
		qty = 0
		if rng.Float64() >= 0.55 {
			g.session.active = false
		}
	case 1:
		eventType = "add_to_cart"
		qty = g.session.quantity
		if rng.Float64() >= 0.45 {
			g.session.active = false
		}
	case 2:
		eventType = "checkout_started"
		qty = g.session.quantity
		orderVal = g.session.orderID
		if rng.Float64() >= 0.70 {
			g.session.active = false
		}
	default:
		eventType = "purchase_completed"
		qty = g.session.quantity
		orderVal = g.session.orderID
		g.session.active = false
	}

	totalAmount := round2(float64(qty) * g.session.prod.unitPrice)

	return preset.Event{
		Preset:     "ecommerce",
		EventID:    preset.FormatUUID(rng),
		EventTime:  utc,
		IngestedAt: utc,
		BlockID:    blockID,
		Seq:        seq,
		Fields: map[string]any{
			"event_type":   eventType,
			"user_id":      g.session.userID,
			"session_id":   g.session.sessionID,
			"order_id":     orderVal,
			"product_id":   g.session.prod.id,
			"category":     g.session.prod.category,
			"quantity":     qty,
			"unit_price":   g.session.prod.unitPrice,
			"total_amount": totalAmount,
		},
	}
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}
