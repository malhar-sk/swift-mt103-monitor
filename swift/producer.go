package swift

import (
	"context"
	"fmt"
	"math/rand"
	"time"

	"github.com/segmentio/kafka-go"
)

type MT103 struct {
	TxID      string
	Sender    string
	Receiver  string
	Amount    float64
	Currency  string
	Timestamp time.Time
}

var banks = []string{"DEUTDEDB", "CHASUS33", "BARCGB22", "BNPAFRPP", "HSBCHKHH"}

func NewMT103() MT103 {
	return MT103{
		TxID:      fmt.Sprintf("TXN%d", rand.Intn(999999)),
		Sender:    banks[rand.Intn(len(banks))],
		Receiver:  banks[rand.Intn(len(banks))],
		Amount:    float64(rand.Intn(1000000)) / 100.0,
		Currency:  "USD",
		Timestamp: time.Now(),
	}
}

func (m MT103) Serialize() string {
	return m.serialize(m.Timestamp.Format("060102"))
}

func (m MT103) serialize(valueDate string) string {
	return fmt.Sprintf("{1:F01%s}{2:I103%sX}{4::32A:%s%s%.2f-}",
		m.Sender, m.Receiver, valueDate, m.Currency, m.Amount)
}

// faultKinds are the defects the producer can inject on purpose (PIMON_BAD_RATE), so the
// lakehouse's data-quality checks can be measured against a known answer.
var faultKinds = []string{"bad_bic", "bad_currency", "non_positive_amount", "bad_date"}

// maybeFault returns a random fault kind with probability badRate, otherwise "".
func maybeFault(badRate float64) string {
	if rand.Float64() < badRate {
		return faultKinds[rand.Intn(len(faultKinds))]
	}
	return ""
}

// ApplyFault breaks m in the way kind describes and returns the message with its MT103
// text. An empty kind returns m unchanged.
func ApplyFault(m MT103, kind string) (MT103, string) {
	switch kind {
	case "bad_bic":
		m.Sender = "BANK1"
	case "bad_currency":
		m.Currency = "ZZZ"
	case "non_positive_amount":
		m.Amount = -m.Amount - 1
	case "bad_date":
		return m, m.serialize("991399")
	}
	return m, m.Serialize()
}

func StartProducer(ctx context.Context, brokerAddr string, failRate, badRate float64) {
	w := &kafka.Writer{
		Addr:     kafka.TCP(brokerAddr),
		Topic:    "swift.mt103",
		Balancer: &kafka.LeastBytes{},
	}
	defer w.Close()

	for {
		select {
		case <-ctx.Done():
			return
		default:
			fault := maybeFault(badRate)
			msg, raw := ApplyFault(NewMT103(), fault)
			// simulate message loss
			if rand.Float64() < failRate {
				fmt.Printf("[DROPPED] %s\n", msg.TxID)
				events.Write("dropped_at_source", msg.TxID, raw, fault)
				time.Sleep(500 * time.Millisecond)
				continue
			}
			err := w.WriteMessages(ctx, kafka.Message{
				Key:   []byte(msg.TxID),
				Value: []byte(raw),
			})
			if err == nil {
				events.Write("sent", msg.TxID, raw, fault)
				fmt.Printf("[SENT] %s %.2f %s\n", msg.TxID, msg.Amount, msg.Currency)
			}
			time.Sleep(500 * time.Millisecond)
		}
	}
}
