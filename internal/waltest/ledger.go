package waltest

import (
	"bufio"
	"io"
	"strings"
)

// Ledger records writes acknowledged locally and receipts confirmed by storage.
type Ledger struct {
	Local, Remote map[string]string
	Killed        bool
}

// ReadLedger stops the writer after limit local acknowledgments. It drains
// all complete lines buffered before the crash and logs unrelated output.
func ReadLedger(out io.Reader, limit int, kill func() error, log func(...any)) Ledger {
	ledger := Ledger{Local: make(map[string]string), Remote: make(map[string]string)}
	reader := bufio.NewReader(out)

	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			break // Ignore a partial line at the instant of the kill.
		}
		kind, body, _ := strings.Cut(line, " ")
		switch kind {
		case "ACK":
			id, value, _ := strings.Cut(strings.TrimSpace(body), " ")
			ledger.Local[id] = value
			if !ledger.Killed && len(ledger.Local) >= limit {
				ledger.Killed = kill() == nil
			}
		case "S3":
			id := strings.TrimSpace(body)
			ledger.Remote[id] = ledger.Local[id]
		default:
			log(line)
		}
	}
	return ledger
}
