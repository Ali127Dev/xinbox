package xinbox

// Outcome is the result of processing one message inline (Processor.Process).
type Outcome int

const (
	// OutcomeProcessed: the handler ran and its transaction committed.
	OutcomeProcessed Outcome = iota + 1
	// OutcomeDuplicate: the message was already processed; the handler was skipped.
	OutcomeDuplicate
	// OutcomeDead: the message is dead-lettered — now, or by an earlier
	// attempt. It stays in the inbox table for inspection and Requeue.
	OutcomeDead
	// OutcomeRetry: the handler failed and the message will be retried.
	OutcomeRetry
)

// String returns the outcome's name.
func (o Outcome) String() string {
	switch o {
	case OutcomeProcessed:
		return "processed"
	case OutcomeDuplicate:
		return "duplicate"
	case OutcomeDead:
		return "dead"
	case OutcomeRetry:
		return "retry"
	}
	return "unknown"
}
