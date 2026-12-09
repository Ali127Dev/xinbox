// Package sqs consumes Amazon SQS queues (standard and FIFO) with
// aws-sdk-go-v2 and hands each message to an xinbox.Receiver.
//
//	inbox := postgres.New(db)
//	worker := xinbox.NewWorker(inbox, handler)
//	recv := xinbox.NewEnqueuer(inbox, db, xinbox.WithNotify(worker.Notify))
//	c := xsqs.New(sqs.NewFromConfig(awsCfg), recv, xsqs.Config{QueueURL: queueURL})
//	go worker.Run(ctx)
//	go c.Run(ctx)
//
// Pair it with an xinbox.Enqueuer (store first, process later in a Worker —
// recommended) or an xinbox.Processor (process inline, then delete).
//
// # Acknowledgement
//
// Messages are received with long polling and deleted (DeleteMessageBatch)
// once the Receiver accepted them. A message the Receiver can never accept
// (permanent error) is logged and deleted too. After any other error the
// message's visibility timeout is set to the backoff for its receive count
// (ApproximateReceiveCount, capped at SQS's 12h limit), so SQS redelivers it
// later; with a redrive policy on the queue, SQS moves it to the queue's
// dead-letter queue after maxReceiveCount receives. Redeliveries are
// de-duplicated by the inbox on the message ID.
//
// # Mapping
//
// Messages written by the xoutbox sqs and sns publishers are decoded exactly:
// the outbox-encoding attribute (base64 or empty body) and the packed
// outbox-headers JSON attribute are undone, and outbox-id, outbox-type and
// outbox-key fill Message.ID, Type and Key. String message attributes become
// Message.Headers. Without outbox-id, the ID is the FIFO
// MessageDeduplicationId, else the SQS MessageId (stable across receives of
// the same message). Key falls back to the FIFO MessageGroupId. Topic is the
// queue name.
//
// For SNS → SQS subscriptions without raw message delivery, set SNSEnvelope:
// the SNS JSON envelope is unwrapped, its MessageAttributes become headers and
// the SNS MessageId is the fallback ID — SNS can deliver one notification
// twice under different SQS message IDs, and this de-duplicates them.
package sqs

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Ali127Dev/xinbox"
	"github.com/Ali127Dev/xinbox/internal/consume"
	"github.com/aws/aws-sdk-go-v2/aws"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

// Attribute names written by the xoutbox sqs and sns publishers.
const (
	AttrEncoding = "outbox-encoding"
	AttrHeaders  = "outbox-headers"
)

// maxVisibility is SQS's maximum visibility timeout (12 hours).
const maxVisibility = 12 * time.Hour

// API is the subset of *sqs.Client the consumer uses.
type API interface {
	ReceiveMessage(ctx context.Context, in *awssqs.ReceiveMessageInput, opts ...func(*awssqs.Options)) (*awssqs.ReceiveMessageOutput, error)
	DeleteMessageBatch(ctx context.Context, in *awssqs.DeleteMessageBatchInput, opts ...func(*awssqs.Options)) (*awssqs.DeleteMessageBatchOutput, error)
	ChangeMessageVisibility(ctx context.Context, in *awssqs.ChangeMessageVisibilityInput, opts ...func(*awssqs.Options)) (*awssqs.ChangeMessageVisibilityOutput, error)
}

// Config configures the consumer.
type Config struct {
	// QueueURL is the queue to consume. Required.
	QueueURL string
	// MaxMessages per ReceiveMessage call, 1-10 (default 10).
	MaxMessages int32
	// WaitTime is the long-poll duration, up to 20s (default 20s). It also
	// bounds how long Run takes to return after ctx is cancelled.
	WaitTime time.Duration
	// VisibilityTimeout for received messages (0 = the queue's default). Keep
	// it above the time the Receiver needs.
	VisibilityTimeout time.Duration
	// SNSEnvelope unwraps SNS notifications delivered without raw message
	// delivery. Messages that are not SNS envelopes are taken as they are.
	SNSEnvelope bool
	// Concurrency is the number of parallel receive loops (default 1).
	Concurrency int
	// ID overrides how the message ID is derived.
	ID func(m types.Message) string
	// Logger defaults to slog.Default().
	Logger *slog.Logger
	// Backoff is the redelivery delay by receive count, and the delay after
	// SQS errors by consecutive failure count (default
	// xinbox.ExponentialBackoff(time.Second, time.Minute)).
	Backoff xinbox.Backoff
}

// Consumer receives from one queue. Create it with New.
type Consumer struct {
	api   API
	r     xinbox.Receiver
	cfg   Config
	queue string
}

// New creates a consumer. client is usually *sqs.Client. It panics if client
// or r is nil or QueueURL is empty.
func New(client API, r xinbox.Receiver, cfg Config) *Consumer {
	if client == nil || r == nil {
		panic("xinbox/sqs: nil client or receiver")
	}
	if cfg.QueueURL == "" {
		panic("xinbox/sqs: QueueURL is required")
	}
	if cfg.MaxMessages <= 0 || cfg.MaxMessages > 10 {
		cfg.MaxMessages = 10
	}
	if cfg.WaitTime <= 0 || cfg.WaitTime > 20*time.Second {
		cfg.WaitTime = 20 * time.Second
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 1
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Backoff == nil {
		cfg.Backoff = xinbox.ExponentialBackoff(time.Second, time.Minute)
	}
	queue := strings.TrimRight(cfg.QueueURL, "/")
	queue = queue[strings.LastIndexByte(queue, '/')+1:]
	return &Consumer{api: client, r: r, cfg: cfg, queue: queue}
}

// Run consumes until ctx is cancelled and then returns nil. SQS errors are
// logged and retried with backoff.
func (c *Consumer) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	for range c.cfg.Concurrency {
		wg.Go(func() { c.loop(ctx) })
	}
	wg.Wait()
	return nil
}

func (c *Consumer) loop(ctx context.Context) {
	failures := 0
	for ctx.Err() == nil {
		if err := c.poll(ctx); err != nil {
			if ctx.Err() != nil {
				return
			}
			failures++
			d := c.cfg.Backoff(failures)
			c.cfg.Logger.Error("xinbox/sqs: receive failed", "queue", c.queue, "err", err, "retry_in", d)
			consume.Sleep(ctx, d)
			continue
		}
		failures = 0
	}
}

// poll receives one batch and settles every message in it.
func (c *Consumer) poll(ctx context.Context) error {
	in := &awssqs.ReceiveMessageInput{
		QueueUrl:                    aws.String(c.cfg.QueueURL),
		MaxNumberOfMessages:         c.cfg.MaxMessages,
		WaitTimeSeconds:             seconds(c.cfg.WaitTime),
		MessageAttributeNames:       []string{"All"},
		MessageSystemAttributeNames: []types.MessageSystemAttributeName{types.MessageSystemAttributeNameAll},
	}
	if c.cfg.VisibilityTimeout > 0 {
		in.VisibilityTimeout = seconds(c.cfg.VisibilityTimeout)
	}
	out, err := c.api.ReceiveMessage(ctx, in)
	if err != nil {
		return err
	}
	if len(out.Messages) == 0 {
		return nil
	}
	// Settle on a context that survives cancellation, so messages already
	// received are deleted or rescheduled rather than left invisible.
	settle := context.WithoutCancel(ctx)

	var (
		del  []types.Message
		msgs = make([]xinbox.Message, 0, len(out.Messages))
		raw  = make([]types.Message, 0, len(out.Messages))
	)
	for _, sm := range out.Messages {
		m, err := c.message(sm)
		if err != nil {
			consume.LogDrop(c.cfg.Logger, "sqs", m, err)
			del = append(del, sm)
			continue
		}
		msgs = append(msgs, m)
		raw = append(raw, sm)
	}
	order := consume.Unordered
	if strings.HasSuffix(c.cfg.QueueURL, ".fifo") {
		order = consume.PerKey // keep FIFO message-group order
	}
	for i, err := range consume.DeliverOrdered(ctx, c.r, msgs, order) {
		switch consume.Classify(err) {
		case consume.Ack:
			del = append(del, raw[i])
		case consume.Drop:
			consume.LogDrop(c.cfg.Logger, "sqs", msgs[i], err)
			del = append(del, raw[i])
		case consume.Retry:
			c.retry(settle, raw[i], msgs[i], err)
		}
	}
	c.delete(settle, del)
	return nil
}

func (c *Consumer) retry(ctx context.Context, sm types.Message, m xinbox.Message, cause error) {
	count, _ := strconv.Atoi(sm.Attributes[string(types.MessageSystemAttributeNameApproximateReceiveCount)])
	d := min(c.cfg.Backoff(max(count, 1)), maxVisibility)
	secs := seconds(d + time.Second - 1) // round up
	c.cfg.Logger.Warn("xinbox/sqs: delivery failed; message will be redelivered", "queue", c.queue,
		"message_id", m.ID, "receive_count", count, "retry_in", time.Duration(secs)*time.Second, "err", cause)
	if _, err := c.api.ChangeMessageVisibility(ctx, &awssqs.ChangeMessageVisibilityInput{
		QueueUrl: aws.String(c.cfg.QueueURL), ReceiptHandle: sm.ReceiptHandle, VisibilityTimeout: secs,
	}); err != nil {
		// The message reappears after the queue's visibility timeout instead.
		c.cfg.Logger.Warn("xinbox/sqs: change visibility failed", "queue", c.queue, "err", err)
	}
}

func (c *Consumer) delete(ctx context.Context, msgs []types.Message) {
	for start := 0; start < len(msgs); start += 10 {
		part := msgs[start:min(start+10, len(msgs))]
		entries := make([]types.DeleteMessageBatchRequestEntry, len(part))
		for i, m := range part {
			entries[i] = types.DeleteMessageBatchRequestEntry{Id: aws.String(strconv.Itoa(i)), ReceiptHandle: m.ReceiptHandle}
		}
		out, err := c.api.DeleteMessageBatch(ctx, &awssqs.DeleteMessageBatchInput{
			QueueUrl: aws.String(c.cfg.QueueURL), Entries: entries,
		})
		if err != nil {
			// Not fatal: the messages are redelivered and de-duplicated.
			c.cfg.Logger.Warn("xinbox/sqs: delete failed", "queue", c.queue, "err", err)
			continue
		}
		for _, f := range out.Failed {
			c.cfg.Logger.Warn("xinbox/sqs: delete failed", "queue", c.queue,
				"code", aws.ToString(f.Code), "err", aws.ToString(f.Message))
		}
	}
}

func (c *Consumer) message(sm types.Message) (xinbox.Message, error) {
	m, err := Decode(sm, c.queue, c.cfg.SNSEnvelope)
	if c.cfg.ID != nil {
		m.ID = c.cfg.ID(sm)
	}
	return m, err
}

// snsEnvelope is the JSON body SNS writes to SQS without raw delivery.
type snsEnvelope struct {
	Type              string `json:"Type"`
	MessageID         string `json:"MessageId"`
	TopicArn          string `json:"TopicArn"`
	Message           string `json:"Message"`
	MessageAttributes map[string]struct {
		Type  string `json:"Type"`
		Value string `json:"Value"`
	} `json:"MessageAttributes"`
}

// seconds converts d to whole seconds, clamped to [0, 12h].
func seconds(d time.Duration) int32 {
	return int32(min(max(d, 0), maxVisibility) / time.Second) //nolint:gosec // clamped to 43200
}

// Decode converts an SQS message to an inbox message with the mapping
// described in the package documentation. topic is the Message.Topic to set.
// An error means the message can never be decoded (it is marked permanent);
// the returned message still carries what could be read, for logging.
func Decode(sm types.Message, topic string, unwrapSNS bool) (xinbox.Message, error) {
	m := xinbox.Message{Topic: topic, ID: aws.ToString(sm.MessageId)}
	body, attrs := aws.ToString(sm.Body), stringAttributes(sm.MessageAttributes)
	fallbackID := sm.Attributes[string(types.MessageSystemAttributeNameMessageDeduplicationId)]
	if unwrapSNS {
		if env, ok := unwrap(body); ok {
			body, attrs, fallbackID = env.Message, env.attributes(), env.MessageID
		}
	}
	if err := unpackHeaders(attrs); err != nil {
		return m, err
	}
	payload, err := decodeBody(body, attrs[AttrEncoding])
	if err != nil {
		return m, err
	}
	m.Payload = payload
	delete(attrs, AttrEncoding)
	if fallbackID != "" {
		m.ID = fallbackID
	}
	if len(attrs) == 0 {
		attrs = nil
	}
	consume.ApplyHeaders(&m, attrs)
	if m.Key == "" {
		m.Key = sm.Attributes[string(types.MessageSystemAttributeNameMessageGroupId)]
	}
	return m, nil
}

func stringAttributes(in map[string]types.MessageAttributeValue) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		if v.StringValue != nil {
			out[k] = *v.StringValue
		}
	}
	return out
}

func unwrap(body string) (snsEnvelope, bool) {
	var env snsEnvelope
	ok := json.Unmarshal([]byte(body), &env) == nil && env.Type == "Notification" && env.MessageID != ""
	return env, ok
}

func (e snsEnvelope) attributes() map[string]string {
	out := make(map[string]string, len(e.MessageAttributes))
	for k, v := range e.MessageAttributes {
		if v.Type != "Binary" {
			out[k] = v.Value
		}
	}
	return out
}

// unpackHeaders merges the packed AttrHeaders JSON attribute into attrs.
func unpackHeaders(attrs map[string]string) error {
	packed, ok := attrs[AttrHeaders]
	if !ok {
		return nil
	}
	var h map[string]string
	if err := json.Unmarshal([]byte(packed), &h); err != nil {
		return xinbox.Permanent(fmt.Errorf("sqs: decode %s attribute: %w", AttrHeaders, err))
	}
	delete(attrs, AttrHeaders)
	for k, v := range h {
		attrs[k] = v
	}
	return nil
}

func decodeBody(body, encoding string) ([]byte, error) {
	switch encoding {
	case "":
		return []byte(body), nil
	case "empty":
		return []byte{}, nil
	case "base64":
		b, err := base64.StdEncoding.DecodeString(body)
		if err != nil {
			return nil, xinbox.Permanent(fmt.Errorf("sqs: decode base64 body: %w", err))
		}
		return b, nil
	}
	return nil, xinbox.Permanent(fmt.Errorf("sqs: unknown %s %q", AttrEncoding, encoding))
}
