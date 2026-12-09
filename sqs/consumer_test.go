package sqs_test

import (
	"context"
	"database/sql"
	"encoding/base64"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Ali127Dev/xinbox"
	"github.com/Ali127Dev/xinbox/memstore"
	xsqs "github.com/Ali127Dev/xinbox/sqs"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

type nopExec struct{}

func (nopExec) ExecContext(context.Context, string, ...any) (sql.Result, error) { return nil, nil }

func attr(v string) types.MessageAttributeValue {
	return types.MessageAttributeValue{DataType: aws.String("String"), StringValue: aws.String(v)}
}

func TestDecode(t *testing.T) {
	tests := []struct {
		name    string
		msg     types.Message
		sns     bool
		want    xinbox.Message
		wantErr bool
	}{
		{
			name: "xoutbox text message",
			msg: types.Message{MessageId: aws.String("sqs-1"), Body: aws.String("hello"), MessageAttributes: map[string]types.MessageAttributeValue{
				"outbox-id": attr("evt-1"), "outbox-type": attr("order.created"), "outbox-key": attr("k"), "h": attr("v"),
			}},
			want: xinbox.Message{ID: "evt-1", Type: "order.created", Key: "k", Payload: []byte("hello")},
		},
		{
			name: "base64 payload and packed headers",
			msg: types.Message{MessageId: aws.String("sqs-2"), Body: aws.String(base64.StdEncoding.EncodeToString([]byte{0, 1, 0xff})),
				MessageAttributes: map[string]types.MessageAttributeValue{
					"outbox-encoding": attr("base64"),
					"outbox-headers":  attr(`{"outbox-id":"evt-2","bad name!":"x"}`),
				}},
			want: xinbox.Message{ID: "evt-2", Payload: []byte{0, 1, 0xff}},
		},
		{
			name: "empty payload",
			msg: types.Message{MessageId: aws.String("sqs-3"), Body: aws.String(" "),
				MessageAttributes: map[string]types.MessageAttributeValue{"outbox-encoding": attr("empty")}},
			want: xinbox.Message{ID: "sqs-3", Payload: []byte{}},
		},
		{
			name: "fifo fallbacks",
			msg: types.Message{MessageId: aws.String("sqs-4"), Body: aws.String("x"), Attributes: map[string]string{
				"MessageDeduplicationId": "dedup-4", "MessageGroupId": "group-4",
			}},
			want: xinbox.Message{ID: "dedup-4", Key: "group-4", Payload: []byte("x")},
		},
		{
			name: "sns envelope",
			sns:  true,
			msg: types.Message{MessageId: aws.String("sqs-5"), Body: aws.String(`{"Type":"Notification","MessageId":"sns-5",` +
				`"TopicArn":"arn:aws:sns:x","Message":"inner","MessageAttributes":{"outbox-type":{"Type":"String","Value":"t"}}}`)},
			want: xinbox.Message{ID: "sns-5", Type: "t", Payload: []byte("inner")},
		},
		{
			name: "json body without sns unwrapping",
			msg:  types.Message{MessageId: aws.String("sqs-6"), Body: aws.String(`{"Type":"Notification","MessageId":"sns-6"}`)},
			want: xinbox.Message{ID: "sqs-6", Payload: []byte(`{"Type":"Notification","MessageId":"sns-6"}`)},
		},
		{
			name:    "corrupt base64 is permanent",
			msg:     types.Message{MessageId: aws.String("sqs-7"), Body: aws.String("!!"), MessageAttributes: map[string]types.MessageAttributeValue{"outbox-encoding": attr("base64")}},
			wantErr: true,
		},
		{
			name:    "unknown encoding is permanent",
			msg:     types.Message{MessageId: aws.String("sqs-8"), Body: aws.String("x"), MessageAttributes: map[string]types.MessageAttributeValue{"outbox-encoding": attr("rot13")}},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := xsqs.Decode(tt.msg, "q", tt.sns)
			if tt.wantErr {
				if !xinbox.IsPermanent(err) {
					t.Fatalf("err = %v, want permanent", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got.ID != tt.want.ID || got.Type != tt.want.Type || got.Key != tt.want.Key ||
				string(got.Payload) != string(tt.want.Payload) || got.Payload == nil || got.Topic != "q" {
				t.Fatalf("got %+v, want %+v", got, tt.want)
			}
			if _, ok := got.Headers["outbox-encoding"]; ok {
				t.Fatal("encoding attribute leaked into headers")
			}
		})
	}
	got, _ := xsqs.Decode(tests[0].msg, "q", false)
	if got.Headers["h"] != "v" {
		t.Fatalf("headers %v", got.Headers)
	}
	got, _ = xsqs.Decode(tests[1].msg, "q", false)
	if got.Headers["bad name!"] != "x" || got.Headers["outbox-headers"] != "" {
		t.Fatalf("packed headers %v", got.Headers)
	}
}

// fakeAPI serves one batch of messages, then empty receives.
type fakeAPI struct {
	mu         sync.Mutex
	batch      []types.Message
	deleted    []string
	visibility map[string]int32
}

func (f *fakeAPI) ReceiveMessage(ctx context.Context, in *awssqs.ReceiveMessageInput, _ ...func(*awssqs.Options)) (*awssqs.ReceiveMessageOutput, error) {
	f.mu.Lock()
	batch := f.batch
	f.batch = nil
	f.mu.Unlock()
	if len(in.MessageAttributeNames) == 0 || len(in.MessageSystemAttributeNames) == 0 {
		return nil, errors.New("attributes not requested")
	}
	if batch == nil {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
	return &awssqs.ReceiveMessageOutput{Messages: batch}, nil
}

func (f *fakeAPI) DeleteMessageBatch(_ context.Context, in *awssqs.DeleteMessageBatchInput, _ ...func(*awssqs.Options)) (*awssqs.DeleteMessageBatchOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, e := range in.Entries {
		f.deleted = append(f.deleted, aws.ToString(e.ReceiptHandle))
	}
	return &awssqs.DeleteMessageBatchOutput{}, nil
}

func (f *fakeAPI) ChangeMessageVisibility(_ context.Context, in *awssqs.ChangeMessageVisibilityInput, _ ...func(*awssqs.Options)) (*awssqs.ChangeMessageVisibilityOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.visibility[aws.ToString(in.ReceiptHandle)] = in.VisibilityTimeout
	return &awssqs.ChangeMessageVisibilityOutput{}, nil
}

func TestSettle(t *testing.T) {
	msg := func(id string) types.Message {
		return types.Message{MessageId: aws.String(id), ReceiptHandle: aws.String("rh-" + id), Body: aws.String(id),
			Attributes: map[string]string{"ApproximateReceiveCount": "3"}}
	}
	undecodable := msg("bad")
	undecodable.MessageAttributes = map[string]types.MessageAttributeValue{"outbox-encoding": attr("base64")}
	api := &fakeAPI{batch: []types.Message{msg("ok"), msg("retry"), msg("poison"), undecodable}, visibility: map[string]int32{}}
	recv := xinbox.ReceiverFunc(func(_ context.Context, m xinbox.Message) error {
		switch m.ID {
		case "retry":
			return errors.New("transient")
		case "poison":
			return xinbox.Permanent(errors.New("never"))
		}
		return nil
	})
	var attempts []int
	c := xsqs.New(api, recv, xsqs.Config{QueueURL: "https://sqs.local/123/orders", Backoff: func(n int) time.Duration {
		attempts = append(attempts, n)
		return 90 * time.Second
	}})
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if err := c.Run(ctx); err != nil {
		t.Fatal(err)
	}
	api.mu.Lock()
	defer api.mu.Unlock()
	if len(api.deleted) != 3 {
		t.Fatalf("deleted %v; want ok, poison and the undecodable message", api.deleted)
	}
	if v := api.visibility["rh-retry"]; v != 90 || len(api.visibility) != 1 || attempts[0] != 3 {
		t.Fatalf("visibility %v (backoff attempts %v)", api.visibility, attempts)
	}
}

// XINBOX_SQS_ENDPOINT=http://localhost:59324 (ElasticMQ)
func TestConsumeIntegration(t *testing.T) {
	endpoint := os.Getenv("XINBOX_SQS_ENDPOINT")
	if endpoint == "" {
		t.Skip("XINBOX_SQS_ENDPOINT not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	client := awssqs.New(awssqs.Options{
		Region: "us-east-1", BaseEndpoint: aws.String(endpoint),
		Credentials: credentials.NewStaticCredentialsProvider("x", "x", ""),
	})
	q, err := client.CreateQueue(ctx, &awssqs.CreateQueueInput{QueueName: aws.String("xinbox-it-" + xinbox.NewID()[24:])})
	if err != nil {
		t.Fatal(err)
	}
	url := aws.ToString(q.QueueUrl)
	t.Cleanup(func() {
		_, _ = client.DeleteQueue(context.Background(), &awssqs.DeleteQueueInput{QueueUrl: q.QueueUrl})
	})

	send := func(body string, attrs map[string]types.MessageAttributeValue) {
		t.Helper()
		if _, err := client.SendMessage(ctx, &awssqs.SendMessageInput{QueueUrl: q.QueueUrl, MessageBody: aws.String(body), MessageAttributes: attrs}); err != nil {
			t.Fatal(err)
		}
	}
	xo := map[string]types.MessageAttributeValue{"outbox-id": attr("evt-1"), "outbox-type": attr("order.created"), "trace": attr("abc")}
	send("one", xo)
	send("one", xo) // producer retry: same event ID
	send(base64.StdEncoding.EncodeToString([]byte{0, 0xff}), map[string]types.MessageAttributeValue{
		"outbox-id": attr("evt-bin"), "outbox-encoding": attr("base64")})
	send("flaky", map[string]types.MessageAttributeValue{"outbox-id": attr("flaky")})
	send("poison", map[string]types.MessageAttributeValue{"outbox-id": attr("poison")})

	store := memstore.New()
	enq := xinbox.NewEnqueuer(store, nopExec{})
	var flaky, poison atomic.Int32
	recv := xinbox.ReceiverFunc(func(ctx context.Context, m xinbox.Message) error {
		switch m.ID {
		case "poison":
			poison.Add(1)
			return xinbox.Permanent(errors.New("never"))
		case "flaky":
			if flaky.Add(1) == 1 {
				return errors.New("transient")
			}
		}
		return enq.Receive(ctx, m)
	})
	c := xsqs.New(client, recv, xsqs.Config{QueueURL: url, WaitTime: time.Second, Concurrency: 2,
		Backoff: xinbox.ConstantBackoff(time.Second)})
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- c.Run(runCtx) }()

	deadline := time.Now().Add(30 * time.Second)
	for len(store.Records()) < 3 {
		if time.Now().After(deadline) {
			t.Fatalf("timed out with %d records, flaky=%d", len(store.Records()), flaky.Load())
		}
		time.Sleep(50 * time.Millisecond)
	}
	time.Sleep(1500 * time.Millisecond) // let deletes and redelivery windows pass
	stop()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	recs := store.Records()
	if len(recs) != 3 || recs[0].Message.ID != "evt-1" || recs[0].Message.Headers["trace"] != "abc" ||
		recs[0].Message.Topic == "" {
		t.Fatalf("records %+v", recs)
	}
	for _, r := range recs {
		if r.Message.ID == "evt-bin" && string(r.Message.Payload) != "\x00\xff" {
			t.Fatalf("binary payload %q", r.Message.Payload)
		}
	}
	if flaky.Load() < 2 || poison.Load() != 1 {
		t.Fatalf("flaky=%d poison=%d", flaky.Load(), poison.Load())
	}
	attrs, err := client.GetQueueAttributes(ctx, &awssqs.GetQueueAttributesInput{QueueUrl: q.QueueUrl,
		AttributeNames: []types.QueueAttributeName{types.QueueAttributeNameApproximateNumberOfMessages,
			types.QueueAttributeNameApproximateNumberOfMessagesNotVisible}})
	if err != nil {
		t.Fatal(err)
	}
	if attrs.Attributes["ApproximateNumberOfMessages"] != "0" || attrs.Attributes["ApproximateNumberOfMessagesNotVisible"] != "0" {
		t.Fatalf("queue not drained: %v", attrs.Attributes)
	}
}
