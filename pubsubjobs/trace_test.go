package pubsubjobs

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"slices"
	"sync"
	"testing"

	"cloud.google.com/go/pubsub/v2"
	pubsubpb "cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"github.com/roadrunner-server/api-plugins/v6/jobs"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc"
)

type fakePubSubServer struct {
	pubsubpb.UnimplementedPublisherServer
	pubsubpb.UnimplementedSubscriberServer

	mu        sync.Mutex
	published []*pubsubpb.PubsubMessage
}

func (*fakePubSubServer) CreateTopic(_ context.Context, req *pubsubpb.Topic) (*pubsubpb.Topic, error) {
	return req, nil
}

func (*fakePubSubServer) CreateSubscription(_ context.Context, req *pubsubpb.Subscription) (*pubsubpb.Subscription, error) {
	return req, nil
}

func (s *fakePubSubServer) Publish(_ context.Context, req *pubsubpb.PublishRequest) (*pubsubpb.PublishResponse, error) {
	s.mu.Lock()
	s.published = append(s.published, req.GetMessages()...)
	ids := make([]string, len(req.GetMessages()))
	for i := range req.GetMessages() {
		ids[i] = fmt.Sprintf("msg-%d", len(s.published)-len(req.GetMessages())+i+1)
	}
	s.mu.Unlock()

	return &pubsubpb.PublishResponse{MessageIds: ids}, nil
}

func (s *fakePubSubServer) messages() []*pubsubpb.PubsubMessage {
	s.mu.Lock()
	defer s.mu.Unlock()

	return slices.Clone(s.published)
}

func startFakePubSubServer(t *testing.T) (*fakePubSubServer, string) {
	t.Helper()

	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	fake := &fakePubSubServer{}
	gs := grpc.NewServer()
	pubsubpb.RegisterPublisherServer(gs, fake)
	pubsubpb.RegisterSubscriberServer(gs, fake)

	go func() {
		_ = gs.Serve(lis)
	}()
	t.Cleanup(func() {
		gs.GracefulStop()
		_ = lis.Close()
	})

	return fake, lis.Addr().String()
}

type traceTestCfg struct {
	endpoint string
}

func (c *traceTestCfg) UnmarshalKey(_ string, out any) error {
	if cfg, ok := out.(*config); ok {
		cfg.Endpoint = c.endpoint
		cfg.Insecure = true
		cfg.ProjectID = "test-project"
		cfg.Topic = "test-topic"
	}

	return nil
}

func (*traceTestCfg) Has(string) bool { return true }

type traceTestPipeline struct {
	name      string
	projectID string
	topic     string
	priority  int64
}

func (*traceTestPipeline) With(string, any)                    {}
func (p *traceTestPipeline) Name() string                      { return p.name }
func (*traceTestPipeline) Driver() string                      { return pluginName }
func (*traceTestPipeline) Has(string) bool                     { return false }
func (*traceTestPipeline) Int(_ string, d int) int             { return d }
func (*traceTestPipeline) Bool(_ string, d bool) bool          { return d }
func (p *traceTestPipeline) Priority() int64                   { return p.priority }
func (*traceTestPipeline) Map(string, map[string]string) error { return nil }
func (*traceTestPipeline) Get(string) any                      { return nil }
func (p *traceTestPipeline) String(k, d string) string {
	switch k {
	case projectIDKey:
		return p.projectID
	case topicKey:
		return p.topic
	default:
		return d
	}
}

type traceTestQueue struct {
	items chan jobs.Job
}

func (q *traceTestQueue) Insert(item jobs.Job) { q.items <- item }
func (*traceTestQueue) Remove(string) []jobs.Job {
	return nil
}
func (q *traceTestQueue) ExtractMin() jobs.Job { return <-q.items }
func (q *traceTestQueue) Len() uint64          { return uint64(len(q.items)) }

func newTraceTestPubSubDriver(t *testing.T, useConfig bool, tp *sdktrace.TracerProvider) (*Driver, *fakePubSubServer, *traceTestQueue) {
	t.Helper()

	srv, addr := startFakePubSubServer(t)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	pipe := &traceTestPipeline{
		name:      "mail",
		projectID: "test-project",
		topic:     "test-topic",
		priority:  10,
	}
	q := &traceTestQueue{items: make(chan jobs.Job, 4)}
	cfg := &traceTestCfg{endpoint: addr}

	var (
		drv *Driver
		err error
	)
	if useConfig {
		drv, err = FromConfig(t.Context(), tp, "mail", log, cfg, pipe, q)
	} else {
		drv, err = FromPipeline(t.Context(), tp, pipe, log, cfg, q)
	}
	require.NoError(t, err)
	t.Cleanup(func() { _ = drv.Stop(context.Background()) })

	return drv, srv, q
}

func TestTracePropagationPushAndConsumeActiveOTEL(t *testing.T) {
	const (
		incomingTraceIDHex = "120f8a404939b97f421a85987290fcd2"
		producerSpanIDHex  = "54c68ba15d8bc32d"
	)

	traceID, err := trace.TraceIDFromHex(incomingTraceIDHex)
	require.NoError(t, err)
	spanID, err := trace.SpanIDFromHex(producerSpanIDHex)
	require.NoError(t, err)

	remoteSC := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: trace.FlagsSampled,
		Remote:     true,
	})

	tests := []struct {
		name             string
		useConfig        bool
		withCallerSpan   bool
		withParentTrace  bool
		inputHeaders     map[string][]string
		extraWantHeaders map[string][]string
	}{
		{
			name:            "FromPipeline with lowercase traceparent, tracestate, and baggage",
			withCallerSpan:  true,
			withParentTrace: true,
			inputHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceIDHex + "-" + producerSpanIDHex + "-01"},
				"tracestate":  {"vendor=value"},
				"baggage":     {"user=alice"},
				"x-custom":    {"keep"},
			},
			extraWantHeaders: map[string][]string{
				"tracestate": {"vendor=value"},
				"baggage":    {"user=alice"},
				"x-custom":   {"keep"},
			},
		},
		{
			name:            "FromPipeline with canonical Traceparent",
			withCallerSpan:  true,
			withParentTrace: true,
			inputHeaders: map[string][]string{
				"Traceparent": {"00-" + incomingTraceIDHex + "-" + producerSpanIDHex + "-01"},
			},
		},
		{
			name:         "FromPipeline without caller span still emits google_pub_sub_push and injects headers",
			inputHeaders: nil,
		},
		{
			name:           "FromConfig with caller span and nil headers",
			useConfig:      true,
			withCallerSpan: true,
			inputHeaders:   nil,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			exp := tracetest.NewInMemoryExporter()
			tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
			t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

			drv, srv, q := newTraceTestPubSubDriver(t, tc.useConfig, tp)

			pushCtx := t.Context()
			if tc.withParentTrace {
				pushCtx = trace.ContextWithRemoteSpanContext(pushCtx, remoteSC)
			}
			var callerSpan trace.Span
			if tc.withCallerSpan {
				pushCtx, callerSpan = tp.Tracer("jobs").Start(pushCtx, "push")
				callerSpan.End()
			}

			msgJob := &testMessage{
				id:       "job-1",
				name:     "mail.login",
				groupID:  "mail",
				payload:  []byte(`{"email":"a@b.test"}`),
				headers:  maps.Clone(tc.inputHeaders),
				priority: 1,
			}
			require.NoError(t, drv.Push(pushCtx, msgJob))

			msgs := srv.messages()
			require.Len(t, msgs, 1)

			var pushSpan, psPushSpan tracetest.SpanStub
			for _, s := range exp.GetSpans() {
				switch s.Name {
				case "push":
					pushSpan = s
				case "google_pub_sub_push":
					psPushSpan = s
				}
			}
			require.Equal(t, "google_pub_sub_push", psPushSpan.Name)
			if tc.withCallerSpan {
				require.Equal(t, pushSpan.SpanContext.TraceID(), psPushSpan.SpanContext.TraceID())
				require.Equal(t, pushSpan.SpanContext.SpanID(), psPushSpan.Parent.SpanID())
			}
			if tc.withParentTrace {
				require.Equal(t, incomingTraceIDHex, psPushSpan.SpanContext.TraceID().String())
			}

			expectedWire := map[string][]string{
				"traceparent": {
					fmt.Sprintf("00-%s-%s-01", psPushSpan.SpanContext.TraceID().String(), psPushSpan.SpanContext.SpanID().String()),
				},
				"uber-trace-id": {
					fmt.Sprintf("%s:%s:0:1", psPushSpan.SpanContext.TraceID().String(), psPushSpan.SpanContext.SpanID().String()),
				},
			}
			maps.Copy(expectedWire, tc.extraWantHeaders)

			var wireHeaders map[string][]string
			require.NoError(t, json.Unmarshal([]byte(msgs[0].GetAttributes()[jobs.RRHeaders]), &wireHeaders))
			require.Equal(t, expectedWire, wireHeaders)

			drv.handleMessage(t.Context(), &pubsub.Message{
				ID:         "msg-1",
				Data:       msgs[0].GetData(),
				Attributes: maps.Clone(msgs[0].GetAttributes()),
			})

			item := q.ExtractMin()

			var psListenerSpan tracetest.SpanStub
			for _, s := range exp.GetSpans() {
				if s.Name == "google_pub_sub_listener" {
					psListenerSpan = s
				}
			}
			require.Equal(t, "google_pub_sub_listener", psListenerSpan.Name)
			require.Equal(t, psPushSpan.SpanContext.TraceID(), psListenerSpan.SpanContext.TraceID())
			require.Equal(t, psPushSpan.SpanContext.SpanID(), psListenerSpan.Parent.SpanID())

			expectedConsumed := map[string][]string{
				"traceparent": {
					fmt.Sprintf("00-%s-%s-01", psListenerSpan.SpanContext.TraceID().String(), psListenerSpan.SpanContext.SpanID().String()),
				},
				"uber-trace-id": {
					fmt.Sprintf("%s:%s:0:1", psListenerSpan.SpanContext.TraceID().String(), psListenerSpan.SpanContext.SpanID().String()),
				},
			}
			maps.Copy(expectedConsumed, tc.extraWantHeaders)
			require.Equal(t, expectedConsumed, item.Headers())

			ctxJSON, err := item.Context()
			require.NoError(t, err)

			var parsed struct {
				Headers map[string][]string `json:"headers"`
			}
			require.NoError(t, json.Unmarshal(ctxJSON, &parsed))
			require.Equal(t, expectedConsumed, parsed.Headers)
		})
	}
}

func TestTracePropagationDirectMessageActiveOTEL(t *testing.T) {
	const (
		traceID             = "120f8a404939b97f421a85987290fcd2"
		staleProducerSpanID = "54c68ba15d8bc32d"
		externalSpanID      = "ad7acdb5412c20d6"
	)

	tests := []struct {
		name             string
		rawHeadersAttr   string
		wantParentSpanID string
		extraWant        map[string][]string
	}{
		{
			name:             "external lowercase traceparent with tracestate and baggage",
			rawHeadersAttr:   fmt.Sprintf(`{"traceparent":["00-%s-%s-01"],"tracestate":["vendor=value"],"baggage":["user=alice"]}`, traceID, externalSpanID),
			wantParentSpanID: externalSpanID,
			extraWant: map[string][]string{
				"tracestate": {"vendor=value"},
				"baggage":    {"user=alice"},
			},
		},
		{
			name:             "rolling upgrade message with stale lowercase and newer canonical Traceparent",
			rawHeadersAttr:   fmt.Sprintf(`{"traceparent":["00-%s-%s-01"],"Traceparent":["00-%s-%s-01"]}`, traceID, staleProducerSpanID, traceID, externalSpanID),
			wantParentSpanID: externalSpanID,
		},
		{
			name:           "null headers attribute starts root span without panicking",
			rawHeadersAttr: "null",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			exp := tracetest.NewInMemoryExporter()
			tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
			t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

			drv, _, q := newTraceTestPubSubDriver(t, false, tp)

			drv.handleMessage(t.Context(), &pubsub.Message{
				ID:   "msg-1",
				Data: []byte(`{"ok":true}`),
				Attributes: map[string]string{
					jobs.RRID:       "job-1",
					jobs.RRJob:      "mail.login",
					jobs.RRHeaders:  tc.rawHeadersAttr,
					jobs.RRPriority: "1",
					jobs.RRDelay:    "0",
					jobs.RRAutoAck:  "false",
				},
			})

			item := q.ExtractMin()

			spans := exp.GetSpans()
			require.Len(t, spans, 1)
			sp := spans[0]
			require.Equal(t, "google_pub_sub_listener", sp.Name)

			if tc.wantParentSpanID != "" {
				require.Equal(t, traceID, sp.SpanContext.TraceID().String())
				require.Equal(t, tc.wantParentSpanID, sp.Parent.SpanID().String())
			} else {
				require.False(t, sp.Parent.IsValid())
			}

			expected := map[string][]string{
				"traceparent": {
					fmt.Sprintf("00-%s-%s-01", sp.SpanContext.TraceID().String(), sp.SpanContext.SpanID().String()),
				},
				"uber-trace-id": {
					fmt.Sprintf("%s:%s:0:1", sp.SpanContext.TraceID().String(), sp.SpanContext.SpanID().String()),
				},
			}
			maps.Copy(expected, tc.extraWant)
			require.Equal(t, expected, item.Headers())
		})
	}
}

func TestTracePropagationNonRecordingOTEL(t *testing.T) {
	const (
		incomingTraceIDHex = "120f8a404939b97f421a85987290fcd2"
		producerSpanIDHex  = "54c68ba15d8bc32d"
	)

	neverTP := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.NeverSample()))
	t.Cleanup(func() { _ = neverTP.Shutdown(context.Background()) })

	sampledExp := tracetest.NewInMemoryExporter()
	sampledTP := sdktrace.NewTracerProvider(sdktrace.WithSyncer(sampledExp))
	t.Cleanup(func() { _ = sampledTP.Shutdown(context.Background()) })

	tests := []struct {
		name         string
		useConfig    bool
		tracer       *sdktrace.TracerProvider
		inputHeaders map[string][]string
		wantHeaders  map[string][]string
	}{
		{
			name:   "FromPipeline nil tracer preserves lowercase traceparent without adding canonical or jaeger headers",
			tracer: nil,
			inputHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceIDHex + "-" + producerSpanIDHex + "-01"},
				"x-custom":    {"keep"},
			},
			wantHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceIDHex + "-" + producerSpanIDHex + "-01"},
				"x-custom":    {"keep"},
			},
		},
		{
			name:         "FromConfig nil tracer with nil headers leaves wire and consumed headers empty",
			useConfig:    true,
			tracer:       nil,
			inputHeaders: nil,
			wantHeaders:  map[string][]string{},
		},
		{
			name:   "never-sampled SDK tracer preserves lowercase traceparent without injecting unrecorded span",
			tracer: neverTP,
			inputHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceIDHex + "-" + producerSpanIDHex + "-01"},
				"x-custom":    {"keep"},
			},
			wantHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceIDHex + "-" + producerSpanIDHex + "-01"},
				"x-custom":    {"keep"},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			drv, srv, q := newTraceTestPubSubDriver(t, tc.useConfig, tc.tracer)
			if tc.tracer == nil {
				require.Equal(t, noop.NewTracerProvider(), drv.tracer)
			}

			// Even with a sampled parent span in ctx, a noop or never-sampled driver must not inject.
			parentCtx, sp := sampledTP.Tracer("jobs").Start(t.Context(), "caller")
			sp.End()

			msgJob := &testMessage{
				id:       "job-1",
				name:     "mail.login",
				groupID:  "mail",
				payload:  []byte(`{"email":"a@b.test"}`),
				headers:  maps.Clone(tc.inputHeaders),
				priority: 1,
			}
			require.NoError(t, drv.Push(parentCtx, msgJob))

			msgs := srv.messages()
			require.Len(t, msgs, 1)

			var wireHeaders map[string][]string
			require.NoError(t, json.Unmarshal([]byte(msgs[0].GetAttributes()[jobs.RRHeaders]), &wireHeaders))
			require.Equal(t, tc.wantHeaders, wireHeaders)

			drv.handleMessage(t.Context(), &pubsub.Message{
				ID:         "msg-1",
				Data:       msgs[0].GetData(),
				Attributes: maps.Clone(msgs[0].GetAttributes()),
			})

			item := q.ExtractMin()
			require.Equal(t, tc.wantHeaders, item.Headers())
		})
	}
}
