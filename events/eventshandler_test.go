package events_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/restream/reindexer/v5/bindings"
	"github.com/restream/reindexer/v5/cjson"
	"github.com/restream/reindexer/v5/events"
	"github.com/stretchr/testify/require"
)

const (
	testEventNs  = "testEventsNs"
	eventTimeout = 3 * time.Second
)

type streamBinding struct{ bindings.RawBinding }

func (streamBinding) Subscribe(context.Context, *bindings.SubscriptionOptions) error { return nil }
func (streamBinding) Unsubscribe(context.Context) error                              { return nil }

type eventBuffer []byte

func (b eventBuffer) GetBuf() []byte { return b }
func (eventBuffer) Free()            {}

func makeEvent(shard int) eventBuffer {
	const withShardID = 1 << 4
	s := cjson.NewSerializer(nil)
	s.PutVarUInt(1).PutVarUInt(withShardID).PutUInt32(^uint32(0)).PutVString(testEventNs)
	s.PutVarInt(int64(events.EventTypeItemInsert))
	s.PutVarInt(int64(shard))
	return eventBuffer(s.Bytes())
}

func subscribe(t *testing.T, h *events.EventsHandler) *events.EventsStream {
	t.Helper()
	stream := h.CreateStream(t.Context(), events.DefaultEventsStreamOptions())
	require.NoError(t, stream.Error())
	t.Cleanup(func() { require.NoError(t, stream.Close(context.Background())) })
	return stream
}

func await[T any](t *testing.T, ch <-chan T, phase string) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(eventTimeout):
		t.Fatalf("timed out waiting for %s", phase)
		var zero T
		return zero
	}
}

func expectEvent(t *testing.T, stream *events.EventsStream, shard int) {
	t.Helper()
	event := await(t, stream.Chan(), "event")
	require.NotNil(t, event)
	require.Equal(t, shard, event.ShardID())
}

func expectClosed(t *testing.T, stream *events.EventsStream) {
	t.Helper()
	select {
	case _, open := <-stream.Chan():
		require.False(t, open, "expected closed stream")
	case <-time.After(eventTimeout):
		t.Fatal("stream did not close")
	}
}

type trackedBuffer struct {
	eventBuffer
	beforeRead func()
	frees      int
}

func (b *trackedBuffer) GetBuf() []byte {
	if b.beforeRead != nil {
		b.beforeRead()
	}
	return b.eventBuffer.GetBuf()
}

func (b *trackedBuffer) Free() { b.frees++ }

func asyncCall(f func() error) <-chan error {
	done := make(chan error, 1)
	go func() { done <- f() }()
	return done
}

func pausePublication(t *testing.T, h *events.EventsHandler, data eventBuffer) func() {
	t.Helper()
	reading, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	t.Cleanup(release)
	b := &trackedBuffer{eventBuffer: data, beforeRead: func() {
		close(reading)
		<-resume
	}}
	done := asyncCall(func() error { return h.OnEvent(b) })
	await(t, reading, "start of event decoding")
	return func() {
		t.Helper()
		release()
		require.NoError(t, await(t, done, "paused publication"))
		require.Equal(t, 1, b.frees)
	}
}

func TestStreamsReceiveSingleEvent(t *testing.T) {
	// Race startup of the two readers against one publication. A second event
	// could hide a missed wakeup.
	for attempt := range 64 {
		h := events.NewEventsHandler(streamBinding{})
		first, second := subscribe(t, h), subscribe(t, h)
		require.NoError(t, h.OnEvent(makeEvent(attempt)))
		for _, stream := range []*events.EventsStream{first, second} {
			expectEvent(t, stream, attempt)
		}
		require.NoError(t, first.Close(t.Context()))
		require.NoError(t, second.Close(t.Context()))
	}
}

func TestCloseEmptyStream(t *testing.T) {
	for _, name := range []string{"last stream", "another stream remains"} {
		t.Run(name, func(t *testing.T) {
			h := events.NewEventsHandler(streamBinding{})
			stream := subscribe(t, h)
			if name == "another stream remains" {
				subscribe(t, h)
			}
			// Let the reader deliver its last event before closing an empty stream.
			require.NoError(t, h.OnEvent(makeEvent(0)))
			expectEvent(t, stream, 0)
			require.NoError(t, stream.Close(t.Context()))
			expectClosed(t, stream)
		})
	}
}

func TestConcurrentEventPublication(t *testing.T) {
	// Exercise a partially filled block and either side of its 1024th entry.
	for _, tc := range []struct {
		name    string
		prefill int
	}{
		{"partial tail", 1}, {"last slot", 1023}, {"full tail", 1024},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := events.NewEventsHandler(streamBinding{})
			stream := subscribe(t, h)
			for i := range tc.prefill {
				require.NoError(t, h.OnEvent(makeEvent(i)))
			}
			finish := pausePublication(t, h, makeEvent(tc.prefill+1))
			second := asyncCall(func() error { return h.OnEvent(makeEvent(tc.prefill)) })
			require.NoError(t, await(t, second, "concurrent publication"))
			finish()

			for i := range tc.prefill + 2 {
				expectEvent(t, stream, i)
			}
		})
	}
}

func TestStreamClosesAfterError(t *testing.T) {
	h := events.NewEventsHandler(streamBinding{})
	stream := subscribe(t, h)
	finish := pausePublication(t, h, makeEvent(0))
	want := errors.New("subscription failed")
	failed := asyncCall(func() error { return h.OnError(want) })
	require.NoError(t, await(t, failed, "error publication"))
	expectClosed(t, stream)
	require.Same(t, want, stream.Error())
	finish()
}

func TestPublicationWithoutStreams(t *testing.T) {
	h := events.NewEventsHandler(streamBinding{})
	b := &trackedBuffer{eventBuffer: makeEvent(0)}
	require.NoError(t, h.OnEvent(b))
	require.Equal(t, 1, b.frees)
}

func TestEventDecodeErrors(t *testing.T) {
	h := events.NewEventsHandler(streamBinding{})
	stream := subscribe(t, h)
	invalid := &trackedBuffer{eventBuffer: eventBuffer{2}}
	require.Error(t, h.OnEvent(invalid))
	require.Equal(t, 1, invalid.frees)
	require.NoError(t, h.OnEvent(makeEvent(0)))
	expectEvent(t, stream, 0)

	truncated := &trackedBuffer{eventBuffer: eventBuffer{1, 0}}
	err := h.OnEvent(truncated)
	require.Error(t, err)
	require.Equal(t, 1, truncated.frees)
	expectClosed(t, stream)
	require.Equal(t, err, stream.Error())
}
