package processing

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/autalipovdaryn/marketflow/internal/domain"
	"github.com/autalipovdaryn/marketflow/internal/monitoring"
)

type fakeBatchSinkInterface interface {
	WriteBatch(ctx context.Context, updates []domain.PriceUpdate) error
	Batches() [][]domain.PriceUpdate
}

type aliasingBatchSink struct {
	mu      sync.Mutex
	batches [][]domain.PriceUpdate
}

func (s *aliasingBatchSink) WriteBatch(
	ctx context.Context,
	updates []domain.PriceUpdate,
) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.batches = append(s.batches, updates)

	return nil
}

func (s *aliasingBatchSink) Batches() [][]domain.PriceUpdate {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.batches
}

type fakeBatchSink struct {
	mu      sync.Mutex
	batches [][]domain.PriceUpdate
	err     error
}

func (f *fakeBatchSink) WriteBatch(ctx context.Context, updates []domain.PriceUpdate) error {
	if f.err != nil {
		return f.err
	}

	batch := make([]domain.PriceUpdate, len(updates))
	copy(batch, updates)

	f.mu.Lock()
	defer f.mu.Unlock()

	f.batches = append(f.batches, batch)

	return nil
}

func (f *fakeBatchSink) Batches() [][]domain.PriceUpdate {
	f.mu.Lock()
	defer f.mu.Unlock()

	result := make([][]domain.PriceUpdate, len(f.batches))

	for i, batch := range f.batches {
		copiedBatch := make([]domain.PriceUpdate, len(batch))
		copy(copiedBatch, batch)
		result[i] = copiedBatch
	}

	return result
}

func waitForBatches(t *testing.T, sink fakeBatchSinkInterface, count int) [][]domain.PriceUpdate {
	t.Helper()

	deadline := time.Now().Add(time.Second)

	for time.Now().Before(deadline) {
		batches := sink.Batches()

		if len(batches) >= count {
			return batches
		}

		time.Sleep(time.Millisecond)
	}

	t.Fatalf("timeout waiting for %d batches", count)

	return nil
}

func TestBatchWriter_FlushBySize(t *testing.T) {
	sink := &fakeBatchSink{}

	latencyRecorder := monitoring.NewLatencyRecorder()

	writer, err := NewBatchWriter(sink, 3, time.Hour)
	if err != nil {
		t.Fatalf("NewBatchWriter() error = %v", err)
	}

	writer.SetLatencyRecorder(latencyRecorder)

	updates := make(chan domain.PriceUpdate)

	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan error, 1)

	go func() {
		done <- writer.Start(ctx, updates)
	}()

	update1 := domain.PriceUpdate{
		Exchange: "exchange1",
		Pair:     "BTCUSDT",
		Price:    100000,
	}

	update2 := domain.PriceUpdate{
		Exchange: "exchange1",
		Pair:     "BTCUSDT",
		Price:    100100,
	}

	update3 := domain.PriceUpdate{
		Exchange: "exchange1",
		Pair:     "BTCUSDT",
		Price:    100200,
	}

	updates <- update1
	updates <- update2
	updates <- update3

	batches := waitForBatches(t, sink, 1)

	if len(batches) != 1 {
		t.Fatalf("got %d batches; want 1", len(batches))
	}

	if len(batches[0]) != 3 {
		t.Fatalf("got batch size %d; want 3", len(batches[0]))
	}

	if batches[0][0] != update1 {
		t.Fatalf("got first update %+v; want %+v", batches[0][0], update1)
	}

	if batches[0][1] != update2 {
		t.Fatalf("got second update %+v; want %+v", batches[0][1], update2)
	}

	if batches[0][2] != update3 {
		t.Fatalf("got third update %+v; want %+v", batches[0][2], update3)
	}

	cancel()

	err = <-done
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Start() error = %v; want %v", err, context.Canceled)
	}

	batches = sink.Batches()

	if len(batches) != 1 {
		t.Fatalf("got %d batches after cancellation; want 1", len(batches))
	}

	if persisted := writer.PersistedTotal(); persisted != 3 {
		t.Fatalf("got persisted: %d; want: 3", persisted)
	}

	if samplesCount := latencyRecorder.Count(); samplesCount != len(batches[0]) {
		t.Fatalf("got samples count: %d; want: %d", samplesCount, len(batches[0]))
	}

	p50, p95, p99 := latencyRecorder.Percentiles()

	if p50 <= 0 || p95 <= 0 || p99 <= 0 {
		t.Fatal("expected positive latency")
	}

}

func TestBatchWriter_MultipleSuccessfulFlushes(t *testing.T) {
	sink := &fakeBatchSink{}

	latencyRecorder := monitoring.NewLatencyRecorder()

	writer, err := NewBatchWriter(sink, 3, time.Second)
	if err != nil {
		t.Fatalf("NewBatchWriter() error = %v", err)
	}

	writer.SetLatencyRecorder(latencyRecorder)

	updates := make(chan domain.PriceUpdate)

	done := make(chan error, 1)

	go func() {
		done <- writer.Start(context.Background(), updates)
	}()

	update1 := domain.PriceUpdate{
		Exchange: "exchange1",
		Pair:     "BTCUSDT",
		Price:    100000,
	}

	update2 := domain.PriceUpdate{
		Exchange: "exchange1",
		Pair:     "BTCUSDT",
		Price:    100100,
	}

	update3 := domain.PriceUpdate{
		Exchange: "exchange1",
		Pair:     "BTCUSDT",
		Price:    100200,
	}

	updates <- update1
	updates <- update2
	updates <- update3

	batches := waitForBatches(t, sink, 1)

	if len(batches) != 1 {
		t.Fatalf("got %d batches; want 1", len(batches))
	}

	if len(batches[0]) != 3 {
		t.Fatalf("got batch size %d; want 3", len(batches[0]))
	}

	if batches[0][0] != update1 {
		t.Fatalf("got first update %+v; want %+v", batches[0][0], update1)
	}

	if batches[0][1] != update2 {
		t.Fatalf("got second update %+v; want %+v", batches[0][1], update2)
	}

	if batches[0][2] != update3 {
		t.Fatalf("got third update %+v; want %+v", batches[0][2], update3)
	}

	updates <- update1
	updates <- update2

	close(updates)

	err = <-done
	if err != nil {
		t.Fatalf("Start() error = %v; want nil", err)
	}

	batches = sink.Batches()

	if len(batches) != 2 {
		t.Fatalf("got %d batches; want 2", len(batches))
	}

	if len(batches[1]) != 2 {
		t.Fatalf("got batch size %d; want 2", len(batches[1]))
	}

	if batches[1][0] != update1 {
		t.Fatalf("got first update %+v; want %+v", batches[1][0], update1)
	}

	if batches[1][1] != update2 {
		t.Fatalf("got second update %+v; want %+v", batches[1][1], update2)
	}

	if persisted := writer.PersistedTotal(); persisted != 5 {
		t.Fatalf("got persisted: %d; want: 5", persisted)
	}

	if samplesCount := latencyRecorder.Count(); samplesCount != len(batches[0])+len(batches[1]) {
		t.Fatalf("got samples count: %d; want: %d", samplesCount, len(batches[0])+len(batches[1]))
	}

	p50, p95, p99 := latencyRecorder.Percentiles()

	if p50 <= 0 || p95 <= 0 || p99 <= 0 {
		t.Fatal("expected positive latency")
	}
}

func TestBatchWriter_FlushByInterval(t *testing.T) {
	sink := &fakeBatchSink{}

	latencyRecorder := monitoring.NewLatencyRecorder()

	writer, err := NewBatchWriter(
		sink,
		10,
		20*time.Millisecond,
	)
	if err != nil {
		t.Fatalf("NewBatchWriter() error = %v", err)
	}

	writer.SetLatencyRecorder(latencyRecorder)

	updates := make(chan domain.PriceUpdate)

	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan error, 1)

	go func() {
		done <- writer.Start(ctx, updates)
	}()

	update1 := domain.PriceUpdate{
		Exchange: "exchange1",
		Pair:     "BTCUSDT",
		Price:    100000,
	}

	update2 := domain.PriceUpdate{
		Exchange: "exchange1",
		Pair:     "ETHUSDT",
		Price:    3000,
	}

	updates <- update1
	updates <- update2

	batches := waitForBatches(t, sink, 1)

	if len(batches) != 1 {
		t.Fatalf("got %d batches; want 1", len(batches))
	}

	if len(batches[0]) != 2 {
		t.Fatalf("got batch size %d; want 2", len(batches[0]))
	}

	if batches[0][0] != update1 {
		t.Fatalf("got first update %+v; want %+v", batches[0][0], update1)
	}

	if batches[0][1] != update2 {
		t.Fatalf("got second update %+v; want %+v", batches[0][1], update2)
	}

	cancel()

	err = <-done
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Start() error = %v; want %v", err, context.Canceled)
	}

	batches = sink.Batches()

	if len(batches) != 1 {
		t.Fatalf("got %d batches after cancellation; want 1", len(batches))
	}

	if persisted := writer.PersistedTotal(); persisted != 2 {
		t.Fatalf("got persisted: %d; want: 2", persisted)
	}

	if samplesCount := latencyRecorder.Count(); samplesCount != len(batches[0]) {
		t.Fatalf("got samples count: %d; want: %d", samplesCount, len(batches[0]))
	}

	p50, p95, p99 := latencyRecorder.Percentiles()

	if p50 <= 0 || p95 <= 0 || p99 <= 0 {
		t.Fatal("expected positive latency")
	}
}

func TestBatchWriter_FlushOnChannelClose(t *testing.T) {
	sink := &fakeBatchSink{}

	latencyRecorder := monitoring.NewLatencyRecorder()

	writer, err := NewBatchWriter(
		sink,
		10,
		time.Hour,
	)
	if err != nil {
		t.Fatalf("NewBatchWriter() error = %v", err)
	}

	writer.SetLatencyRecorder(latencyRecorder)

	updates := make(chan domain.PriceUpdate)

	done := make(chan error, 1)

	go func() {
		done <- writer.Start(context.Background(), updates)
	}()

	update1 := domain.PriceUpdate{
		Exchange: "exchange1",
		Pair:     "BTCUSDT",
		Price:    100000,
	}

	update2 := domain.PriceUpdate{
		Exchange: "exchange1",
		Pair:     "BTCUSDT",
		Price:    100100,
	}

	updates <- update1
	updates <- update2

	close(updates)

	err = <-done
	if err != nil {
		t.Fatalf("Start() error = %v; want nil", err)
	}

	batches := sink.Batches()

	if len(batches) != 1 {
		t.Fatalf("got %d batches; want 1", len(batches))
	}

	if len(batches[0]) != 2 {
		t.Fatalf("got batch size %d; want 2", len(batches[0]))
	}

	if batches[0][0] != update1 {
		t.Fatalf("got first update %+v; want %+v", batches[0][0], update1)
	}

	if batches[0][1] != update2 {
		t.Fatalf("got second update %+v; want %+v", batches[0][1], update2)
	}

	if persisted := writer.PersistedTotal(); persisted != 2 {
		t.Fatalf("got persisted: %d; want: 2", persisted)
	}

	if samplesCount := latencyRecorder.Count(); samplesCount != len(batches[0]) {
		t.Fatalf("got samples count: %d; want: %d", samplesCount, len(batches[0]))
	}

	p50, p95, p99 := latencyRecorder.Percentiles()

	if p50 <= 0 || p95 <= 0 || p99 <= 0 {
		t.Fatal("expected positive latency")
	}
}

func TestBatchWriter_FlushOnContextCancel(t *testing.T) {
	sink := &fakeBatchSink{}

	latencyRecorder := monitoring.NewLatencyRecorder()

	writer, err := NewBatchWriter(
		sink,
		10,
		time.Hour,
	)
	if err != nil {
		t.Fatalf("NewBatchWriter() error = %v", err)
	}

	writer.SetLatencyRecorder(latencyRecorder)

	updates := make(chan domain.PriceUpdate)

	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan error, 1)

	go func() {
		done <- writer.Start(ctx, updates)
	}()

	update1 := domain.PriceUpdate{
		Exchange: "exchange1",
		Pair:     "BTCUSDT",
		Price:    100000,
	}

	update2 := domain.PriceUpdate{
		Exchange: "exchange1",
		Pair:     "ETHUSDT",
		Price:    3000,
	}

	updates <- update1
	updates <- update2

	cancel()

	err = <-done
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Start() error = %v; want %v", err, context.Canceled)
	}

	batches := sink.Batches()

	if len(batches) != 1 {
		t.Fatalf("got %d batches; want 1", len(batches))
	}

	if len(batches[0]) != 2 {
		t.Fatalf("got batch size %d; want 2", len(batches[0]))
	}

	if batches[0][0] != update1 {
		t.Fatalf("got first update %+v; want %+v", batches[0][0], update1)
	}

	if batches[0][1] != update2 {
		t.Fatalf("got second update %+v; want %+v", batches[0][1], update2)
	}

	if persisted := writer.PersistedTotal(); persisted != 2 {
		t.Fatalf("got persisted: %d; want: 2", persisted)
	}

	if samplesCount := latencyRecorder.Count(); samplesCount != len(batches[0]) {
		t.Fatalf("got samples count: %d; want: %d", samplesCount, len(batches[0]))
	}

	p50, p95, p99 := latencyRecorder.Percentiles()

	if p50 <= 0 || p95 <= 0 || p99 <= 0 {
		t.Fatal("expected positive latency")
	}

}

func TestBatchWriter_ReturnsSinkError(t *testing.T) {
	wantErr := errors.New("write batch failed")

	sink := &fakeBatchSink{
		err: wantErr,
	}

	latencyRecorder := monitoring.NewLatencyRecorder()

	writer, err := NewBatchWriter(
		sink,
		1,
		time.Hour,
	)
	if err != nil {
		t.Fatalf("NewBatchWriter() error = %v", err)
	}

	writer.SetLatencyRecorder(latencyRecorder)

	updates := make(chan domain.PriceUpdate)

	done := make(chan error, 1)

	go func() {
		done <- writer.Start(context.Background(), updates)
	}()

	updates <- domain.PriceUpdate{
		Exchange: "exchange1",
		Pair:     "BTCUSDT",
		Price:    100000,
	}

	err = <-done

	if !errors.Is(err, wantErr) {
		t.Fatalf("Start() error = %v; want %v", err, wantErr)
	}

	if persisted := writer.PersistedTotal(); persisted != 0 {
		t.Fatalf("got persisted: %d; want: 0", persisted)
	}

	if samplesCount := latencyRecorder.Count(); samplesCount != 0 {
		t.Fatalf("got samples count: %d; want: %d", samplesCount, 0)
	}

}

func TestBatchWriter_DoesNotWriteEmptyBatch(t *testing.T) {
	sink := &fakeBatchSink{}

	writer, err := NewBatchWriter(
		sink,
		10,
		10*time.Millisecond,
	)
	if err != nil {
		t.Fatalf("NewBatchWriter() error = %v", err)
	}

	updates := make(chan domain.PriceUpdate)

	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan error, 1)

	go func() {
		done <- writer.Start(ctx, updates)
	}()

	time.Sleep(50 * time.Millisecond)

	if batches := sink.Batches(); len(batches) != 0 {
		t.Fatalf("got %d batches before cancellation; want 0", len(batches))
	}

	cancel()

	err = <-done
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Start() error = %v; want %v", err, context.Canceled)
	}

	if batches := sink.Batches(); len(batches) != 0 {
		t.Fatalf("got %d batches after cancellation; want 0", len(batches))
	}

	if persisted := writer.PersistedTotal(); persisted != 0 {
		t.Fatalf("got persisted: %d; want: 0", persisted)
	}
}

func TestBatchWriter_BatchIsNotMutatedAfterFlush(t *testing.T) {
	sink := &aliasingBatchSink{}

	writer, err := NewBatchWriter(
		sink,
		2,
		time.Hour,
	)
	if err != nil {
		t.Fatalf("NewBatchWriter() error = %v", err)
	}

	updates := make(chan domain.PriceUpdate)

	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan error, 1)

	go func() {
		done <- writer.Start(ctx, updates)
	}()

	update1 := domain.PriceUpdate{
		Exchange: "exchange1",
		Pair:     "BTCUSDT",
		Price:    100000,
	}

	update2 := domain.PriceUpdate{
		Exchange: "exchange1",
		Pair:     "BTCUSDT",
		Price:    100100,
	}

	update3 := domain.PriceUpdate{
		Exchange: "exchange1",
		Pair:     "BTCUSDT",
		Price:    100200,
	}

	update4 := domain.PriceUpdate{
		Exchange: "exchange1",
		Pair:     "BTCUSDT",
		Price:    100300,
	}

	updates <- update1
	updates <- update2

	waitForBatches(t, sink, 1)

	updates <- update3
	updates <- update4

	batches := waitForBatches(t, sink, 2)

	if batches[0][0] != update1 || batches[0][1] != update2 {
		t.Fatalf(
			"first batch was mutated: got %+v; want [%+v %+v]",
			batches[0],
			update1,
			update2,
		)
	}

	if batches[1][0] != update3 || batches[1][1] != update4 {
		t.Fatalf(
			"got second batch %+v; want [%+v %+v]",
			batches[1],
			update3,
			update4,
		)
	}

	cancel()

	err = <-done
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Start() error = %v; want %v", err, context.Canceled)
	}

	if persisted := writer.PersistedTotal(); persisted != 4 {
		t.Fatalf("got persisted: %d; want: 4", persisted)
	}
}

func TestNewBatchWriter_NilSink(t *testing.T) {
	writer, err := NewBatchWriter(
		nil,
		10,
		time.Second,
	)

	if err == nil {
		t.Fatal("expected error")
	}

	if writer != nil {
		t.Fatalf("got writer %+v; want nil", writer)
	}
}

func TestNewBatchWriter_InvalidBatchSize(t *testing.T) {
	tests := []int{
		0,
		-1,
	}

	for _, batchSize := range tests {
		t.Run("invalid batch size", func(t *testing.T) {
			writer, err := NewBatchWriter(
				&fakeBatchSink{},
				batchSize,
				time.Second,
			)

			if err == nil {
				t.Fatal("expected error")
			}

			if writer != nil {
				t.Fatalf("got writer %+v; want nil", writer)
			}
		})
	}
}

func TestNewBatchWriter_InvalidFlushInterval(t *testing.T) {
	tests := []time.Duration{
		0,
		-time.Second,
	}

	for _, interval := range tests {
		t.Run("invalid flush interval", func(t *testing.T) {
			writer, err := NewBatchWriter(
				&fakeBatchSink{},
				10,
				interval,
			)

			if err == nil {
				t.Fatal("expected error")
			}

			if writer != nil {
				t.Fatalf("got writer %+v; want nil", writer)
			}
		})
	}
}
