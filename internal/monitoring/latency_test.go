package monitoring

import (
	"sync"
	"testing"
	"time"
)

func TestLatencyRecorder_Percentiles(t *testing.T) {
	recorder := NewLatencyRecorder()

	for i := 1; i <= 100; i++ {
		recorder.Record(time.Duration(i) * time.Millisecond)
	}

	p50, p95, p99 := recorder.Percentiles()

	if p50 != 50*time.Millisecond {
		t.Fatalf("p50 = %v, want %v", p50, 50*time.Millisecond)
	}

	if p95 != 95*time.Millisecond {
		t.Fatalf("p95 = %v, want %v", p95, 95*time.Millisecond)
	}

	if p99 != 99*time.Millisecond {
		t.Fatalf("p99 = %v, want %v", p99, 99*time.Millisecond)
	}
}

func TestLatencyRecorder_PercentilesUnsortedInput(t *testing.T) {
	recorder := NewLatencyRecorder()

	recorder.Record(100 * time.Millisecond)
	recorder.Record(10 * time.Millisecond)
	recorder.Record(50 * time.Millisecond)
	recorder.Record(20 * time.Millisecond)

	p50, _, _ := recorder.Percentiles()

	if p50 != 20*time.Millisecond {
		t.Fatalf("p50 = %v, want %v", p50, 20*time.Millisecond)
	}
}

func TestLatencyRecorder_PercentilesEmpty(t *testing.T) {
	recorder := NewLatencyRecorder()

	p50, p95, p99 := recorder.Percentiles()

	if p50 != 0 {
		t.Fatalf("p50 = %v, want 0", p50)
	}

	if p95 != 0 {
		t.Fatalf("p95 = %v, want 0", p95)
	}

	if p99 != 0 {
		t.Fatalf("p99 = %v, want 0", p99)
	}
}

func TestLatencyRecorder_ConcurrentRecord(t *testing.T) {
	recorder := NewLatencyRecorder()

	var wg sync.WaitGroup

	for i := 0; i < 10; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			for j := 0; j < 1000; j++ {
				recorder.Record(time.Millisecond)
			}
		}()
	}

	wg.Wait()

	p50, p95, p99 := recorder.Percentiles()

	if p50 != time.Millisecond {
		t.Fatalf("p50 = %v, want %v", p50, time.Millisecond)
	}

	if p95 != time.Millisecond {
		t.Fatalf("p95 = %v, want %v", p95, time.Millisecond)
	}

	if p99 != time.Millisecond {
		t.Fatalf("p99 = %v, want %v", p99, time.Millisecond)
	}
}
