package workerpool

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestRun(t *testing.T) {
	const (
		totalJobs = 200
		workers   = 5
		alphabets = "abcdefghijklmnopqrstuvwxyz"
	)
	var active atomic.Int64
	var peak atomic.Int64
	handler := func(ctx context.Context, job Job) (Output, error) {
		current := active.Add(1)
		defer active.Add(-1)
		for {
			old := peak.Load()
			if current <= old {
				break
			}
			if peak.CompareAndSwap(old, current) {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
		return Output{ID: job.ID, Result: job.Data}, nil
	}
	jobs := make(chan Job)
	go func() {
		defer close(jobs)
		for i := 0; i < totalJobs; i++ {
			jobs <- Job{ID: i, Data: string(alphabets[i%26])}
		}
	}()
	results := Run[Job, Output](context.Background(), workers, jobs, handler, 0)
	count := 0
	seen := make([]bool, totalJobs)
	multi := false
	for result := range results {
		if result.Err != nil {
			t.Errorf("error: %v", result.Err)
			continue
		}
		if seen[result.Value.ID] == false {
			seen[result.Value.ID] = true
		} else {
			multi = true
		}
		count++
	}
	if multi {
		t.Errorf("multiple jobs with same output ids recieved")
	}
	for i := 0; i < totalJobs; i++ {
		if !seen[i] {
			t.Errorf("Job %d was not processed", i)
		}
	}
	if count != totalJobs {
		t.Errorf("expected %d but only %d completed", totalJobs, count)
	}
	if got := peak.Load(); got > workers {
		t.Errorf("only %d workers allocated but peak work of %d seen", workers, got)
	}
	if got := active.Load(); got != 0 {
		t.Errorf("%d workers are still active", got)
	}
	if got := peak.Load(); got != workers {
		t.Errorf("%d workers but peak only went to %d", workers, got)
	}
	t.Logf("processed %d jobs", count)
	t.Logf("Peak concurrency was %d", peak.Load())
}

func TestRunCancellation(t *testing.T) {
	const (
		totalJobs = 20
		workers   = 4
	)
	ctx, cancel := context.WithCancel(context.Background())
	handler := func(ctx context.Context, job int) (int, error) {
		timer := time.NewTimer(5 * time.Second)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-timer.C:
			break
		}
		return job * 2, nil
	}
	jobs := make(chan int)
	// close(jobs)
	go func() {
		defer close(jobs)
		for i := 1; i <= totalJobs; i++ {
			jobs <- i
		}
	}()
	results := Run[int, int](ctx, workers, jobs, handler, 0)
	time.Sleep(2 * time.Second) // wait in main till midway
	cancel()
	done := make(chan struct{})
	go func() {
		count := 0
		for range results {
			count++
		}
		t.Logf("%d results taken", count)
		close(done)
	}()
	select {
	case <-done:
		t.Logf("results channel closed successfully")
	case <-time.After(3 * time.Second):
		t.Fatal("worker pool didnt shutdown post cancellation")
	}
}

func TestPoolStress(t *testing.T) {
	const totalJobs = 10000
	workerCounts := []int{1, 4, 16, 64}
	for _, workers := range workerCounts {
		t.Run(fmt.Sprintf("workers_%d", workers), func(t *testing.T) {
			ctx := context.Background()
			jobs := make(chan int, 64)
			var active atomic.Int64
			var peak atomic.Int64
			handler := func(ctx context.Context, job int) (int, error) {
				current := active.Add(1)
				defer active.Add(-1)
				for {
					old := peak.Load()
					if current <= old {
						break
					}
					if peak.CompareAndSwap(old, current) {
						break
					}
				}
				if job%10 == 0 {
					runtime.Gosched()
				}
				return job * 2, nil
			}
			go func() {
				defer close(jobs)
				for i := 0; i < totalJobs; i++ {
					jobs <- i
				}
			}()
			results := Run[int, int](ctx, workers, jobs, handler, 64)
			seen := make([]bool, totalJobs)
			count := 0
			for result := range results {
				if result.Err != nil {
					t.Errorf("unexpected error: %v", result.Err)
					continue
				}
				id := result.Value / 2
				if id < 0 || id >= totalJobs {
					t.Errorf("invalid result ID: %d", id)
					continue
				}
				if seen[id] {
					t.Errorf("duplicate result: %d", id)
					continue
				}
				seen[id] = true
				count++
			}
			if count != totalJobs {
				t.Errorf("expected %d results, got %d", totalJobs, count)
			}
			for id, found := range seen {
				if !found {
					t.Errorf("missing result for job %d", id)
				}
			}
			if got := peak.Load(); got > int64(workers) {
				t.Errorf("peak concurrency %d exceeded workers %d", got, workers)
			}
			if got := active.Load(); got != 0 {
				t.Errorf("workers still active: %d", got)
			}
			t.Logf("workers=%d jobs=%d peak=%d", workers, count, peak.Load())
		})
	}
}

func TestPoolMultipleProducers(t *testing.T) {
	const (
		producers   = 4
		perProducer = 2500
		totalJobs   = producers * perProducer
	)
	ctx := context.Background()
	jobs := make(chan int, 64)
	var producerWG sync.WaitGroup
	for i := 0; i < producers; i++ {
		producerWG.Go(func() {
			for j := 0; j < perProducer; j++ {
				jobs <- i*perProducer + j
			}
		})
	}
	go func() {
		producerWG.Wait()
		close(jobs)
	}()
	handler := func(ctx context.Context, job int) (int, error) {
		runtime.Gosched()
		return job, nil
	}
	results := Run[int, int](ctx, 16, jobs, handler, 64)
	seen := make([]bool, totalJobs)
	count := 0
	for result := range results {
		if result.Err != nil {
			t.Fatal(result.Err)
		}
		id := result.Value
		if id < 0 || id >= totalJobs || seen[id] {
			t.Fatalf("invalid or duplicate result: %d", id)
		}
		seen[id] = true
		count++
	}
	if count != totalJobs {
		t.Fatalf("expected %d results, got %d", totalJobs, count)
	}
}

func TestPoolStressCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	jobs := make(chan int, 100)
	var active atomic.Int64
	handler := func(ctx context.Context, job int) (int, error) {
		active.Add(1)
		defer active.Add(-1)
		timer := time.NewTimer(5 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-timer.C:
			return job, nil
		}
	}
	producerDone := make(chan struct{})
	go func() {
		defer close(producerDone)
		defer close(jobs)
		for i := 0; i < 10000; i++ {
			select {
			case <-ctx.Done():
				return
			case jobs <- i:
			}
		}
	}()
	results := Run[int, int](ctx, 16, jobs, handler, 64)
	select {
	case <-results:
	case <-time.After(2 * time.Second):
		t.Fatal("no result received")
	}
	cancel()
	done := make(chan struct{})
	go func() {
		for range results {
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("pool failed to shut down after cancellation")
	}
	select {
	case <-producerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("producer failed to exit")
	}
	if got := active.Load(); got != 0 {
		t.Errorf("handlers still active: %d", got)
	}
}
