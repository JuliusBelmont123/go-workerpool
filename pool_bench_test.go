package workerpool

import (
	"context"
	"fmt"
	"testing"
)

func BenchmarkRun(b *testing.B) {
	const (
		workers = 4
		batch   = 256
	)
	handler := func(ctx context.Context, job int) (int, error) {
		return job * 2, nil
	}
	configurations := []struct {
		name          string
		jobsBuffer    int
		resultsBuffer int
	}{
		{"Unbuffered", 0, 0},
		{"Buffered", 64, 64},
		{"BufferedJobs", 64, 0},
		{"BufferedResults", 0, 64},
	}
	for _, config := range configurations {
		b.Run(config.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(8 * batch)
			for i := 0; i < b.N; i++ {
				jobs := make(chan int, config.jobsBuffer)
				results := Run[int, int](context.Background(), workers, jobs, handler, config.resultsBuffer)
				go func() {
					defer close(jobs)
					for j := 0; j < batch; j++ {
						jobs <- j
					}
				}()
				count := 0
				for range results {
					count++
				}
				if count != batch {
					b.Fatalf("expected %d results but got %d", batch, count)
				}
			}
		})
	}
}

func BenchmarkPool(b *testing.B) {
	const batch = 256
	workerCounts := []int{1, 4, 8, 16}
	handler := func(ctx context.Context, job int) (int, error) {
		return job * 2, nil
	}
	for _, workers := range workerCounts {
		b.Run(fmt.Sprintf("workers_%d", workers), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				jobs := make(chan int, 64)
				go func() {
					defer close(jobs)
					for j := 0; j < batch; j++ {
						jobs <- j
					}
				}()
				results := Run[int, int](context.Background(), workers, jobs, handler, 64)
				count := 0
				for range results {
					count++
				}
				if count != batch {
					b.Fatalf("expected %d results, got %d", batch, count)
				}
			}
		})
	}
}
