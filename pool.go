package workerpool

import (
	"context"
	"fmt"
	"sync"
	"time"
)

type Result[R any] struct {
	Value R
	Err   error
}

type Handler[J, R any] func(ctx context.Context, job J) (R, error)

func Run[J, R any](ctx context.Context, workers int, jobs <-chan J, fn Handler[J, R], bufferSize int) <-chan Result[R] {
	results := make(chan Result[R], bufferSize)
	var wg sync.WaitGroup

	for i := 0; i < workers; i++ {
		wg.Go(func() {
			for {
				select {
				case <-ctx.Done():
					return
				default:
				}
				select {
				case <-ctx.Done():
					return
				case job, ok := <-jobs:
					if !ok {
						return
					}
					val, err := fn(ctx, job)
					select {
					case <-ctx.Done():
						return
					case results <- Result[R]{val, err}:
					}
				}
			}
		})
	}
	go func() {
		wg.Wait()
		close(results)
	}()
	return results
}

type Job struct {
	ID   int
	Data string
}
type Output struct {
	ID     int
	Result string
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	test_string := "abcdefghijklmnopqrstuvwxyz"
	const (
		bufferSize = 10
		workers    = 4
		totalJobs  = 20
	)
	handler := func(ctx context.Context, job Job) (Output, error) {
		timer := time.NewTimer(10 * time.Millisecond * time.Duration(job.ID))
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return Output{job.ID, ""}, ctx.Err()
		case <-timer.C:
			return Output{
				ID:     job.ID,
				Result: job.Data + " processed",
			}, nil
		}
	}
	jobs := make(chan Job, bufferSize)
	go func() {
		defer close(jobs)
		for j := 1; j <= totalJobs; j++ {
			jobs <- Job{ID: j, Data: string(test_string[j-1])}
		}
	}()
	results := Run(ctx, workers, jobs, handler, bufferSize)
	for result := range results {
		err, id, res := result.Err, result.Value.ID, result.Value.Result
		if err != nil {
			fmt.Printf("Job %d failed: %v\n", id, err.Error())
			continue
		}
		fmt.Printf("%s with ID %d\n", res, id)
	}
}
