# workerpool

A small generic Go worker pool built on channels, `context.Context`, and `sync.WaitGroup`. It reads jobs from an input channel, runs a bounded number of worker goroutines, and streams results to a returned channel.

## Design and channel rules

- `Run[J, R any](ctx, workers, jobs, fn, bufferSize)` takes a caller-owned receive-only `jobs` channel and returns a receive-only `<-chan Result[R]`.
- The caller closes `jobs` when no more work will be sent. `Run` closes `results` from a separate goroutine after `wg.Wait()` finishes.
- `bufferSize` sets the capacity of `results` (`0` for unbuffered). Negative values panic in `make`.
- Workers start with `sync.WaitGroup.Go`, so Go 1.25+ is required (`go.mod` specifies `go 1.27.5`).
- Before each receive, a worker checks `ctx.Done()` non-blockingly, then blocks on either `ctx.Done()` or `jobs`.
- After `fn(ctx, job)` returns, the worker selects between `ctx.Done()` and sending `Result[R]{Value, Err}` on `results`. On cancellation, unsent results are dropped and the worker exits.
- Handler errors are returned inside `Result.Err` and do not stop other workers.

## Usage

```go
ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
defer cancel()

jobs := make(chan int, 10)
go func() {
	defer close(jobs)
	for i := 0; i < 20; i++ {
		jobs <- i
	}
}()

handler := func(ctx context.Context, job int) (int, error) {
	return job * 2, nil
}

results := workerpool.Run(ctx, 4, jobs, handler, 10)
for res := range results {
	if res.Err != nil {
		log.Printf("job failed: %v", res.Err)
		continue
	}
	fmt.Println(res.Value)
}
```

## Testing and benchmarks

Commands to reproduce:

```sh
go vet ./...
go test -v -race -count=5 -timeout 30s ./...
go test -coverprofile=coverage.out ./... && go tool cover -func=coverage.out && rm -f coverage.out
go test -run=^$ -bench=. -benchmem -count=3 ./...
```

Latest run environment: `go1.27.5 linux/amd64`, `12th Gen Intel(R) Core(TM) i7-12650HX`, 20 logical threads (2026-12-28). `go vet` produced no output, all 5 `-race` runs passed in 15.531s, and `Run` statement coverage was 94.4% (42.5% total because `main()` in `pool.go` is unexecuted).

Median of 3 runs (batch size 256, trivial `job * 2` handler; `BenchmarkRun` uses 4 workers, `BenchmarkPool` uses 64/64 buffers):

| Benchmark | ns/op | MB/s | B/op | allocs/op |
| --- | ---: | ---: | ---: | ---: |
| `BenchmarkRun/Unbuffered-20` (0/0) | 111929 | 18.30 | 647 | 13 |
| `BenchmarkRun/Buffered-20` (64/64) | 39752 | 51.52 | 2962 | 14 |
| `BenchmarkRun/BufferedJobs-20` (64/0) | 75784 | 27.02 | 1169 | 13 |
| `BenchmarkRun/BufferedResults-20` (0/64) | 78555 | 26.07 | 2434 | 14 |
| `BenchmarkPool/workers_1-20` | 33494 | - | 2696 | 8 |
| `BenchmarkPool/workers_4-20` | 38260 | - | 2962 | 14 |
| `BenchmarkPool/workers_8-20` | 46380 | - | 3316 | 22 |
| `BenchmarkPool/workers_16-20` | 53720 | - | 4026 | 38 |

Buffering both channels (64/64) lowers elapsed time from ~112 us/op to ~40 us/op while increasing buffer memory. With a trivial handler, adding workers adds overhead (~33.5 us/op at 1 worker to ~53.7 us/op at 16) and increases allocations by 2 per extra worker (8, 14, 22, 38).

Full outputs: [reports/test.txt](reports/test.txt) and [reports/benchmarks.txt](reports/benchmarks.txt).

## Limitations

- Skips retries, panic recovery, result ordering, error short-circuiting, draining in-flight results on cancellation, and validation for `workers <= 0` (which closes `results` immediately) or `bufferSize < 0`.
- `pool.go` also contains example types (`Job`, `Output`) and a `func main()` inside `package workerpool`, so `main()` is not runnable as a binary.
- Production Go code often uses `golang.org/x/sync/errgroup` with `SetLimit` or a semaphore instead.
