// Package pool — worker.go
//
// WorkerPool runs a fixed number of goroutines that process jobs from a
// bounded channel.  Used for both the provisioner and the reclamation pipeline
// so that neither path can saturate the infrastructure API or the Go scheduler.
package pool

import (
	"context"
	"sync"
)

// job is a unit of work executed by the worker pool.
type job struct {
	fn func(ctx context.Context)
}

// WorkerPool manages a fixed number of goroutines processing jobs.
type WorkerPool struct {
	name        string
	concurrency int
	queue       chan job
	wg          sync.WaitGroup
	once        sync.Once
	cancelFn    context.CancelFunc
}

// NewWorkerPool creates a pool with concurrency goroutines and a job-queue
// buffer of queueSize.
func NewWorkerPool(name string, concurrency, queueSize int) *WorkerPool {
	if concurrency < 1 {
		concurrency = 1
	}
	return &WorkerPool{
		name:        name,
		concurrency: concurrency,
		queue:       make(chan job, queueSize),
	}
}

// Start launches the worker goroutines under the given context. The workers
// run until Stop is called or ctx is cancelled.
func (wp *WorkerPool) Start(ctx context.Context) {
	wp.once.Do(func() {
		workerCtx, cancel := context.WithCancel(ctx)
		wp.cancelFn = cancel

		for i := 0; i < wp.concurrency; i++ {
			wp.wg.Add(1)
			go func() {
				defer wp.wg.Done()
				for {
					select {
					case j, ok := <-wp.queue:
						if !ok {
							return
						}
						j.fn(workerCtx)
					case <-workerCtx.Done():
						return
					}
				}
			}()
		}
	})
}

// Submit enqueues fn for execution.  Returns false if the queue is full
// (caller may choose to run synchronously or return backpressure to upstream).
func (wp *WorkerPool) Submit(fn func(ctx context.Context)) bool {
	select {
	case wp.queue <- job{fn: fn}:
		return true
	default:
		return false
	}
}

// SubmitBlocking enqueues fn, blocking until space is available or ctx expires.
func (wp *WorkerPool) SubmitBlocking(ctx context.Context, fn func(ctx context.Context)) error {
	select {
	case wp.queue <- job{fn: fn}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Stop signals workers to exit and waits for in-flight jobs to complete.
func (wp *WorkerPool) Stop() {
	if wp.cancelFn != nil {
		wp.cancelFn()
	}
	close(wp.queue)
	wp.wg.Wait()
}

// QueueLen returns the number of pending jobs.
func (wp *WorkerPool) QueueLen() int {
	return len(wp.queue)
}
