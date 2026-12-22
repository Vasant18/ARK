package client

import (
	"context"
	"sync"

	"github.com/Vasant18/ark/chunk"
)

// DefaultPrefetch is how many chunks a restore keeps in flight ahead of the one
// it is writing: enough to hide a node's round trip, few enough that the chunks
// waiting in memory (at most this many times chunk.Max) stay small.
const DefaultPrefetch = 8

// prefetcher reads chunks ahead and hands them back in the order asked for.
// Each chunk is read by its own goroutine; the queue between the readers and the
// consumer holds at most the window, so a slow consumer stops the reading
// instead of filling memory.
type prefetcher struct {
	order  chan chan fetched
	cancel context.CancelFunc
	done   sync.WaitGroup
}

type fetched struct {
	data []byte
	err  error
}

func newPrefetcher(ctx context.Context, cs Chunks, hashes []chunk.Hash, window int) *prefetcher {
	window = max(window, 1)
	ctx, cancel := context.WithCancel(ctx)
	p := &prefetcher{order: make(chan chan fetched, window-1), cancel: cancel}
	p.done.Add(1)
	go func() {
		defer p.done.Done()
		defer close(p.order)
		var readers sync.WaitGroup
		defer readers.Wait()
		for _, h := range hashes {
			ch := make(chan fetched, 1)
			select {
			case p.order <- ch:
			case <-ctx.Done():
				return
			}
			readers.Add(1)
			go func() {
				defer readers.Done()
				data, err := cs.Get(ctx, h)
				ch <- fetched{data, err}
			}()
		}
	}()
	return p
}

// next returns the following chunk, or the error that reading it ended in.
func (p *prefetcher) next() ([]byte, error) {
	ch, ok := <-p.order
	if !ok {
		return nil, context.Canceled
	}
	r := <-ch
	return r.data, r.err
}

// stop ends the reading and waits for the readers to finish.
func (p *prefetcher) stop() {
	p.cancel()
	for range p.order {
	}
	p.done.Wait()
}
