package flux

import "sync"

// workItem is a single chunk to transfer.
type workItem struct {
	fileIndex  uint32
	chunkIndex uint64
}

// scheduler is a concurrency-safe work queue of chunks. Workers pull items with
// next; a failed send is returned with requeue so another worker retries it.
// next blocks until an item is available or the queue is drained and closed.
type scheduler struct {
	mu          sync.Mutex
	cond        *sync.Cond
	queue       []workItem
	outstanding int  // items handed out but not yet acked/requeued
	closed      bool // no more items will ever be added
	aborted     bool // abandon all remaining work (fatal error elsewhere)
}

func newScheduler() *scheduler {
	s := &scheduler{}
	s.cond = sync.NewCond(&s.mu)
	return s
}

// seed loads the queue from a need list and closes it to further seeding.
func (s *scheduler) seed(nl NeedList) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, fn := range nl.Files {
		for _, c := range fn.Need {
			s.queue = append(s.queue, workItem{fileIndex: fn.Index, chunkIndex: c})
		}
	}
	s.closed = true
	s.cond.Broadcast()
}

// next returns the next item, blocking until one is available. ok is false when
// the queue is drained and nothing is outstanding (all work done).
func (s *scheduler) next() (workItem, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for {
		if s.aborted {
			return workItem{}, false
		}
		if len(s.queue) > 0 {
			item := s.queue[len(s.queue)-1]
			s.queue = s.queue[:len(s.queue)-1]
			s.outstanding++
			return item, true
		}
		if s.closed && s.outstanding == 0 {
			return workItem{}, false
		}
		s.cond.Wait()
	}
}

// done marks an item successfully handled.
func (s *scheduler) done() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.outstanding--
	if s.outstanding == 0 && len(s.queue) == 0 {
		s.cond.Broadcast() // wake workers so they can observe drained+closed
	}
}

// abort abandons all remaining work, waking every blocked worker so it exits.
func (s *scheduler) abort() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.aborted = true
	s.cond.Broadcast()
}

// requeue returns a failed item for retry.
func (s *scheduler) requeue(item workItem) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.outstanding--
	s.queue = append(s.queue, item)
	s.cond.Broadcast()
}
