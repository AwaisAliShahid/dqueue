package queue

import (
	"context"
	"sync"
	"time"

	"github.com/rs/zerolog/log"
)

// Scheduler handles background tasks like lease expiry
type Scheduler struct {
	queue    *Queue
	interval time.Duration

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// NewScheduler creates a new scheduler for the queue
func NewScheduler(queue *Queue, checkInterval time.Duration) *Scheduler {
	ctx, cancel := context.WithCancel(context.Background())
	return &Scheduler{
		queue:    queue,
		interval: checkInterval,
		ctx:      ctx,
		cancel:   cancel,
	}
}

// Start begins the scheduler goroutines
func (s *Scheduler) Start() {
	s.wg.Add(1)
	go s.leaseExpiryLoop()

	log.Info().Dur("interval", s.interval).Msg("Scheduler started")
}

// Stop gracefully stops the scheduler
func (s *Scheduler) Stop() {
	s.cancel()
	s.wg.Wait()
	log.Info().Msg("Scheduler stopped")
}

// leaseExpiryLoop periodically checks for expired leases
func (s *Scheduler) leaseExpiryLoop() {
	defer s.wg.Done()

	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()

	for {
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			expired := s.queue.ExpireLeases()
			if len(expired) > 0 {
				log.Info().
					Int("count", len(expired)).
					Strs("task_ids", expired).
					Msg("Expired leases returned to pending")
			}
		}
	}
}
