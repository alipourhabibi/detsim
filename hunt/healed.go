package hunt

import "github.com/alipourhabibi/detsim/sim"

// RunHealed is the liveness check: cancel the inputs still planned, make the
// network perfect, bring every machine back up, and run for budget. Liveness
// has no instant to point at, so it is a run mode rather than a predicate.
//
// The repairs are inputs like any other, so they are in the records, the hash
// and the log.
func RunHealed(s *sim.Sim, budget sim.Duration) error {
	now := s.Now()
	// Drop inputs still planned for later, or a crash planned past the last
	// RunUntil would fire in the middle of the healed phase.
	s.Submit(now, sim.CancelScheduled{})
	s.Submit(now, sim.Quiesce{}) // no rules, no loss, no dup, FIFO
	for _, m := range s.Machines() {
		switch s.Status(m) {
		case sim.Crashed:
			s.Submit(now, sim.Restart{Machine: m})
		case sim.Paused:
			s.Submit(now, sim.Resume{Machine: m})
		}
	}
	return s.RunUntil(now.Add(budget))
}
