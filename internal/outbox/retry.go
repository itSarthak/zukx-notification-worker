package outbox

import "time"

// DefaultDelays are the waits before the first, second and third retry.
var DefaultDelays = []time.Duration{2 * time.Second, 10 * time.Second, 45 * time.Second}

// MaxRetryAfter bounds how long a provider's Retry-After can postpone an attempt.
const MaxRetryAfter = 2 * time.Minute

// Policy decides when a failed send is tried again.
type Policy struct {
	Delays         []time.Duration
	JitterFraction float64
	// Rand returns a value in [0, 1). It is injected so tests are deterministic.
	Rand func() float64
}

// Next takes the number of failed attempts so far (including the one that just failed) and the
// provider's Retry-After, if any. It returns the wait before the next attempt, or final=true
// once the retries are used up. Jitter only lengthens the wait; Retry-After can lengthen it too.
func (p Policy) Next(failures int, retryAfter time.Duration) (delay time.Duration, final bool) {
	if failures > len(p.Delays) {
		return 0, true
	}
	delay = p.Delays[failures-1]
	if p.JitterFraction > 0 && p.Rand != nil {
		delay += time.Duration(float64(delay) * p.JitterFraction * p.Rand())
	}
	if retryAfter > MaxRetryAfter {
		retryAfter = MaxRetryAfter
	}
	if retryAfter > delay {
		delay = retryAfter
	}
	return delay, false
}
