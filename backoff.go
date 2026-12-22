package ferryq

import (
	"math/rand/v2"
	"time"
)

// Backoff returns how long to wait after the given failed attempt (1 is the
// first). The ceiling doubles from base up to limit, and the result is random
// in its upper half so jobs that failed together do not all retry together.
func Backoff(attempt int, base, limit time.Duration) time.Duration {
	d := base
	for i := 1; i < attempt && d < limit; i++ {
		d *= 2
	}
	d = min(d, limit)
	return d/2 + rand.N(d/2+1)
}
