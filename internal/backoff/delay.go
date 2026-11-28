// pattern: Functional Core
package backoff

import "time"

func nextDelay(current, factor, cap time.Duration) time.Duration {
	if current >= cap || current > cap/factor {
		return cap
	}
	return current * factor
}

func jitterDelay(current, cap time.Duration, jitter, sample float64) time.Duration {
	delay := float64(current) * (1 + jitter*(2*sample-1))
	if delay >= float64(cap) {
		return cap
	}
	if delay <= 0 {
		return 0
	}
	return time.Duration(delay)
}
