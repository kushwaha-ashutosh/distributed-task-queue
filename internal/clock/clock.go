package clock

import "time"

// Clock abstracts time.Now for deterministic tests.
type Clock interface {
	Now() time.Time
}

type Real struct{}

func (Real) Now() time.Time { return time.Now() }

type Mock struct {
	T time.Time
}

func (m *Mock) Now() time.Time { return m.T }
func (m *Mock) Advance(d time.Duration) { m.T = m.T.Add(d) }
