package loadshed_test

import (
	"testing"

	"github.com/abhipray-cpu/grip/internal/loadshed"
)

func FuzzShedder_Admit(f *testing.F) {
	f.Add(100, 0, 10)
	f.Add(10, 4, 5)
	f.Add(1, 0, 20)

	f.Fuzz(func(t *testing.T, capacity int, priorityInt int, operations int) {
		if capacity <= 0 || capacity > 10000 {
			t.Skip()
		}
		if priorityInt < 0 || priorityInt > 4 {
			t.Skip()
		}
		if operations <= 0 || operations > 100 {
			t.Skip()
		}

		s := loadshed.NewShedder(loadshed.Config{
			Capacity: capacity,
		})

		priority := loadshed.Priority(priorityInt)

		for i := 0; i < operations; i++ {
			err := s.Admit(priority)
			if err == nil {
				s.Done()
			} else if !loadshed.IsLoadShed(err) {
				t.Fatalf("unexpected error: %v", err)
			}
		}

		if s.Inflight() != 0 {
			t.Fatalf("expected 0 inflight, got %d", s.Inflight())
		}
	})
}
