// Package loadshed provides priority-based load shedding.
//
// Load shedding protects services during overload by rejecting low-priority
// requests first. Five priority levels are supported: Critical, High,
// Normal, Low, and BestEffort.
//
// Example:
//
//	shedder := loadshed.New(loadshed.Config{
//	    MaxLoad: 1000,
//	})
//	if err := shedder.Admit(priority); err != nil {
//	    return status.Error(codes.ResourceExhausted, "load shed")
//	}
package loadshed
