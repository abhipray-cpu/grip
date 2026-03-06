package unary

import (
	"context"

	"google.golang.org/grpc"

	"github.com/abhipray-cpu/grip/core"
	"github.com/abhipray-cpu/grip/internal/stream"
)

func (u *Unary) UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {

		var resp any

		exec := core.Execution{Ctx: ctx}

		err := u.Execute(ctx, exec, func(execCtx context.Context) error {
			var e error
			resp, e = handler(execCtx, req)
			return e
		})

		if err == nil {
			return resp, nil
		}

		// Map execution error to gRPC status using unified mapper
		// (handles admission rejection, shutdown, cancellation, etc.)
		st := stream.ErrorToGRPCStatus(ctx, err)
		return nil, st.Err()
	}
}
