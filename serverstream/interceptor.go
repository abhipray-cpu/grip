package serverstream

import (
	"context"

	"google.golang.org/grpc"
)

// StreamServerInterceptor adapts a gRPC server-stream handler
// into the Grip server-stream execution pipeline.
//
// It does not run user code directly. It only wires gRPC to Engine.
func StreamServerInterceptor(
	engine *Engine,
	cfg *Config,
) grpc.StreamServerInterceptor {

	return func(
		srv any,
		ss grpc.ServerStream,
		info *grpc.StreamServerInfo,
		handler grpc.StreamHandler,
	) error {

		ctx := ss.Context()

		// Wrap grpc.ServerStream so we control send + close semantics.
		stream := NewStream(ctx, ss)

		// AdmissionMode is configured by the user via Config.
		// Interceptor must not hardcode policy.
		return engine.Run(
			ctx,
			stream,
			cfg.AdmissionMode,
			func(execCtx context.Context, s *Stream) error {
				// Call the generated gRPC handler.
				// Messages are written directly to the stream.
				return handler(srv, ss)
			},
		)
	}
}
