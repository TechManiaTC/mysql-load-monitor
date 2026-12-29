package workload

import "context"

type DataSpec struct {
	Database string
	Table    string
	Rows     int
}

type Backend interface {
	Prepare(ctx context.Context, spec DataSpec) error
	Open(ctx context.Context) (Connection, error)
	Cleanup(ctx context.Context) error
	Close() error
}

type TemplateDigestResolver interface {
	ResolveTemplateDigests(
		ctx context.Context,
		templateIDs []TemplateID,
	) (map[TemplateID]string, error)
}

type Connection interface {
	ID(ctx context.Context) (int64, error)
	Run(ctx context.Context, operation Operation) error
	Close() error
}
