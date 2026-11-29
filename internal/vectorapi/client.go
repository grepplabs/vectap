package vectorapi

import (
	"context"

	"github.com/grepplabs/vectap/internal/targets"
	vectorpb "github.com/grepplabs/vectap/internal/vectorapi/proto"
)

type TapRequest struct {
	OutputsOf   []string
	InputsOf    []string
	EventKinds  []string
	RawFormat   bool
	Interval    int
	Limit       int
	IncludeMeta bool
	Target      targets.Target
}

type ComponentsRequest struct{}

type TopologyRequest struct{}

type GetCapabilitiesResponse = vectorpb.GetCapabilitiesResponse

type Client interface {
	Tap(ctx context.Context, endpointURL string, req TapRequest) (<-chan TapEvent, <-chan error)
	Components(ctx context.Context, endpointURL string, req ComponentsRequest) ([]Component, error)
	Topology(ctx context.Context, endpointURL string, req TopologyRequest) ([]TopologyComponent, error)
	GetCapabilities(ctx context.Context, endpointURL string) (*GetCapabilitiesResponse, error)
}
