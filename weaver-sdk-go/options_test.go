package weaver

import (
	"testing"
	"time"
)

// TestDefaultOptionsNormalize 验证默认配置与空端点校验。
func TestDefaultOptionsNormalize(t *testing.T) {
	opts, err := DefaultOptions(" 127.0.0.1:9090 ", "127.0.0.1:9091").normalize()
	if err != nil {
		t.Fatalf("normalize failed: %v", err)
	}
	if len(opts.Endpoints) != 2 || opts.Endpoints[0] != "127.0.0.1:9090" {
		t.Fatalf("unexpected endpoints: %#v", opts.Endpoints)
	}
	if opts.ProtocolVersion != DefaultProtocolVersion {
		t.Fatalf("unexpected protocol version: %d", opts.ProtocolVersion)
	}
	if opts.RPCTimeout != DefaultRPCTimeout || opts.HeartbeatInterval != DefaultHeartbeatInterval {
		t.Fatalf("unexpected defaults: %#v", opts)
	}
	if len(opts.Capabilities) != 1 || opts.Capabilities[0].String() != "BATCH_HEARTBEAT" {
		t.Fatalf("unexpected capabilities: %#v", opts.Capabilities)
	}
}

// TestOptionsRejectInvalid 验证非法配置在构造客户端前 fail-fast。
func TestOptionsRejectInvalid(t *testing.T) {
	cases := []Options{
		{},
		{Endpoints: []string{"  "}},
		{Endpoints: []string{"127.0.0.1:9090"}, ReconnectInitialDelay: time.Second, ReconnectMaxDelay: time.Millisecond},
	}
	for i, tc := range cases {
		if _, err := tc.normalize(); err == nil {
			t.Fatalf("case %d expected error", i)
		}
	}
}

// TestOptionsZeroValuesFixup 验证零值超时/周期自动回填默认值。
func TestOptionsZeroValuesFixup(t *testing.T) {
	opts, err := Options{Endpoints: []string{"localhost:9090"}}.normalize()
	if err != nil {
		t.Fatalf("normalize failed: %v", err)
	}
	if opts.RPCTimeout <= 0 || opts.ReconnectInitialDelay <= 0 || opts.MaxSnapshotChunks <= 0 {
		t.Fatalf("defaults not applied: %#v", opts)
	}
}
