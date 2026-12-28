package weaver

import (
	"testing"

	weaverv1 "github.com/meepio-labs/weaver/weaver-sdk-go/gen/weaver/v1"
)

// TestServiceKeyRequiresGroup 验证 group 为必填字段：空 group 拒绝，且 group 参与相等判断与内部键隔离。
func TestServiceKeyRequiresGroup(t *testing.T) {
	missingGroup := &weaverv1.ServiceKey{Namespace: "ns", ServiceName: "orders"}
	defaultGroup := &weaverv1.ServiceKey{Namespace: "ns", Group: "default", ServiceName: "orders"}
	gray := &weaverv1.ServiceKey{Namespace: "ns", Group: "gray", ServiceName: "orders"}

	if err := validateServiceKey(missingGroup); err == nil {
		t.Fatalf("service key without group must be rejected")
	}
	if err := validateServiceKey(defaultGroup); err != nil {
		t.Fatalf("service key with default group must be accepted: %v", err)
	}
	if !sameServiceKey(defaultGroup, defaultGroup) {
		t.Fatalf("identical service keys must be equal")
	}
	if sameServiceKey(defaultGroup, gray) {
		t.Fatalf("different groups must not be treated as same service")
	}
	if serviceKeyID(gray) == serviceKeyID(defaultGroup) {
		t.Fatalf("different groups must have distinct internal key ids: %q", serviceKeyID(gray))
	}
	if err := validateServiceKey(gray); err != nil {
		t.Fatalf("service key with group must be accepted: %v", err)
	}
}
