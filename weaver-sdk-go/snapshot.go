package weaver

import (
	"fmt"

	weaverv1 "github.com/meepio-labs/weaver/weaver-sdk-go/gen/weaver/v1"
)

// Snapshot 是一份完整的客户端服务视图快照。
//
// 版本二元组 (APRev, CPRev) 只在同一接入节点、同一条客户端连接内有效；
// 重连或切换节点后必须丢弃旧版本并以新连接首帧快照重新建立基线。
type Snapshot struct {
	// View 服务端下发的完整客户端视图（proto 消息，构造后不应被调用方修改）。
	View *weaverv1.ServiceView
	// APRev AP 侧服务视图版本。
	APRev uint64
	// CPRev CP 侧服务视图版本（Raft appliedIndex）。
	CPRev uint64
	// ViewDigest 服务端计算的视图摘要，用于排障与日志关联。
	ViewDigest string
}

// ServiceKey 返回快照所属服务键。
func (s *Snapshot) ServiceKey() *weaverv1.ServiceKey {
	if s == nil || s.View == nil {
		return nil
	}
	return s.View.GetServiceKey()
}

// Instances 返回快照内实例列表（只读）。
func (s *Snapshot) Instances() []*weaverv1.InstanceView {
	if s == nil || s.View == nil {
		return nil
	}
	return s.View.GetInstances()
}

// Policy 返回服务策略投影（可能为 nil）。
func (s *Snapshot) Policy() *weaverv1.ServicePolicy {
	if s == nil || s.View == nil {
		return nil
	}
	return s.View.GetPolicy()
}

// compareVersion 按字典序比较 (apRev, cpRev)：先 apRev 再 cpRev。
// 返回值 <0 表示左版本旧于右版本，0 相等，>0 左版本更新。
// 与 Java SDK 的 ViewVersion.compareTo 保持同一语义，用于推送/快照去重与旧版本丢弃。
func compareVersion(ap1, cp1, ap2, cp2 uint64) int {
	if ap1 < ap2 {
		return -1
	}
	if ap1 > ap2 {
		return 1
	}
	if cp1 < cp2 {
		return -1
	}
	if cp1 > cp2 {
		return 1
	}
	return 0
}

// validateServiceKey 校验服务键三元组非空，避免发出无法被服务端解析的订阅/拉取请求。
func validateServiceKey(key *weaverv1.ServiceKey) error {
	if key == nil {
		return fmt.Errorf("weaver: service key is required")
	}
	if key.GetNamespace() == "" || key.GetGroup() == "" || key.GetServiceName() == "" {
		return fmt.Errorf("weaver: service key namespace/group/service_name must not be empty")
	}
	return nil
}

// sameServiceKey 比较两个服务键（namespace/group/serviceName 三字段完全相等）。
func sameServiceKey(a, b *weaverv1.ServiceKey) bool {
	if a == nil || b == nil {
		return false
	}
	return a.GetNamespace() == b.GetNamespace() &&
		a.GetGroup() == b.GetGroup() &&
		a.GetServiceName() == b.GetServiceName()
}

// serviceKeyID 返回进程内订阅表使用的稳定服务键标识（与 Java SdkKeys 编码语义一致：ns/group/service）。
func serviceKeyID(key *weaverv1.ServiceKey) string {
	if key == nil {
		return ""
	}
	return key.GetNamespace() + "/" + key.GetGroup() + "/" + key.GetServiceName()
}
