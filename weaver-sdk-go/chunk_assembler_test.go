package weaver

import (
	"errors"
	"testing"
)

// TestChunkAssemblerOutOfOrderAndDuplicate 验证乱序分片重组、重复分片忽略与整体校验。
func TestChunkAssemblerOutOfOrderAndDuplicate(t *testing.T) {
	payload := []byte("hello-weaver-snapshot")
	checksum := sha256Hex(payload)
	a := newChunkAssembler(8)
	if got, err := a.addChunk("snap-1", 1, 3, checksum, payload[7:14]); err != nil || got != nil {
		t.Fatalf("chunk 1 unexpected: got=%v err=%v", got, err)
	}
	// 重复分片：直接忽略，不影响结果。
	if got, err := a.addChunk("snap-1", 1, 3, checksum, []byte("duplicate")); err != nil || got != nil {
		t.Fatalf("duplicate unexpected: got=%v err=%v", got, err)
	}
	if got, err := a.addChunk("snap-1", 0, 3, checksum, payload[:7]); err != nil || got != nil {
		t.Fatalf("chunk 0 unexpected: got=%v err=%v", got, err)
	}
	got, err := a.addChunk("snap-1", 2, 3, checksum, payload[14:])
	if err != nil {
		t.Fatalf("complete chunk failed: %v", err)
	}
	if string(got) != string(payload) {
		t.Fatalf("payload mismatch: %q", string(got))
	}
	if a.inProgress() {
		t.Fatalf("assembler should reset after completion")
	}
}

// TestChunkAssemblerChecksumMismatch 验证校验和错误返回 ErrSnapshotIntegrity 并清空状态。
func TestChunkAssemblerChecksumMismatch(t *testing.T) {
	a := newChunkAssembler(4)
	_, err := a.addChunk("snap-bad", 0, 1, "deadbeef", []byte("payload"))
	if !errors.Is(err, ErrSnapshotIntegrity) {
		t.Fatalf("expected ErrSnapshotIntegrity, got %v", err)
	}
	if a.inProgress() {
		t.Fatalf("assembler should reset after checksum failure")
	}
}

// TestChunkAssemblerMetadataValidation 验证非法元数据与同轮不一致的防护。
func TestChunkAssemblerMetadataValidation(t *testing.T) {
	checksum := sha256Hex([]byte("x"))
	cases := []struct {
		name       string
		snapshotID string
		index      uint32
		count      uint32
		checksum   string
		payload    []byte
	}{
		{"empty id", "", 0, 1, checksum, []byte("x")},
		{"zero count", "s", 0, 0, checksum, []byte("x")},
		{"too many chunks", "s", 0, 9, checksum, []byte("x")},
		{"index out of range", "s", 1, 1, checksum, []byte("x")},
		{"empty checksum", "s", 0, 1, "", []byte("x")},
		{"nil payload", "s", 0, 1, checksum, nil},
	}
	for _, tc := range cases {
		a := newChunkAssembler(8)
		if _, err := a.addChunk(tc.snapshotID, tc.index, tc.count, tc.checksum, tc.payload); !errors.Is(err, ErrSnapshotIntegrity) {
			t.Fatalf("%s: expected integrity error, got %v", tc.name, err)
		}
	}
	// 同一 snapshotId 下 chunkCount 或 checksum 不一致必须拒绝。
	a := newChunkAssembler(8)
	if _, err := a.addChunk("same", 0, 2, checksum, []byte("x")); err != nil {
		t.Fatalf("first chunk failed: %v", err)
	}
	if _, err := a.addChunk("same", 1, 3, checksum, []byte("y")); !errors.Is(err, ErrSnapshotIntegrity) {
		t.Fatalf("expected inconsistent metadata error, got %v", err)
	}
}

// TestChunkAssemblerNewSnapshotDiscardsOldRound 验证 snapshotId 变化时丢弃上一轮未完成分片。
func TestChunkAssemblerNewSnapshotDiscardsOldRound(t *testing.T) {
	a := newChunkAssembler(4)
	oldChecksum := sha256Hex([]byte("old"))
	if _, err := a.addChunk("old", 0, 2, oldChecksum, []byte("o")); err != nil {
		t.Fatalf("old chunk failed: %v", err)
	}
	newPayload := []byte("new")
	if got, err := a.addChunk("new", 0, 1, sha256Hex(newPayload), newPayload); err != nil || string(got) != "new" {
		t.Fatalf("new snapshot failed: got=%q err=%v", got, err)
	}
}

// TestCompareVersion 验证 (apRev, cpRev) 字典序比较。
func TestCompareVersion(t *testing.T) {
	if compareVersion(1, 2, 1, 3) >= 0 {
		t.Fatalf("expected (1,2) < (1,3)")
	}
	if compareVersion(2, 0, 1, 9) <= 0 {
		t.Fatalf("expected (2,0) > (1,9)")
	}
	if compareVersion(1, 2, 1, 2) != 0 {
		t.Fatalf("expected equal")
	}
}
