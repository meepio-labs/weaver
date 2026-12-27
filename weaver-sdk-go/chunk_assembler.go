package weaver

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
)

// chunkAssembler 负责把服务端切分的快照分片重组为完整 payload，并校验整体 SHA-256。
//
// 状态机规则与 Java SDK ChunkAssembler 对齐：
//   - 首次收到分片或 snapshotId 变化时开启新一轮重组，旧轮次未完成分片被丢弃；
//   - 同轮内 chunkCount 与 checksum 必须一致；
//   - 重复到达的同一 chunkIndex 忽略（保留先到分片）；
//   - 分片数受 maxChunks 上限保护；
//   - 集齐后按索引拼接并校验 SHA-256 十六进制，失败时清空状态并返回 ErrSnapshotIntegrity。
//
// 非并发安全：仅供单个订阅流或单次快照拉取独占使用。
type chunkAssembler struct {
	// maxChunks 单次快照允许的最大分片数。
	maxChunks int
	// snapshotID 当前重组轮次标识；空串表示没有进行中的重组。
	snapshotID string
	// chunkCount 当前轮次总分片数。
	chunkCount int
	// checksum 当前轮次整体校验和（SHA-256 十六进制）。
	checksum string
	// chunks 分片内容数组，长度等于 chunkCount。
	chunks [][]byte
	// received 分片是否已收到的标记数组。
	received []bool
	// receivedCount 已收到的去重分片数。
	receivedCount int
	// totalBytes 已累计字节数。
	totalBytes int64
}

// newChunkAssembler 构造分片重组器，maxChunks 必须为正数。
func newChunkAssembler(maxChunks int) *chunkAssembler {
	return &chunkAssembler{maxChunks: maxChunks}
}

// addChunk 接收一个分片：未集齐返回 (nil, nil)；集齐并校验通过返回完整 payload。
// 元数据非法、同轮不一致或校验失败时清空状态并返回 ErrSnapshotIntegrity 包装错误。
func (a *chunkAssembler) addChunk(snapshotID string, chunkIndex, chunkCount uint32, checksum string, payload []byte) ([]byte, error) {
	// 1. 基础元数据校验：非法分片无法参与重组。
	if snapshotID == "" {
		a.reset()
		return nil, fmt.Errorf("%w: snapshot id is required", ErrSnapshotIntegrity)
	}
	if chunkCount == 0 || int(chunkCount) > a.maxChunks {
		a.reset()
		return nil, fmt.Errorf("%w: invalid chunk count %d (max %d)", ErrSnapshotIntegrity, chunkCount, a.maxChunks)
	}
	if chunkIndex >= chunkCount {
		a.reset()
		return nil, fmt.Errorf("%w: chunk index %d out of range [0,%d)", ErrSnapshotIntegrity, chunkIndex, chunkCount)
	}
	if checksum == "" {
		a.reset()
		return nil, fmt.Errorf("%w: checksum is required", ErrSnapshotIntegrity)
	}
	if payload == nil {
		a.reset()
		return nil, fmt.Errorf("%w: chunk payload is required", ErrSnapshotIntegrity)
	}

	// 2. 轮次切换：首次分片或 snapshotId 变化时开启新一轮。
	if a.snapshotID == "" || a.snapshotID != snapshotID {
		a.reset()
		a.snapshotID = snapshotID
		a.chunkCount = int(chunkCount)
		a.checksum = checksum
		a.chunks = make([][]byte, int(chunkCount))
		a.received = make([]bool, int(chunkCount))
	} else if a.chunkCount != int(chunkCount) || a.checksum != checksum {
		// 同 snapshotId 元数据不一致：无法可靠重组，按完整性错误处理。
		a.reset()
		return nil, fmt.Errorf("%w: inconsistent chunk metadata for snapshot %s", ErrSnapshotIntegrity, snapshotID)
	}

	// 3. 重复分片：保留先到内容，不重复累计字节。
	if a.received[chunkIndex] {
		return nil, nil
	}
	a.chunks[chunkIndex] = payload
	a.received[chunkIndex] = true
	a.receivedCount++
	a.totalBytes += int64(len(payload))

	// 4. 尚未集齐：继续等待后续分片。
	if a.receivedCount < a.chunkCount {
		return nil, nil
	}

	// 5. 集齐：按索引拼接并校验整体 SHA-256；无论成功失败都先清空状态。
	assembled := make([]byte, 0, int(a.totalBytes))
	for i := 0; i < a.chunkCount; i++ {
		assembled = append(assembled, a.chunks[i]...)
	}
	expected := a.checksum
	a.reset()
	actual := sha256Hex(assembled)
	if expected != actual {
		return nil, fmt.Errorf("%w: checksum mismatch: expected %s, actual %s", ErrSnapshotIntegrity, expected, actual)
	}
	return assembled, nil
}

// reset 清空当前重组状态并释放分片引用。
func (a *chunkAssembler) reset() {
	a.snapshotID = ""
	a.chunkCount = 0
	a.checksum = ""
	a.chunks = nil
	a.received = nil
	a.receivedCount = 0
	a.totalBytes = 0
}

// inProgress 返回是否存在尚未完成的重组轮次。
func (a *chunkAssembler) inProgress() bool {
	return a.snapshotID != ""
}

// sha256Hex 计算字节数组的 SHA-256 小写十六进制字符串（与服务端 StableSerializer.sha256Hex 对齐）。
func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
