package gateway

import (
	"crypto/rand"
	"encoding/hex"
)

// newSessionID 生成一个随机 session id（16 字节 -> 32 位十六进制），不追求
// 严格 UUID 格式，够用且零额外依赖。
func newSessionID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		// crypto/rand 失败极其罕见（内核熵源问题），没有合理的降级路径，
		// 直接 panic 比返回一个可预测/空 ID 更安全。
		panic("gateway: crypto/rand failed: " + err.Error())
	}
	return hex.EncodeToString(b)
}
