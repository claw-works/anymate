package gateway

import (
	"encoding/json"
	"io"
)

// decodeJSON 解码一次性 JSON 响应体，测试专用的小工具，避免每处手写
// json.NewDecoder(...).Decode(...) 的样板代码。
func decodeJSON(r io.Reader, v any) error {
	return json.NewDecoder(r).Decode(v)
}

// wsToHTTP 把 srv.URL（httptest.Server 给出的 http://... 地址）原样返回：
// 测试里对 /stream 的 404 分支走的是普通 HTTP GET（未升级前直接被
// handleStream 的 session 查找短路），不需要 ws scheme，函数保留只是让
// 调用处的意图（“这是访问 stream 路径，不是走 WS dial”）在读测试时更清楚。
func wsToHTTP(httpURL string) string {
	return httpURL
}
