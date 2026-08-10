package agentmate

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestNew_MissingConfig_ReturnsNil(t *testing.T) {
	cases := []struct {
		name    string
		baseURL string
		apiKey  string
	}{
		{"both empty", "", ""},
		{"missing key", "https://agentmate.example.com", ""},
		{"missing url", "", "ak_test"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if c := New(tc.baseURL, tc.apiKey); c != nil {
				t.Fatalf("New(%q, %q) = %v, want nil", tc.baseURL, tc.apiKey, c)
			}
		})
	}
}

func TestClient_NilReceiver_ReturnsError(t *testing.T) {
	var c *Client
	if _, err := c.PackContext(t.Context(), "task", "sess"); err == nil {
		t.Fatal("PackContext on nil client: want error, got nil")
	}
	if err := c.RecordSessionEvent(t.Context(), "sess", nil); err == nil {
		t.Fatal("RecordSessionEvent on nil client: want error, got nil")
	}
}

func TestPackContext_SendsAuthHeaderAndDecodesRendered(t *testing.T) {
	var gotPath, gotAPIKey string
	var gotBody map[string]any

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotAPIKey = r.Header.Get("x-api-key")
		_ = json.NewDecoder(r.Body).Decode(&gotBody)

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"rendered": "SKILL: ...\nMEMORY: ...",
		})
	}))
	defer srv.Close()

	c := New(srv.URL, "ak_test123")
	if c == nil {
		t.Fatal("New returned nil, want configured client")
	}

	rendered, err := c.PackContext(t.Context(), "help me debug", "sess-1")
	if err != nil {
		t.Fatalf("PackContext: %v", err)
	}

	if gotPath != "/api/context/pack" {
		t.Errorf("path = %q, want /api/context/pack", gotPath)
	}
	if gotAPIKey != "ak_test123" {
		t.Errorf("x-api-key header = %q, want ak_test123", gotAPIKey)
	}
	if gotBody["task"] != "help me debug" {
		t.Errorf("body.task = %v, want %q", gotBody["task"], "help me debug")
	}
	if gotBody["session_id"] != "sess-1" {
		t.Errorf("body.session_id = %v, want sess-1", gotBody["session_id"])
	}
	if gotBody["render"] != true {
		t.Errorf("body.render = %v, want true", gotBody["render"])
	}
	if rendered != "SKILL: ...\nMEMORY: ..." {
		t.Errorf("rendered = %q, unexpected", rendered)
	}
}

func TestPackContext_AppendsWarnings(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"rendered": "MEMORY: ...",
			"warnings": []string{"knowledge layer not configured"},
		})
	}))
	defer srv.Close()

	c := New(srv.URL, "ak_test123")
	rendered, err := c.PackContext(t.Context(), "task", "sess-1")
	if err != nil {
		t.Fatalf("PackContext: %v", err)
	}
	if !strings.Contains(rendered, "knowledge layer not configured") {
		t.Errorf("rendered = %q, want it to contain the warning", rendered)
	}
}

func TestPackContext_NonOKStatus_ReturnsError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"invalid api key"}`))
	}))
	defer srv.Close()

	c := New(srv.URL, "ak_bad")
	if _, err := c.PackContext(t.Context(), "task", "sess-1"); err == nil {
		t.Fatal("PackContext: want error on 401, got nil")
	}
}

func TestRecordSessionEvent_IdempotencyKeyDerivedFromContent(t *testing.T) {
	var keys []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		keys = append(keys, body["idempotency_key"].(string))
		w.WriteHeader(http.StatusCreated)
	}))
	defer srv.Close()

	c := New(srv.URL, "ak_test123")

	// 同一 sessionID + 同一 payload 重试两次：key 必须一致（agentmate 契约：
	// 重试复用同 key 才能被当作幂等重试而不是新事件）。
	payload := map[string]any{"final_content": "done"}
	if err := c.RecordSessionEvent(t.Context(), "sess-1", payload); err != nil {
		t.Fatalf("RecordSessionEvent (1st): %v", err)
	}
	if err := c.RecordSessionEvent(t.Context(), "sess-1", payload); err != nil {
		t.Fatalf("RecordSessionEvent (2nd): %v", err)
	}
	if keys[0] != keys[1] {
		t.Errorf("idempotency_key changed across identical retries: %q vs %q", keys[0], keys[1])
	}

	// 内容变了（final_content 不同）：key 必须跟着变，否则会被当成同一个
	// 事件的重试，新内容永远写不进去。
	if err := c.RecordSessionEvent(t.Context(), "sess-1", map[string]any{"final_content": "different"}); err != nil {
		t.Fatalf("RecordSessionEvent (different content): %v", err)
	}
	if keys[2] == keys[0] {
		t.Errorf("idempotency_key did not change when payload content changed")
	}
}

func TestRecordSessionEvent_SendsExpectedShape(t *testing.T) {
	var gotPath string
	var gotBody map[string]any

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		_ = json.NewDecoder(r.Body).Decode(&gotBody)
		w.WriteHeader(http.StatusCreated)
	}))
	defer srv.Close()

	c := New(srv.URL, "ak_test123")
	payload := map[string]any{"final_content": "done"}
	if err := c.RecordSessionEvent(t.Context(), "sess-1", payload); err != nil {
		t.Fatalf("RecordSessionEvent: %v", err)
	}

	if gotPath != "/api/memory/events" {
		t.Errorf("path = %q, want /api/memory/events", gotPath)
	}
	if gotBody["scope_type"] != "session" {
		t.Errorf("scope_type = %v, want session", gotBody["scope_type"])
	}
	if gotBody["scope_key"] != "sess-1" {
		t.Errorf("scope_key = %v, want sess-1", gotBody["scope_key"])
	}
	if gotBody["event_type"] != "outcome" {
		t.Errorf("event_type = %v, want outcome", gotBody["event_type"])
	}
	if gotBody["source_type"] != "anymate" {
		t.Errorf("source_type = %v, want anymate", gotBody["source_type"])
	}
	idk, _ := gotBody["idempotency_key"].(string)
	if idk == "" {
		t.Errorf("idempotency_key is empty, want a derived hash")
	}
	payloadOut, ok := gotBody["payload"].(map[string]any)
	if !ok || payloadOut["final_content"] != "done" {
		t.Errorf("payload = %v, want to round-trip final_content=done", gotBody["payload"])
	}
}
