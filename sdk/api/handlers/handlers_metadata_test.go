package handlers

import (
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	coreexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"golang.org/x/net/context"
)

func TestRequestExecutionMetadataIncludesExecutionSessionWithoutIdempotencyKey(t *testing.T) {
	ctx := WithExecutionSessionID(context.Background(), "session-1")

	meta := requestExecutionMetadata(ctx)
	if got := meta[coreexecutor.ExecutionSessionMetadataKey]; got != "session-1" {
		t.Fatalf("ExecutionSessionMetadataKey = %v, want %q", got, "session-1")
	}
	if _, ok := meta[idempotencyKeyMetadataKey]; ok {
		t.Fatalf("unexpected idempotency key in metadata: %v", meta[idempotencyKeyMetadataKey])
	}
}

func TestEnrichExecutionMetadataWithRequestAddsContinuationKeys(t *testing.T) {
	gin.SetMode(gin.TestMode)

	ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
	req := httptest.NewRequest("POST", "/v1/responses", nil)
	req.Header.Set("X-Session-ID", "sess-1")
	ctx.Request = req

	meta := enrichExecutionMetadataWithRequest(context.WithValue(context.Background(), "gin", ctx), []byte(`{"previous_response_id":"resp-1"}`), nil)

	if got := meta[coreexecutor.ContinuationIntentMetadataKey]; got != string(coreexecutor.ContinuationIntentContinueChain) {
		t.Fatalf("ContinuationIntentMetadataKey = %v, want %q", got, string(coreexecutor.ContinuationIntentContinueChain))
	}
	if got := meta[coreexecutor.ContinuationKeyMetadataKey]; got != "resp:resp-1" {
		t.Fatalf("ContinuationKeyMetadataKey = %v, want %q", got, "resp:resp-1")
	}
	if got := meta[coreexecutor.SessionRoutingKeyMetadataKey]; got != "header:sess-1" {
		t.Fatalf("SessionRoutingKeyMetadataKey = %v, want %q", got, "header:sess-1")
	}
}
