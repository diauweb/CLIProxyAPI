package executor

import (
	"net/http"
	"testing"
)

func TestParseContinuationWarmupUsesClientSessionForRouting(t *testing.T) {
	headers := http.Header{}
	headers.Set("X-Session-ID", "sess-1")

	parsed := ParseContinuation(headers, []byte(`{"type":"response.create","model":"gpt-5","generate":false,"input":[]}`))

	if parsed.Intent != ContinuationIntentWarmup {
		t.Fatalf("Intent = %s, want %s", parsed.Intent, ContinuationIntentWarmup)
	}
	if parsed.ClientSessionID != "sess-1" {
		t.Fatalf("ClientSessionID = %q, want %q", parsed.ClientSessionID, "sess-1")
	}
	if parsed.SessionRoutingKey != "header:sess-1" {
		t.Fatalf("SessionRoutingKey = %q, want %q", parsed.SessionRoutingKey, "header:sess-1")
	}
	if parsed.ContinuationKey != "header:sess-1" {
		t.Fatalf("ContinuationKey = %q, want %q", parsed.ContinuationKey, "header:sess-1")
	}
}

func TestParseContinuationContinueChainPrefersPreviousResponseID(t *testing.T) {
	parsed := ParseContinuation(nil, []byte(`{"type":"response.create","model":"gpt-5","conversation_id":"conv-1","previous_response_id":"resp-1","input":[]}`))

	if parsed.Intent != ContinuationIntentContinueChain {
		t.Fatalf("Intent = %s, want %s", parsed.Intent, ContinuationIntentContinueChain)
	}
	if parsed.ContinuationKey != "resp:resp-1" {
		t.Fatalf("ContinuationKey = %q, want %q", parsed.ContinuationKey, "resp:resp-1")
	}
	if parsed.SessionRoutingKey != "resp:resp-1" {
		t.Fatalf("SessionRoutingKey = %q, want %q", parsed.SessionRoutingKey, "resp:resp-1")
	}
}

func TestInjectContinuationMetadataStoresExplicitKeys(t *testing.T) {
	meta := InjectContinuationMetadata(nil, http.Header{"X-Session-ID": []string{"sess-1"}}, []byte(`{"type":"response.create","model":"gpt-5","previous_response_id":"resp-1","input":[]}`))

	if got := meta[ContinuationIntentMetadataKey]; got != string(ContinuationIntentContinueChain) {
		t.Fatalf("ContinuationIntentMetadataKey = %v, want %q", got, string(ContinuationIntentContinueChain))
	}
	if got := meta[ContinuationKeyMetadataKey]; got != "resp:resp-1" {
		t.Fatalf("ContinuationKeyMetadataKey = %v, want %q", got, "resp:resp-1")
	}
	if got := meta[SessionRoutingKeyMetadataKey]; got != "header:sess-1" {
		t.Fatalf("SessionRoutingKeyMetadataKey = %v, want %q", got, "header:sess-1")
	}
	if got := meta[ClientSessionIDMetadataKey]; got != "sess-1" {
		t.Fatalf("ClientSessionIDMetadataKey = %v, want %q", got, "sess-1")
	}
}
