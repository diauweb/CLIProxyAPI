package executor

import (
	"net/http"
	"strings"

	"github.com/tidwall/gjson"
)

const (
	// ContinuationIntentMetadataKey stores the parsed continuation intent in Options.Metadata.
	ContinuationIntentMetadataKey = "continuation_intent"
	// ContinuationKeyMetadataKey stores the explicit chain key in Options.Metadata.
	ContinuationKeyMetadataKey = "continuation_key"
	// SessionRoutingKeyMetadataKey stores the routing-sticky session key in Options.Metadata.
	SessionRoutingKeyMetadataKey = "session_routing_key"
	// ClientSessionIDMetadataKey stores an explicit client-provided session identifier.
	ClientSessionIDMetadataKey = "client_session_id"
)

// ContinuationIntent classifies how a Responses request should be interpreted.
type ContinuationIntent string

const (
	ContinuationIntentNewChain      ContinuationIntent = "new_chain"
	ContinuationIntentWarmup        ContinuationIntent = "warmup"
	ContinuationIntentContinueChain ContinuationIntent = "continue_chain"
)

// Continuation captures the explicit continuation and routing identifiers for a request.
type Continuation struct {
	Intent             ContinuationIntent
	ContinuationKey    string
	SessionRoutingKey  string
	ClientSessionID    string
	PreviousResponseID string
	ConversationID     string
}

// ParseContinuation extracts the explicit continuation semantics from request headers and payload.
func ParseContinuation(headers http.Header, payload []byte) Continuation {
	var parsed Continuation

	if headers != nil {
		parsed.ClientSessionID = strings.TrimSpace(headers.Get("X-Session-ID"))
	}
	if len(payload) == 0 {
		parsed.Intent = ContinuationIntentNewChain
		if parsed.ClientSessionID != "" {
			parsed.ContinuationKey = "header:" + parsed.ClientSessionID
			parsed.SessionRoutingKey = "header:" + parsed.ClientSessionID
		}
		return parsed
	}

	parsed.PreviousResponseID = strings.TrimSpace(gjson.GetBytes(payload, "previous_response_id").String())
	parsed.ConversationID = strings.TrimSpace(gjson.GetBytes(payload, "conversation_id").String())

	switch {
	case parsed.PreviousResponseID != "":
		parsed.Intent = ContinuationIntentContinueChain
	case gjson.GetBytes(payload, "generate").Exists() && !gjson.GetBytes(payload, "generate").Bool():
		parsed.Intent = ContinuationIntentWarmup
	default:
		parsed.Intent = ContinuationIntentNewChain
	}

	switch {
	case parsed.PreviousResponseID != "":
		parsed.ContinuationKey = "resp:" + parsed.PreviousResponseID
	case parsed.ConversationID != "":
		parsed.ContinuationKey = "conv:" + parsed.ConversationID
	case parsed.ClientSessionID != "":
		parsed.ContinuationKey = "header:" + parsed.ClientSessionID
	}

	switch {
	case parsed.ClientSessionID != "":
		parsed.SessionRoutingKey = "header:" + parsed.ClientSessionID
	case parsed.PreviousResponseID != "":
		parsed.SessionRoutingKey = "resp:" + parsed.PreviousResponseID
	case parsed.ConversationID != "":
		parsed.SessionRoutingKey = "conv:" + parsed.ConversationID
	}

	return parsed
}

// InjectContinuationMetadata adds parsed continuation fields to execution metadata.
func InjectContinuationMetadata(meta map[string]any, headers http.Header, payload []byte) map[string]any {
	parsed := ParseContinuation(headers, payload)
	if meta == nil {
		meta = make(map[string]any)
	}
	meta[ContinuationIntentMetadataKey] = string(parsed.Intent)
	if parsed.ContinuationKey != "" {
		meta[ContinuationKeyMetadataKey] = parsed.ContinuationKey
	}
	if parsed.SessionRoutingKey != "" {
		meta[SessionRoutingKeyMetadataKey] = parsed.SessionRoutingKey
	}
	if parsed.ClientSessionID != "" {
		meta[ClientSessionIDMetadataKey] = parsed.ClientSessionID
	}
	return meta
}
