package provider

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/onrylmz/pulse-notification-service/internal/domain"

	"github.com/google/go-cmp/cmp"
)

func TestClientSend(t *testing.T) {
	tests := []struct {
		desc            string
		serverStatus    int
		serverBody      string
		notification    *domain.Notification
		wantSuccess     bool
		wantErr         bool
		wantProviderID  string
		wantRequestBody webhookRequest
	}{
		{
			desc:         "successful delivery returns result",
			serverStatus: http.StatusAccepted,
			serverBody:   `{"messageId":"msg-123","status":"accepted","timestamp":"2026-04-04T12:00:00Z"}`,
			notification: &domain.Notification{
				ID: "n-1", Recipient: "+905551234567",
				Channel: domain.ChannelSMS, Content: "Hello",
			},
			wantSuccess:    true,
			wantProviderID: "msg-123",
			wantRequestBody: webhookRequest{
				To: "+905551234567", Channel: "sms", Content: "Hello",
			},
		},
		{
			desc:         "non-202 response returns error",
			serverStatus: http.StatusInternalServerError,
			serverBody:   `{"error":"server error"}`,
			notification: &domain.Notification{
				ID: "n-2", Recipient: "user@example.com",
				Channel: domain.ChannelEmail, Content: "Test",
			},
			wantSuccess: false,
			wantErr:     true,
			wantRequestBody: webhookRequest{
				To: "user@example.com", Channel: "email", Content: "Test",
			},
		},
		{
			desc:         "400 response returns error",
			serverStatus: http.StatusBadRequest,
			serverBody:   `{"error":"bad request"}`,
			notification: &domain.Notification{
				ID: "n-3", Recipient: "device-token",
				Channel: domain.ChannelPush, Content: "Push it",
			},
			wantSuccess: false,
			wantErr:     true,
			wantRequestBody: webhookRequest{
				To: "device-token", Channel: "push", Content: "Push it",
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.desc, func(t *testing.T) {
			var gotBody webhookRequest
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost {
					t.Errorf("method: got: %s, want: POST", r.Method)
				}
				if ct := r.Header.Get("Content-Type"); ct != "application/json" {
					t.Errorf("content-type: got: %s, want: application/json", ct)
				}

				body, err := io.ReadAll(r.Body)
				if err != nil {
					t.Fatalf("reading request body: %v", err)
				}
				if err := json.Unmarshal(body, &gotBody); err != nil {
					t.Fatalf("unmarshalling request: %v", err)
				}

				w.WriteHeader(tc.serverStatus)
				w.Write([]byte(tc.serverBody))
			}))
			defer srv.Close()

			c := NewClient(srv.URL)
			result, err := c.Send(context.Background(), tc.notification)

			if tc.wantErr && err == nil {
				t.Error("expected error, got nil")
			}
			if !tc.wantErr && err != nil {
				t.Errorf("unexpected error: %v", err)
			}
			if result.Success != tc.wantSuccess {
				t.Errorf("result.Success: got: %v, want: %v", result.Success, tc.wantSuccess)
			}
			if tc.wantProviderID != "" && result.ProviderMessageID != tc.wantProviderID {
				t.Errorf("provider message id: got: %s, want: %s", result.ProviderMessageID, tc.wantProviderID)
			}
			if diff := cmp.Diff(tc.wantRequestBody, gotBody); diff != "" {
				t.Errorf("request body mismatch: (-want, +got): %s", diff)
			}
		})
	}
}
