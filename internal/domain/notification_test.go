package domain

import (
	"strings"
	"testing"
)

func TestCreateRequestValidate(t *testing.T) {
	tests := []struct {
		desc    string
		req     CreateRequest
		wantErr string
	}{
		{
			desc: "valid sms request",
			req: CreateRequest{
				Recipient: "+905551234567",
				Channel:   ChannelSMS,
				Content:   "Hello",
				Priority:  PriorityNormal,
			},
			wantErr: "",
		},
		{
			desc: "valid email request",
			req: CreateRequest{
				Recipient: "user@example.com",
				Channel:   ChannelEmail,
				Content:   "Welcome!",
				Priority:  PriorityHigh,
			},
			wantErr: "",
		},
		{
			desc: "missing recipient",
			req: CreateRequest{
				Channel:  ChannelSMS,
				Content:  "Hello",
				Priority: PriorityNormal,
			},
			wantErr: "recipient is required",
		},
		{
			desc: "invalid channel",
			req: CreateRequest{
				Recipient: "user@example.com",
				Channel:   "telegram",
				Content:   "Hello",
				Priority:  PriorityNormal,
			},
			wantErr: "invalid channel",
		},
		{
			desc: "missing content",
			req: CreateRequest{
				Recipient: "user@example.com",
				Channel:   ChannelEmail,
				Priority:  PriorityNormal,
			},
			wantErr: "content is required",
		},
		{
			desc: "invalid priority",
			req: CreateRequest{
				Recipient: "user@example.com",
				Channel:   ChannelEmail,
				Content:   "Hello",
				Priority:  "urgent",
			},
			wantErr: "invalid priority",
		},
		{
			desc: "sms content too long",
			req: CreateRequest{
				Recipient: "+905551234567",
				Channel:   ChannelSMS,
				Content:   strings.Repeat("a", 161),
				Priority:  PriorityNormal,
			},
			wantErr: "sms content exceeds",
		},
		{
			desc: "push content too long",
			req: CreateRequest{
				Recipient: "device-token",
				Channel:   ChannelPush,
				Content:   strings.Repeat("a", 4097),
				Priority:  PriorityLow,
			},
			wantErr: "push content exceeds",
		},
	}

	for _, tc := range tests {
		t.Run(tc.desc, func(t *testing.T) {
			err := tc.req.Validate()
			if tc.wantErr == "" {
				if err != nil {
					t.Errorf("%s: got: %v, want: nil", tc.desc, err)
				}
				return
			}
			if err == nil {
				t.Errorf("%s: got: nil, want: error containing %q", tc.desc, tc.wantErr)
				return
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("%s: got: %v, want: error containing %q", tc.desc, err, tc.wantErr)
			}
		})
	}
}

func TestValidateBatchSize(t *testing.T) {
	tests := []struct {
		desc    string
		size    int
		wantErr bool
	}{
		{desc: "valid single", size: 1, wantErr: false},
		{desc: "valid max", size: 1000, wantErr: false},
		{desc: "empty batch", size: 0, wantErr: true},
		{desc: "over max", size: 1001, wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.desc, func(t *testing.T) {
			err := ValidateBatchSize(tc.size)
			if (err != nil) != tc.wantErr {
				t.Errorf("%s: got: %v, want error: %v", tc.desc, err, tc.wantErr)
			}
		})
	}
}
