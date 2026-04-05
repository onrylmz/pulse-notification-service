// Package domain defines core types for the pulse notification service.
package domain

import (
	"fmt"
	"time"
)

// Priority represents the urgency level of a notification.
type Priority string

const (
	// PriorityHigh indicates urgent notifications processed first.
	PriorityHigh Priority = "high"
	// PriorityNormal indicates standard priority notifications.
	PriorityNormal Priority = "normal"
	// PriorityLow indicates non-urgent notifications processed last.
	PriorityLow Priority = "low"
)

// Valid returns true if the priority is a known value.
func (p Priority) Valid() bool {
	switch p {
	case PriorityHigh, PriorityNormal, PriorityLow:
		return true
	}
	return false
}

// Status represents the lifecycle state of a notification.
type Status string

const (
	// StatusPending indicates the notification has been created but not yet queued.
	StatusPending Status = "pending"
	// StatusQueued indicates the notification is in the processing queue.
	StatusQueued Status = "queued"
	// StatusSending indicates delivery is in progress.
	StatusSending Status = "sending"
	// StatusSent indicates successful delivery.
	StatusSent Status = "sent"
	// StatusFailed indicates delivery failed after all retries.
	StatusFailed Status = "failed"
	// StatusCancelled indicates the notification was cancelled before delivery.
	StatusCancelled Status = "cancelled"
)

// Channel represents a notification delivery channel.
type Channel string

const (
	// ChannelEmail represents email delivery.
	ChannelEmail Channel = "email"
	// ChannelSMS represents SMS delivery.
	ChannelSMS Channel = "sms"
	// ChannelPush represents push notification delivery.
	ChannelPush Channel = "push"
)

// Valid returns true if the channel is a known value.
func (c Channel) Valid() bool {
	switch c {
	case ChannelEmail, ChannelSMS, ChannelPush:
		return true
	}
	return false
}

// AllChannels returns all supported notification channels.
func AllChannels() []Channel {
	return []Channel{ChannelEmail, ChannelSMS, ChannelPush}
}

// Notification is the core domain entity for a delivery request.
type Notification struct {
	ID                string
	BatchID           string
	IdempotencyKey    string
	Recipient         string
	Channel           Channel
	Content           string
	Subject           string
	Priority          Priority
	Status            Status
	Attempts          int
	MaxRetries        int
	LastError         string
	ProviderMessageID string
	CreatedAt         time.Time
	UpdatedAt         time.Time
}

// CreateRequest represents a single notification creation request from the API.
type CreateRequest struct {
	IdempotencyKey string   `json:"idempotency_key,omitempty"`
	Recipient      string   `json:"recipient"`
	Channel        Channel  `json:"channel"`
	Content        string   `json:"content"`
	Subject        string   `json:"subject,omitempty"`
	Priority       Priority `json:"priority"`
	MaxRetries     int      `json:"max_retries,omitempty"`
}

const (
	maxSMSContent   = 160
	maxEmailContent = 102400 // 100KB
	maxPushContent  = 4096   // 4KB
	maxBatchSize    = 1000
)

// Validate checks that the create request has valid required fields and content limits.
func (r CreateRequest) Validate() error {
	if r.Recipient == "" {
		return fmt.Errorf("recipient is required")
	}
	if !r.Channel.Valid() {
		return fmt.Errorf("invalid channel: %q", r.Channel)
	}
	if r.Content == "" {
		return fmt.Errorf("content is required")
	}
	if !r.Priority.Valid() {
		return fmt.Errorf("invalid priority: %q", r.Priority)
	}
	if err := validateContentLength(r.Channel, r.Content); err != nil {
		return err
	}
	return nil
}

func validateContentLength(ch Channel, content string) error {
	n := len(content)
	switch ch {
	case ChannelSMS:
		if n > maxSMSContent {
			return fmt.Errorf("sms content exceeds %d characters", maxSMSContent)
		}
	case ChannelEmail:
		if n > maxEmailContent {
			return fmt.Errorf("email content exceeds %d bytes", maxEmailContent)
		}
	case ChannelPush:
		if n > maxPushContent {
			return fmt.Errorf("push content exceeds %d bytes", maxPushContent)
		}
	}
	return nil
}

// ValidateBatchSize checks that a batch does not exceed the maximum allowed size.
func ValidateBatchSize(n int) error {
	if n > maxBatchSize {
		return fmt.Errorf("batch size %d exceeds maximum of %d", n, maxBatchSize)
	}
	if n == 0 {
		return fmt.Errorf("batch must contain at least one notification")
	}
	return nil
}

// ListFilter holds query parameters for listing notifications.
type ListFilter struct {
	Status  Status
	Channel Channel
	From    time.Time
	To      time.Time
	Page    int
	PerPage int
}

// ProviderResponse is the parsed response from the webhook provider.
type ProviderResponse struct {
	MessageID string `json:"messageId"`
	Status    string `json:"status"`
	Timestamp string `json:"timestamp"`
}

// DeliveryResult captures the outcome of a single delivery attempt.
type DeliveryResult struct {
	Success           bool
	ProviderMessageID string
	Error             string
}
