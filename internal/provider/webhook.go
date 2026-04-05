// Package provider implements notification delivery via external webhook.
package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"

	"github.com/onrylmz/pulse-notification-service/internal/domain"
)

// Client sends notifications to an external webhook endpoint.
type Client struct {
	httpClient *http.Client
	baseURL    string
}

// NewClient creates a new webhook provider client.
func NewClient(baseURL string) *Client {
	return &Client{
		httpClient: &http.Client{},
		baseURL:    baseURL,
	}
}

type webhookRequest struct {
	To      string `json:"to"`
	Channel string `json:"channel"`
	Content string `json:"content"`
}

// Send delivers a notification to the webhook endpoint.
func (c *Client) Send(ctx context.Context, n *domain.Notification) (domain.DeliveryResult, error) {
	body, err := json.Marshal(webhookRequest{
		To:      n.Recipient,
		Channel: string(n.Channel),
		Content: n.Content,
	})
	if err != nil {
		return domain.DeliveryResult{}, fmt.Errorf("marshalling request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL, bytes.NewReader(body))
	if err != nil {
		return domain.DeliveryResult{}, fmt.Errorf("creating request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return domain.DeliveryResult{Error: err.Error()}, fmt.Errorf("sending request: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return domain.DeliveryResult{Error: "failed to read response"}, fmt.Errorf("reading response: %w", err)
	}

	if resp.StatusCode != http.StatusAccepted {
		errMsg := fmt.Sprintf("provider returned status %d", resp.StatusCode)
		return domain.DeliveryResult{Error: errMsg}, fmt.Errorf("%s: %s", errMsg, string(respBody))
	}

	var pr domain.ProviderResponse
	if err := json.Unmarshal(respBody, &pr); err != nil {
		return domain.DeliveryResult{Error: "invalid provider response"}, fmt.Errorf("unmarshalling response: %w", err)
	}

	return domain.DeliveryResult{
		Success:           true,
		ProviderMessageID: pr.MessageID,
	}, nil
}
