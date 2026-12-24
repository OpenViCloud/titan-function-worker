// Package cloudflare is the worker's port to the Cloudflare zone of the function domain: the custom hostnames of
// Cloudflare for SaaS, one for each customer's own hostname, whose traffic reaches the cluster through the zone's
// fallback origin (titan-ops features/ovc-function/design.md#function-custom-domain).
package cloudflare

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// ApiUrl is Cloudflare's API.
const ApiUrl = "https://api.cloudflare.com/client/v4"

// The longest part of an error answer kept in an error.
const maxErrorBody = 512

// CustomHostname is what the worker reads of a custom hostname: its id, its name, its status ("active" once Cloudflare
// sees the customer's CNAME) and its certificate's status ("active" once issued).
type CustomHostname struct {
	Id        string
	Hostname  string
	Status    string
	SslStatus string
}

// Client calls the custom hostnames of one zone with an API token.
type Client struct {
	baseUrl string
	token   string
	zoneId  string
	http    *http.Client
}

func New(baseUrl, token, zoneId string, httpClient *http.Client) *Client {
	return &Client{baseUrl: strings.TrimRight(baseUrl, "/"), token: token, zoneId: zoneId, http: httpClient}
}

// HTTPError is an answer that is not a success. The path names the zone, never the token.
type HTTPError struct {
	Method     string
	Path       string
	StatusCode int
	Body       string
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("Cloudflare %s %s: %d %s", e.Method, e.Path, e.StatusCode, e.Body)
}

// Permanent: a 4xx says the same request will fail again, but a conflict and a rate limit may pass later.
func (e *HTTPError) Permanent() bool {
	return e.StatusCode >= 400 && e.StatusCode < 500 && e.StatusCode != http.StatusConflict && e.StatusCode != http.StatusTooManyRequests
}

type apiHostname struct {
	Id       string `json:"id"`
	Hostname string `json:"hostname"`
	Status   string `json:"status"`
	Ssl      struct {
		Status string `json:"status"`
	} `json:"ssl"`
}

func (h apiHostname) read() CustomHostname {
	return CustomHostname{Id: h.Id, Hostname: h.Hostname, Status: h.Status, SslStatus: h.Ssl.Status}
}

func (c *Client) hostnamesPath() string {
	return "/zones/" + url.PathEscape(c.zoneId) + "/custom_hostnames"
}

// Find reads the custom hostname named hostname; nil when the zone has none of that name.
func (c *Client) Find(ctx context.Context, hostname string) (*CustomHostname, error) {
	var found []apiHostname
	query := url.Values{"hostname": {hostname}}.Encode()
	if err := c.send(ctx, http.MethodGet, c.hostnamesPath(), query, nil, &found); err != nil {
		return nil, err
	}
	// The filter is Cloudflare's; only the exact name is this hostname.
	for _, h := range found {
		if h.Hostname == hostname {
			read := h.read()
			return &read, nil
		}
	}
	return nil, nil
}

// Create adds hostname to the zone with a DV certificate checked over HTTP (titan-ops
// features/ovc-function/design.md#function-custom-domain).
func (c *Client) Create(ctx context.Context, hostname string) (CustomHostname, error) {
	body := map[string]any{"hostname": hostname, "ssl": map[string]any{"method": "http", "type": "dv"}}
	var created apiHostname
	if err := c.send(ctx, http.MethodPost, c.hostnamesPath(), "", body, &created); err != nil {
		return CustomHostname{}, err
	}
	return created.read(), nil
}

// Delete removes the custom hostname id; one already gone is not an error.
func (c *Client) Delete(ctx context.Context, id string) error {
	err := c.send(ctx, http.MethodDelete, c.hostnamesPath()+"/"+url.PathEscape(id), "", nil, nil)
	var httpErr *HTTPError
	if errors.As(err, &httpErr) && httpErr.StatusCode == http.StatusNotFound {
		return nil
	}
	return err
}

// send calls the API and reads the envelope's result into result (unless nil). A 2xx whose envelope says no success
// is an error too.
func (c *Client) send(ctx context.Context, method, path, query string, payload any, result any) error {
	var body io.Reader
	if payload != nil {
		encoded, err := json.Marshal(payload)
		if err != nil {
			return err
		}
		body = bytes.NewReader(encoded)
	}
	target := c.baseUrl + path
	if query != "" {
		target += "?" + query
	}
	request, err := http.NewRequestWithContext(ctx, method, target, body)
	if err != nil {
		return err
	}
	request.Header.Set("Authorization", "Bearer "+c.token)
	if payload != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := c.http.Do(request)
	if err != nil {
		return fmt.Errorf("Cloudflare %s %s: %w", method, path, err)
	}
	defer response.Body.Close()
	answer, err := io.ReadAll(response.Body)
	if err != nil {
		return fmt.Errorf("Cloudflare %s %s: %w", method, path, err)
	}
	var envelope struct {
		Success bool            `json:"success"`
		Result  json.RawMessage `json:"result"`
	}
	decodeErr := json.Unmarshal(answer, &envelope)
	if response.StatusCode < 200 || response.StatusCode > 299 || decodeErr != nil || !envelope.Success {
		if len(answer) > maxErrorBody {
			answer = answer[:maxErrorBody]
		}
		return &HTTPError{Method: method, Path: path, StatusCode: response.StatusCode, Body: string(answer)}
	}
	if result == nil {
		return nil
	}
	return json.Unmarshal(envelope.Result, result)
}
