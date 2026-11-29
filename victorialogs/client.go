// Package victorialogs is the worker's port to the function cluster's log store, VictoriaLogs: it writes the lines a
// function's own output cannot carry, such as a run stopped at its timeout, beside the lines Vector ships from the
// pods (titan-ops features/ovc-function/design.md#function-logs).
package victorialogs

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// StreamTitan names a line Titan writes, beside a pod's stdout and stderr.
const StreamTitan = "titan"

// The fields of a line in the store, the same as Vector writes: a function's lines are one stream, by tenant and
// function, so the control plane reads them with a stream filter.
const (
	FieldTenantId   = "titan_tenant_id"
	FieldFunctionId = "titan_function_id"
	FieldVersionId  = "titan_version_id"
	FieldStream     = "stream"
)

// Line is one line of a function's log.
type Line struct {
	Time       time.Time
	TenantId   string
	FunctionId string
	VersionId  string
	Stream     string
	Message    string
}

// Client writes to one VictoriaLogs with Basic Auth.
type Client struct {
	baseUrl  string
	username string
	password string
	http     *http.Client
}

func New(baseUrl, username, password string, httpClient *http.Client) *Client {
	return &Client{baseUrl: strings.TrimRight(baseUrl, "/"), username: username, password: password, http: httpClient}
}

// Write sends lines in one request, one JSON object per line.
func (c *Client) Write(ctx context.Context, lines []Line) error {
	if len(lines) == 0 {
		return nil
	}
	var body bytes.Buffer
	encoder := json.NewEncoder(&body)
	encoder.SetEscapeHTML(false)
	for _, line := range lines {
		if err := encoder.Encode(map[string]string{
			"_time": line.Time.UTC().Format(time.RFC3339Nano), "_msg": line.Message, FieldStream: line.Stream,
			FieldTenantId: line.TenantId, FieldFunctionId: line.FunctionId, FieldVersionId: line.VersionId,
		}); err != nil {
			return err
		}
	}
	query := url.Values{"_stream_fields": {FieldTenantId + "," + FieldFunctionId}, "_time_field": {"_time"}, "_msg_field": {"_msg"}}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseUrl+"/insert/jsonline?"+query.Encode(), &body)
	if err != nil {
		return err
	}
	request.SetBasicAuth(c.username, c.password)
	request.Header.Set("Content-Type", "application/stream+json")
	response, err := c.http.Do(request)
	if err != nil {
		return fmt.Errorf("POST /insert/jsonline: %w", err)
	}
	defer response.Body.Close()
	_, _ = io.Copy(io.Discard, response.Body)
	if response.StatusCode < 200 || response.StatusCode > 299 {
		return fmt.Errorf("POST /insert/jsonline: HTTP %d", response.StatusCode)
	}
	return nil
}
