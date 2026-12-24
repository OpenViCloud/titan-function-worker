package cloudflare

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

const zone = "zone123"

type call struct {
	method, path, query, auth, body string
}

// fakeApi answers each "METHOD path" with a status and a body, and records every call.
func fakeApi(t *testing.T, answers map[string]struct {
	status int
	body   string
}) (*Client, *[]call) {
	t.Helper()
	calls := &[]call{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		*calls = append(*calls, call{r.Method, r.URL.Path, r.URL.RawQuery, r.Header.Get("Authorization"), string(body)})
		answer, found := answers[r.Method+" "+r.URL.Path]
		if !found {
			w.WriteHeader(http.StatusNotFound)
			w.Write([]byte(`{"success":false,"errors":[{"code":1436,"message":"not found"}]}`))
			return
		}
		w.WriteHeader(answer.status)
		w.Write([]byte(answer.body))
	}))
	t.Cleanup(server.Close)
	return New(server.URL, "secret-token", zone, server.Client()), calls
}

const listPath = "/zones/" + zone + "/custom_hostnames"

func TestFind_AsksForTheHostname_WithTheToken_AndKeepsOnlyTheExactName(t *testing.T) {
	client, calls := fakeApi(t, map[string]struct {
		status int
		body   string
	}{"GET " + listPath: {200, `{"success":true,"result":[
		{"id":"h0","hostname":"www.api.example.com","status":"active","ssl":{"status":"active"}},
		{"id":"h1","hostname":"api.example.com","status":"pending","ssl":{"status":"pending_validation"}}]}`}})

	found, err := client.Find(context.Background(), "api.example.com")

	if err != nil || found == nil || *found != (CustomHostname{Id: "h1", Hostname: "api.example.com", Status: "pending", SslStatus: "pending_validation"}) {
		t.Fatalf("found = %+v, %v", found, err)
	}
	if (*calls)[0].query != "hostname=api.example.com" || (*calls)[0].auth != "Bearer secret-token" {
		t.Errorf("call = %+v", (*calls)[0])
	}
}

func TestFind_NoneOfThatName_IsNil(t *testing.T) {
	client, _ := fakeApi(t, map[string]struct {
		status int
		body   string
	}{"GET " + listPath: {200, `{"success":true,"result":[]}`}})

	found, err := client.Find(context.Background(), "api.example.com")
	if err != nil || found != nil {
		t.Errorf("found = %+v, %v", found, err)
	}
}

func TestCreate_AsksForADvCertificateCheckedOverHttp(t *testing.T) {
	client, calls := fakeApi(t, map[string]struct {
		status int
		body   string
	}{"POST " + listPath: {201, `{"success":true,"result":{"id":"h1","hostname":"api.example.com","status":"pending","ssl":{"status":"initializing"}}}`}})

	created, err := client.Create(context.Background(), "api.example.com")

	if err != nil || created != (CustomHostname{Id: "h1", Hostname: "api.example.com", Status: "pending", SslStatus: "initializing"}) {
		t.Fatalf("created = %+v, %v", created, err)
	}
	var sent map[string]any
	if err := json.Unmarshal([]byte((*calls)[0].body), &sent); err != nil {
		t.Fatal(err)
	}
	ssl := sent["ssl"].(map[string]any)
	if sent["hostname"] != "api.example.com" || ssl["method"] != "http" || ssl["type"] != "dv" {
		t.Errorf("sent = %v", sent)
	}
}

func TestDelete_ById_AndOneAlreadyGoneIsNoError(t *testing.T) {
	client, calls := fakeApi(t, map[string]struct {
		status int
		body   string
	}{"DELETE " + listPath + "/h1": {200, `{"success":true,"result":{"id":"h1"}}`}})

	if err := client.Delete(context.Background(), "h1"); err != nil {
		t.Fatal(err)
	}
	if err := client.Delete(context.Background(), "h2"); err != nil {
		t.Errorf("a hostname already gone: %v", err)
	}
	if len(*calls) != 2 || (*calls)[0].path != listPath+"/h1" {
		t.Errorf("calls = %+v", *calls)
	}
}

func TestAnError_SaysTheStatus_NotTheToken_AndIsPermanentOnlyFor4xxOtherThan409And429(t *testing.T) {
	for status, permanent := range map[int]bool{400: true, 403: true, 409: false, 429: false, 500: false, 503: false} {
		client, _ := fakeApi(t, map[string]struct {
			status int
			body   string
		}{"GET " + listPath: {status, `{"success":false,"errors":[{"code":10000,"message":"Authentication error"}]}`}})

		_, err := client.Find(context.Background(), "api.example.com")

		var httpErr *HTTPError
		if !errors.As(err, &httpErr) || httpErr.StatusCode != status || httpErr.Permanent() != permanent {
			t.Errorf("%d: err = %v", status, err)
		}
		if strings.Contains(err.Error(), "secret-token") || !strings.Contains(err.Error(), "10000") {
			t.Errorf("%d: message = %q", status, err.Error())
		}
	}
}

func TestA2xxThatSaysNoSuccess_IsAnError(t *testing.T) {
	client, _ := fakeApi(t, map[string]struct {
		status int
		body   string
	}{"GET " + listPath: {200, `{"success":false,"errors":[{"code":1000,"message":"odd"}],"result":null}`}})

	if _, err := client.Find(context.Background(), "api.example.com"); err == nil {
		t.Error("no error")
	}
}
