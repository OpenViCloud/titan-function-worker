package victorialogs

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type received struct {
	method, path, query, contentType, user, password, body string
	hasAuth                                                bool
}

func store(t *testing.T, status int) (*Client, *[]received) {
	t.Helper()
	seen := []received{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		user, password, has := r.BasicAuth()
		seen = append(seen, received{r.Method, r.URL.Path, r.URL.RawQuery, r.Header.Get("Content-Type"), user, password, string(raw), has})
		w.WriteHeader(status)
		io.WriteString(w, "store answer")
	}))
	t.Cleanup(server.Close)
	return New(server.URL+"/", "writer", "pa55word", server.Client()), &seen
}

func TestWrite_PostsOneJsonLinePerLine_WithBasicAuth_UnderTheFunctionsStream(t *testing.T) {
	client, seen := store(t, http.StatusOK)
	at := time.Date(2026, 11, 29, 2, 0, 31, 0, time.UTC)

	err := client.Write(context.Background(), []Line{
		{Time: at, TenantId: "ta", FunctionId: "fa", VersionId: "va", Stream: StreamTitan, Message: `a "quoted" stop`},
		{Time: at.Add(time.Second), TenantId: "ta", FunctionId: "fa", VersionId: "vb", Stream: StreamTitan, Message: "second"},
	})

	if err != nil {
		t.Fatal(err)
	}
	sent := (*seen)[0]
	if sent.method != http.MethodPost || sent.path != "/insert/jsonline" ||
		sent.query != "_msg_field=_msg&_stream_fields=titan_tenant_id%2Ctitan_function_id&_time_field=_time" ||
		sent.contentType != "application/stream+json" || !sent.hasAuth || sent.user != "writer" || sent.password != "pa55word" {
		t.Fatalf("request %+v", sent)
	}
	want := `{"_msg":"a \"quoted\" stop","_time":"2026-11-29T02:00:31Z","stream":"titan","titan_function_id":"fa","titan_tenant_id":"ta","titan_version_id":"va"}` + "\n" +
		`{"_msg":"second","_time":"2026-11-29T02:00:32Z","stream":"titan","titan_function_id":"fa","titan_tenant_id":"ta","titan_version_id":"vb"}` + "\n"
	if sent.body != want {
		t.Fatalf("body %s\nwant %s", sent.body, want)
	}
}

func TestWrite_AnAnswerOutside2xx_IsAnError_NamingTheStatus_NeverThePassword(t *testing.T) {
	client, _ := store(t, http.StatusUnauthorized)

	err := client.Write(context.Background(), []Line{{Time: time.Now(), Message: "x"}})

	if err == nil || !strings.Contains(err.Error(), "401") || strings.Contains(err.Error(), "pa55word") {
		t.Fatalf("err %v", err)
	}
}

func TestWrite_NoLine_SendsNothing(t *testing.T) {
	client, seen := store(t, http.StatusOK)

	if err := client.Write(context.Background(), nil); err != nil || len(*seen) != 0 {
		t.Fatalf("err %v, sent %v", err, *seen)
	}
}
