package gqlrequest

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDecode(t *testing.T) {
	const query = "query Q { a }"
	inURL := "?" + url.Values{"query": {query}, "operationName": {"Q"}, "variables": {`{"n":1}`}}.Encode()
	form := url.Values{"query": {query}, "operationName": {"Q"}, "variables": {`{"n":1}`}}.Encode()
	const (
		body     = `{"query":"query Q { a }","operationName":"Q","variables":{"n":1}}`
		jsonType = "application/json"
	)
	full := func(method string, allowsMutation bool) Envelope {
		return Envelope{
			Query: query, OperationName: "Q", Variables: map[string]any{"n": 1.0}, VariablesRaw: []byte(`{"n":1}`),
			Method: method, AllowsMutation: allowsMutation, DocumentSizeBytes: len(query),
		}
	}
	short := func(method string, allowsMutation bool) Envelope {
		return Envelope{Query: "{a}", Method: method, AllowsMutation: allowsMutation, DocumentSizeBytes: 3}
	}
	text := Envelope{Query: query, Method: "POST", AllowsMutation: true, DocumentSizeBytes: len(query)}
	none := func(method string) Envelope { return Envelope{Method: method} }

	tests := []struct {
		name                           string
		method, url, contentType, body string
		want                           Envelope
	}{
		{"GET", "GET", inURL, "", "", full("GET", false)},
		{"HEAD", "HEAD", inURL, "", "", full("HEAD", false)},
		{"GET ignores a body", "GET", inURL, "text/plain", body, full("GET", false)},
		{"GET without a query", "GET", "", jsonType, body, none("GET")},
		{"POST with nothing", "POST", "", "", "", none("POST")},
		{"POST with nothing but a content type", "POST", "", "text/plain", "", none("POST")},
		{"POST with the query in its URL", "POST", inURL, "", "", full("POST", false)},
		{"JSON", "POST", "", "application/json; charset=utf-8", body, full("POST", true)},
		{"JSON in capitals", "POST", "", "Application/JSON", body, full("POST", true)},
		{"form", "POST", "", contentTypeForm, form, full("POST", false)},
		{"form in capitals", "POST", "", "Application/X-WWW-Form-Urlencoded", form, full("POST", false)},
		{"application/graphql", "POST", "", "application/graphql; charset=utf-8", query, text},
		{"application/graphql in capitals", "POST", "", "Application/GraphQL ; charset=utf-8", query, text},
		{"the URL's other parts aren't used with a query in the body", "POST", "?operationName=Q&operationName=R&variables=%5B", jsonType, `{"query":"{a}"}`, short("POST", true)},
		{"the body's other parts aren't used with a query in the URL", "POST", inURL, jsonType, `{"query":"","operationName":1,"variables":[],"variables":2}`, full("POST", false)},
		{"an empty query in the URL doesn't count", "POST", "?query=", jsonType, `{"query":"{a}"}`, short("POST", true)},
		{"empty parts in the URL", "GET", "?query=%7Ba%7D&operationName=&variables=", "", "", short("GET", false)},
		{"null in the URL", "GET", "?query=%7Ba%7D&variables=null", "", "", short("GET", false)},
		{"null parts", "POST", "", jsonType, `{"query":"{a}","operationName":null,"variables":null}`, short("POST", true)},
		{"other parts", "POST", "", jsonType, `{"query":"{a}","extensions":1,"id":1,"id":2}`, short("POST", true)},
		{"null query", "POST", "", jsonType, `{"query":null}`, Envelope{Method: "POST", AllowsMutation: true}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := decode(tt.method, tt.url, tt.contentType, strings.NewReader(tt.body))
			require.Nil(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func decode(method, query, contentType string, body io.Reader) (Envelope, *Error) {
	r := httptest.NewRequest(method, "/graphql"+query, body)
	if contentType != "" {
		r.Header.Set("Content-Type", contentType)
	}
	return Decode(httptest.NewRecorder(), r, DefaultMaxBodyBytes)
}

func TestDecodeRefuses(t *testing.T) {
	const (
		jsonType = "application/json"
		noType   = "the body must have one Content-Type: application/json, application/graphql or application/x-www-form-urlencoded"
		inURL    = "?query=%7Ba%7D"
	)
	for _, tt := range []struct {
		name                           string
		method, url, contentType, body string
		status                         int
		message                        string
	}{
		{"PUT", "PUT", inURL, jsonType, `{"query":"{a}"}`, 405, "the method must be GET or POST"},
		{"OPTIONS", "OPTIONS", "", "", "", 405, "the method must be GET or POST"},

		{"no content type", "POST", "", "", `{"query":"{a}"}`, 415, noType},
		{"no content type, with the query in the URL", "POST", inURL, "", " ", 415, noType},
		{"another content type", "POST", "", "text/plain", `{"query":"{a}"}`, 415, noType},
		{"a content type with a bad parameter", "POST", "", "application/graphql; charset=utf-8;;;", "{a}", 415, noType},
		{"two content types in one header", "POST", "", "application/json, application/graphql", `{"query":"{a}"}`, 415, noType},

		{"malformed JSON", "POST", "", jsonType, `{"query":`, 400, "the body isn't valid JSON: unexpected end of JSON input"},
		{"malformed JSON, with the query in the URL", "POST", inURL, jsonType, `{`, 400, "the body isn't valid JSON: unexpected end of JSON input"},
		{"text after the JSON", "POST", "", jsonType, `{"query":"{a}"} x`, 400, "the body isn't valid JSON: invalid character 'x' after top-level value"},
		{"malformed form", "POST", "", contentTypeForm, "query=%7Ba%7D&x=%zz", 400, "the form has parameters that can't be read"},
		{"malformed URL", "GET", inURL + "&x=%zz", "", "", 400, "the URL has parameters that can't be read"},
		{"semicolon in the URL", "GET", inURL + ";x=1", "", "", 400, "the URL has parameters that can't be read"},
		{"malformed URL, with the query in the body", "POST", "?x=%zz", jsonType, `{"query":"{a}"}`, 400, "the URL has parameters that can't be read"},

		{"JSON array", "POST", "", jsonType, `[{"query":"{a}"}]`, 422, "the body must be a JSON object"},
		{"JSON string", "POST", "", jsonType, `"{a}"`, 422, "the body must be a JSON object"},
		{"two queries", "POST", inURL, jsonType, `{"query":"{a}"}`, 422, "the query must be in the URL or the body, not both"},
		{"two queries, one the wrong type", "POST", inURL, jsonType, `{"query":1}`, 422, "the query must be in the URL or the body, not both"},
		{"repeated query", "POST", "", jsonType, `{"query":"{a}","query":"{a}"}`, 422, "the query must be given only once"},
		{"repeated query, last empty", "POST", "", jsonType, `{"query":"{a}","Query":""}`, 422, "the query must be given only once"},
		{"repeated query in the URL", "GET", inURL + "&query=", "", "", 422, "the query must be given only once"},
		{"repeated query in a form", "POST", "", contentTypeForm, "query=%7Ba%7D&query=%7Ba%7D", 422, "the query must be given only once"},
		{"repeated empty query in the URL", "POST", "?query=&query=", jsonType, `{"query":"{a}"}`, 422, "the query must be in the URL or the body, not both"},
		{"repeated operationName", "POST", "", jsonType, `{"query":"{a}","operationName":"A","OPERATIONNAME":"B"}`, 422, "the operationName must be given only once"},
		{"repeated operationName in the URL", "GET", inURL + "&operationName=A&operationName=A", "", "", 422, "the operationName must be given only once"},
		{"query is a number", "POST", "", jsonType, `{"query":1}`, 422, "the query must be a string"},
		{"operationName is a number", "POST", "", jsonType, `{"query":"{a}","operationName":1}`, 422, "the operationName must be a string"},

		{"two variables", "POST", "", jsonType, `{"query":"{a}","variables":{"n":1},"variables":{"m":2}}`, 422, "the variables must be given only once"},
		{"the same variables twice", "POST", "", jsonType, `{"query":"{a}","variables":{"n":1},"variables":{"n":1}}`, 422, "the variables must be given only once"},
		{"two variables with different capitals", "POST", "", jsonType, `{"variables":{"n":1},"query":"{a}","Variables":{"m":2}}`, 422, "the variables must be given only once"},
		{"two variables, last null", "POST", "", jsonType, `{"query":"{a}","variables":{"n":1},"variables":null}`, 422, "the variables must be given only once"},
		{"two variables in the URL", "GET", inURL + "&variables=&variables=%7B%7D", "", "", 422, "the variables must be given only once"},
		{"variables is an array", "POST", "", jsonType, `{"query":"{a}","variables":[]}`, 422, "the variables must be a JSON object"},
		{"variables is a string", "POST", "", jsonType, `{"query":"{a}","variables":"{}"}`, 422, "the variables must be a JSON object"},
		{"malformed variables in the URL", "GET", inURL + "&variables=%7B", "", "", 422, "the variables must be a JSON object"},
		{"variables with a large number", "POST", "", jsonType, `{"query":"{a}","variables":{"n":[1e999]}}`, 422, "the variables have a number that is too large"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			env, err := decode(tt.method, tt.url, tt.contentType, strings.NewReader(tt.body))
			require.NotNil(t, err)
			assert.Equal(t, tt.status, err.Status)
			assert.Equal(t, tt.message, err.Message)
			assert.Equal(t, map[int]string{400: "BAD_REQUEST", 405: "METHOD_NOT_ALLOWED", 415: "UNSUPPORTED_MEDIA_TYPE", 422: "BAD_REQUEST"}[tt.status], err.Code)
			if tt.status == 405 {
				assert.Equal(t, "GET, HEAD, POST", err.Allow)
			}
			assert.Empty(t, env)
		})
	}
}

func TestDecodeRefusesTwoContentTypeHeaders(t *testing.T) {
	r := httptest.NewRequest(http.MethodPost, "/graphql", strings.NewReader(`{"query":"{a}"}`))
	r.Header["Content-Type"] = []string{"application/json", "application/json"}
	_, err := Decode(httptest.NewRecorder(), r, DefaultMaxBodyBytes)
	require.NotNil(t, err)
	assert.Equal(t, http.StatusUnsupportedMediaType, err.Status)
}

func TestRefuseMutation(t *testing.T) {
	assert.Nil(t, Envelope{Method: "POST", AllowsMutation: true}.RefuseMutation())
	for method, status := range map[string]int{"GET": 405, "HEAD": 405, "POST": 422} {
		err := Envelope{Method: method}.RefuseMutation()
		require.NotNil(t, err)
		assert.Equal(t, status, err.Status)
		assert.Equal(t, status == 405, err.Allow == "POST")
	}
}

func TestDecodeLimitsTheBody(t *testing.T) {
	body := `{"query":"{a}"}`
	for _, contentType := range []string{"application/json", "application/graphql", contentTypeForm} {
		r := func() *http.Request {
			r := httptest.NewRequest(http.MethodPost, "/graphql", strings.NewReader(body))
			r.Header.Set("Content-Type", contentType)
			return r
		}
		_, err := Decode(httptest.NewRecorder(), r(), int64(len(body)))
		assert.Nil(t, err, contentType)
		_, err = Decode(httptest.NewRecorder(), r(), int64(len(body)-1))
		require.NotNil(t, err, contentType)
		assert.Equal(t, http.StatusRequestEntityTooLarge, err.Status)
		assert.Equal(t, "REQUEST_TOO_LARGE", err.Code)
	}
}

type brokenBody struct{}

func (brokenBody) Read([]byte) (int, error) { return 0, errors.New("connection lost") }

// unreadBody fails the test if it is read.
type unreadBody struct{ t *testing.T }

func (b unreadBody) Read([]byte) (int, error) {
	b.t.Error("the body was read")
	return 0, io.EOF
}

func TestDecodeRefusesAKnownSizeWithoutReading(t *testing.T) {
	for contentType, status := range map[string]int{"application/json": 413, "text/plain": 415} {
		r := httptest.NewRequest(http.MethodPost, "/graphql", unreadBody{t})
		r.ContentLength = 101
		r.Header.Set("Content-Type", contentType)
		_, err := Decode(httptest.NewRecorder(), r, 100)
		require.NotNil(t, err)
		assert.Equal(t, status, err.Status)
	}
}

func TestDecodeUnreadableBody(t *testing.T) {
	_, err := decode("POST", "", "application/json", brokenBody{})
	require.NotNil(t, err)
	assert.Equal(t, http.StatusBadRequest, err.Status)
	assert.Equal(t, "the body can't be read", err.Message)
}
