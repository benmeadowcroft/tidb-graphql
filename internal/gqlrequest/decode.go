package gqlrequest

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strings"

	"tidb-graphql/internal/asof"
)

const (
	contentTypeJSON    = "application/json"
	contentTypeGraphQL = "application/graphql"
	contentTypeForm    = "application/x-www-form-urlencoded"
)

// Envelope is a decoded GraphQL request. Its query, operation name and variables always come from the same place:
// the URL if it has a query, otherwise the body.
type Envelope struct {
	// Query is empty if the request didn't have one.
	Query         string
	OperationName string

	// Variables are the values the query runs with. JSON numbers are float64.
	Variables map[string]any
	// VariablesRaw is the same JSON as it was sent, for checks that need exact numbers. It is empty if there are none.
	VariablesRaw json.RawMessage

	Method string
	// AllowsMutation is whether a mutation may be sent this way.
	AllowsMutation bool

	DocumentSizeBytes int
}

// RefuseMutation returns the error for a mutation, or nil if it may be sent this way.
func (env Envelope) RefuseMutation() *Error {
	if env.AllowsMutation {
		return nil
	}
	const message = "a mutation must be in the JSON or application/graphql body of a POST"
	if env.Method != http.MethodPost {
		return methodNotAllowed(message, http.MethodPost)
	}
	return invalid(message)
}

// Error is a request that is refused before it runs, with the HTTP status and the code to return.
type Error struct {
	Status  int
	Code    string
	Message string
	// Allow lists the methods to use instead, when the status is 405.
	Allow string
}

func (e *Error) Error() string { return e.Message }

// Body is the GraphQL response that reports the error.
func (e *Error) Body() any {
	return map[string]any{
		"errors": []map[string]any{
			{
				"message":    e.Message,
				"extensions": map[string]any{"code": e.Code},
			},
		},
	}
}

// Write sends the error as JSON.
func (e *Error) Write(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(e.Status)
	_ = json.NewEncoder(w).Encode(e.Body())
}

// unreadable is an error for a request that can't be read.
func unreadable(message string) *Error {
	return &Error{Status: http.StatusBadRequest, Code: "BAD_REQUEST", Message: message}
}

// invalid is an error for a request that can be read, but isn't one we accept.
func invalid(message string) *Error {
	return &Error{Status: http.StatusUnprocessableEntity, Code: "BAD_REQUEST", Message: message}
}

func methodNotAllowed(message, allow string) *Error {
	return &Error{Status: http.StatusMethodNotAllowed, Code: "METHOD_NOT_ALLOWED", Message: message, Allow: allow}
}

// Decode reads a GraphQL request, taking at most maxBodyBytes from its body. It is not an error to have no query.
func Decode(w http.ResponseWriter, r *http.Request, maxBodyBytes int64) (Envelope, *Error) {
	contentType, body := "", []byte(nil)
	switch r.Method {
	case http.MethodGet, http.MethodHead: // a body is ignored
	case http.MethodPost:
		var refused *Error
		if contentType, body, refused = readBody(w, r, maxBodyBytes); refused != nil {
			return Envelope{}, refused
		}
	default:
		return Envelope{}, methodNotAllowed("the method must be GET or POST", "GET, HEAD, POST")
	}

	values, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return Envelope{}, unreadable("the URL has parameters that can't be read")
	}
	request := partsFromValues(values)
	if contentType != "" {
		inBody, refused := decodeBody(contentType, body)
		if refused != nil {
			return Envelope{}, refused
		}
		if !request.query.empty() && !inBody.query.empty() {
			return Envelope{}, invalid("the query must be in the URL or the body, not both")
		}
		if request.query.empty() {
			request = inBody
		}
	}

	env, refused := request.envelope()
	if refused != nil {
		return Envelope{}, refused
	}
	env.Method = r.Method
	return env, nil
}

// readBody returns the body of a POST and its content type, which is empty if there is no body. The one reading of the
// content type decides both how the body is decoded and whether it can hold a mutation.
func readBody(w http.ResponseWriter, r *http.Request, maxBytes int64) (contentType string, body []byte, refused *Error) {
	if r.Body == nil {
		return "", nil, nil
	}
	reader := bufio.NewReader(http.MaxBytesReader(w, r.Body, maxBytes))
	// Don't read a body whose size is known until it has been checked. The client may be waiting to send it.
	if r.ContentLength <= 0 {
		if _, err := reader.Peek(1); errors.Is(err, io.EOF) {
			return "", nil, nil
		}
	}

	contentType, ok := bodyContentType(r.Header.Values("Content-Type"))
	if !ok {
		return "", nil, &Error{
			Status:  http.StatusUnsupportedMediaType,
			Code:    "UNSUPPORTED_MEDIA_TYPE",
			Message: "the body must have one Content-Type: " + contentTypeJSON + ", " + contentTypeGraphQL + " or " + contentTypeForm,
		}
	}

	tooLarge := &Error{
		Status:  http.StatusRequestEntityTooLarge,
		Code:    "REQUEST_TOO_LARGE",
		Message: fmt.Sprintf("the request body is larger than the limit of %d bytes", maxBytes),
	}
	if r.ContentLength > maxBytes {
		return "", nil, tooLarge
	}
	body, err := io.ReadAll(reader)
	if limitErr := (*http.MaxBytesError)(nil); errors.As(err, &limitErr) {
		return "", nil, tooLarge
	}
	if err != nil {
		return "", nil, unreadable("the body can't be read")
	}
	return contentType, body, nil
}

func bodyContentType(headers []string) (string, bool) {
	if len(headers) != 1 {
		return "", false
	}
	contentType, _, err := mime.ParseMediaType(headers[0])
	if err != nil {
		return "", false
	}
	switch contentType {
	case contentTypeJSON, contentTypeGraphQL, contentTypeForm:
		return contentType, true
	default:
		return "", false
	}
}

func decodeBody(contentType string, body []byte) (parts, *Error) {
	switch contentType {
	case contentTypeForm:
		values, err := url.ParseQuery(string(body))
		if err != nil {
			return parts{}, unreadable("the form has parameters that can't be read")
		}
		return partsFromValues(values), nil
	case contentTypeGraphQL:
		return parts{query: part{count: 1, text: string(body)}, allowsMutation: true}, nil
	default:
		return partsFromJSON(body)
	}
}

// parts are the parts of a request from one place, before they are checked.
type parts struct {
	query, operationName, variables part
	allowsMutation                  bool
}

// part is one part of a request. It counts how often the part is given, so that a request with two can be refused.
type part struct {
	count int
	raw   json.RawMessage // the value, if it is in JSON
	text  string          // the value, if it isn't
}

func (p *part) UnmarshalJSON(raw []byte) error {
	p.count++
	p.raw = bytes.Clone(raw)
	return nil
}

// empty reports whether the part is missing or has no value. A repeated part is never empty.
func (p part) empty() bool {
	if p.count > 1 {
		return false
	}
	if p.raw != nil {
		return bytes.Equal(p.raw, []byte("null")) || bytes.Equal(p.raw, []byte(`""`))
	}
	return p.text == ""
}

func (p part) string(name string) (string, *Error) {
	if p.count > 1 {
		return "", invalid("the " + name + " must be given only once")
	}
	if p.raw == nil || p.empty() {
		return p.text, nil
	}
	var value string
	if json.Unmarshal(p.raw, &value) != nil {
		return "", invalid("the " + name + " must be a string")
	}
	return value, nil
}

func partsFromValues(values url.Values) parts {
	get := func(name string) part {
		return part{count: len(values[name]), text: strings.Join(values[name], "")}
	}
	return parts{query: get("query"), operationName: get("operationName"), variables: get("variables")}
}

func partsFromJSON(body []byte) (parts, *Error) {
	var payload struct {
		Query         part `json:"query"`
		OperationName part `json:"operationName"`
		Variables     part `json:"variables"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		if syntax := (*json.SyntaxError)(nil); errors.As(err, &syntax) {
			return parts{}, unreadable("the body isn't valid JSON: " + syntax.Error())
		}
		return parts{}, invalid("the body must be a JSON object")
	}
	return parts{query: payload.Query, operationName: payload.OperationName, variables: payload.Variables, allowsMutation: true}, nil
}

// envelope checks that each part is given once and has the right type.
func (p parts) envelope() (env Envelope, refused *Error) {
	if env.Query, refused = p.query.string("query"); refused != nil {
		return Envelope{}, refused
	}
	if env.OperationName, refused = p.operationName.string("operationName"); refused != nil {
		return Envelope{}, refused
	}
	if p.variables.count > 1 {
		return Envelope{}, invalid("the variables must be given only once")
	}
	raw := p.variables.raw
	if raw == nil {
		raw = json.RawMessage(p.variables.text)
	}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &env.Variables); err != nil {
			wrongType := (*json.UnmarshalTypeError)(nil)
			if errors.As(err, &wrongType) && strings.HasPrefix(wrongType.Value, "number ") {
				return Envelope{}, invalid("the variables have a number that is too large")
			}
			return Envelope{}, invalid("the variables must be a JSON object")
		}
	}
	if env.Variables != nil { // it is nil for null
		env.VariablesRaw = raw
	}
	env.AllowsMutation = p.allowsMutation
	env.DocumentSizeBytes = len(env.Query)
	return env, nil
}

// exactVariables returns the variables with their numbers as they were written.
func (env Envelope) exactVariables() (map[string]any, error) {
	return asof.DecodeVariables(env.VariablesRaw)
}
