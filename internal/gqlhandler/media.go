package gqlhandler

import (
	"net/http"
	"strconv"
	"strings"
)

const (
	mediaTypeGraphQL = "application/graphql-response+json"
	mediaTypeJSON    = "application/json"
	mediaTypeHTML    = "text/html"
)

// accept is the quality a client gave to each media range in its Accept headers.
type accept map[string]float64

// parseAccept ignores a range that can't match a response, because its quality can't be read or it asks for a character
// set other than UTF-8. Other parameters make no difference. If a range is repeated, the highest quality counts.
func parseAccept(headers []string) accept {
	accepted := accept{}
	for _, item := range splitUnquoted(strings.Join(headers, ","), ',') {
		parts := splitUnquoted(item, ';')
		mediaRange := strings.ToLower(strings.TrimSpace(parts[0]))
		quality, usable := 1.0, mediaRange != ""
		for _, parameter := range parts[1:] {
			name, value, _ := strings.Cut(parameter, "=")
			value = strings.TrimSpace(value)
			switch strings.ToLower(strings.TrimSpace(name)) {
			case "q":
				var err error
				quality, err = strconv.ParseFloat(value, 64)
				usable = usable && err == nil && quality >= 0 && quality <= 1
			case "charset":
				usable = usable && strings.EqualFold(unquote(value), "utf-8")
			}
		}
		if usable {
			accepted[mediaRange] = max(accepted[mediaRange], quality)
		}
	}
	return accepted
}

// unquote returns the text of a quoted string, or the value itself if it isn't one.
func unquote(value string) string {
	if len(value) < 2 || value[0] != '"' || value[len(value)-1] != '"' {
		return value
	}
	value = value[1 : len(value)-1]
	var text strings.Builder
	for i := 0; i < len(value); i++ {
		if value[i] == '\\' && i+1 < len(value) {
			i++ // the next character is escaped
		}
		text.WriteByte(value[i])
	}
	return text.String()
}

// splitUnquoted splits a header at each separator that isn't inside a quoted string.
func splitUnquoted(header string, separator byte) []string {
	var items []string
	start, quoted := 0, false
	for i := 0; i < len(header); i++ {
		switch c := header[i]; {
		case quoted && c == '\\':
			i++ // the next character is escaped
		case c == '"':
			quoted = !quoted
		case c == separator && !quoted:
			items = append(items, header[start:i])
			start = i + 1
		}
	}
	return append(items, header[start:])
}

// quality returns the quality of the most exact range that matches a type, and whether there is one.
func (a accept) quality(mediaType string) (float64, bool) {
	major, _, _ := strings.Cut(mediaType, "/")
	for _, mediaRange := range []string{mediaType, major + "/*", "*/*"} {
		if quality, ok := a[mediaRange]; ok {
			return quality, true
		}
	}
	return 0, false
}

// responseTypes chooses the media type of a response that has a result, and of one that refuses the request.
//
// A client that doesn't mention the GraphQL type predates it. As the specification says, it still gets that type for a
// refusal, because the type tells it that the errors came from this server and not from a proxy.
func (a accept) responseTypes() (result, refusal string) {
	graphQL, mentioned := a.quality(mediaTypeGraphQL)
	_, named := a[mediaTypeGraphQL]
	json, jsonMentioned := a.quality(mediaTypeJSON)
	switch {
	case mentioned && graphQL == 0:
		return mediaTypeJSON, mediaTypeJSON
	case named && graphQL >= json:
		return mediaTypeGraphQL, mediaTypeGraphQL
	case named:
		return mediaTypeJSON, mediaTypeJSON
	case mentioned && jsonMentioned && json == 0:
		return mediaTypeGraphQL, mediaTypeGraphQL
	default:
		return mediaTypeJSON, mediaTypeGraphQL
	}
}

// wantsPage reports whether a browser is opening the endpoint, rather than a client sending a request to it.
func (a accept) wantsPage(r *http.Request) bool {
	return (r.Method == http.MethodGet || r.Method == http.MethodHead) &&
		a[mediaTypeHTML] > 0 && a[mediaTypeGraphQL] == 0 && a[mediaTypeJSON] == 0 &&
		!r.URL.Query().Has("raw")
}
