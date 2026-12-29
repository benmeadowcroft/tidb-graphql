package gqlhandler

import (
	"bytes"
	"embed"
	"encoding/json"
	"fmt"
	"html/template"
	"net/http"

	"tidb-graphql/internal/gqlrequest"
)

//go:embed pages/*.html
var pageFiles embed.FS

var pages = template.Must(template.ParseFS(pageFiles, "pages/*.html"))

// servePage shows a page for writing queries. A query in the request is filled in, but not run.
func (h *handler) servePage(w *responseWriter, r *http.Request) {
	env, refused := gqlrequest.Decode(w, r, h.MaxBodyBytes)
	if refused == nil {
		refused, _ = h.Limits.CheckText(env.Query)
	}
	if refused != nil {
		w.refuse(refused)
		return
	}

	name, data := "playground.html", map[string]any{
		"Endpoint":             r.URL.Path,
		"SubscriptionEndpoint": fmt.Sprintf("ws://%v/subscriptions", r.Host),
		"SetTitle":             true,
	}
	if h.GraphiQL {
		variables := ""
		if env.Variables != nil {
			indented, err := json.MarshalIndent(env.Variables, "", "  ")
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			variables = string(indented)
		}
		name, data = "graphiql.html", map[string]any{
			"QueryString":     env.Query,
			"VariablesString": variables,
			"OperationName":   env.OperationName,
		}
	}

	var page bytes.Buffer
	if err := pages.ExecuteTemplate(&page, name, data); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = page.WriteTo(w)
}
