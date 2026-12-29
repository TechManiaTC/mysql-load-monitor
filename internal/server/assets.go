package server

import (
	"embed"
	"io/fs"
	"mime"
	"net/http"
	"net/url"
	"path"
	"strings"

	"mysql-load-monitor/internal/navigation"
)

//go:embed all:webdist
var embeddedWebFiles embed.FS

var webDist = mustSubFS(embeddedWebFiles, "webdist")

func mustSubFS(source fs.FS, directory string) fs.FS {
	sub, err := fs.Sub(source, directory)
	if err != nil {
		panic(err)
	}
	return sub
}

func (s *Server) handleLoginPage(w http.ResponseWriter, r *http.Request) {
	if _, authenticated := s.authenticateRequest(r); authenticated {
		http.Redirect(w, r, loginReturnTo(r), http.StatusSeeOther)
		return
	}
	s.serveIndex(w)
}

func (s *Server) handleProtectedRoot(w http.ResponseWriter, r *http.Request) {
	if _, authenticated := s.authenticateRequest(r); !authenticated {
		http.Redirect(w, r, navigation.LoginLocation(r.URL.RequestURI()), http.StatusSeeOther)
		return
	}
	s.serveIndex(w)
}

func (s *Server) handleProtectedEventPage(w http.ResponseWriter, r *http.Request) {
	if _, authenticated := s.authenticateRequest(r); !authenticated {
		http.Redirect(w, r, navigation.LoginLocation(r.URL.RequestURI()), http.StatusSeeOther)
		return
	}
	s.serveIndex(w)
}

func loginReturnTo(r *http.Request) string {
	if r.URL.RawQuery == "" {
		return navigation.DefaultPath
	}
	values, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || len(values) != 1 {
		return navigation.DefaultPath
	}
	returnToValues, ok := values["returnTo"]
	if !ok || len(returnToValues) != 1 {
		return navigation.DefaultPath
	}
	return navigation.SafeReturnTo(returnToValues[0])
}

func (s *Server) serveIndex(w http.ResponseWriter) {
	content, err := fs.ReadFile(webDist, "index.html")
	if err != nil {
		http.Error(w, "panel unavailable", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(content)
}

func (s *Server) handleAsset(w http.ResponseWriter, r *http.Request) {
	relative := strings.TrimPrefix(path.Clean(r.URL.Path), "/")
	if !strings.HasPrefix(relative, "assets/") || !fs.ValidPath(relative) {
		http.NotFound(w, r)
		return
	}
	content, err := fs.ReadFile(webDist, relative)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	contentType := mime.TypeByExtension(path.Ext(relative))
	switch path.Ext(relative) {
	case ".js":
		contentType = "text/javascript; charset=utf-8"
	case ".css":
		contentType = "text/css; charset=utf-8"
	}
	if contentType == "" {
		contentType = http.DetectContentType(content)
	}
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(content)
}

func (s *Server) handleFavicon(w http.ResponseWriter, r *http.Request) {
	content, err := fs.ReadFile(webDist, "favicon.svg")
	if err != nil {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "image/svg+xml")
	w.Header().Set("Cache-Control", "public, max-age=86400")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(content)
}
