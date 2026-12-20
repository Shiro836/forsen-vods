package webassets

import "embed"

// TemplatesFS embeds all server-rendered HTML page templates and HTMX partials.
//
//go:embed templates/*.html templates/partials/*.html
var TemplatesFS embed.FS

// StaticFS embeds all CSS, images, vanilla ES modules, and vendored frontend libraries.
//
//go:embed static/css/* static/img/* static/js/* static/vendor/*
var StaticFS embed.FS
