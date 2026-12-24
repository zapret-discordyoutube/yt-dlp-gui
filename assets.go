// Package assets — страницы и статика, вшитые в исполняемый файл сервера.
package assets

import "embed"

//go:embed templates static
var FS embed.FS
