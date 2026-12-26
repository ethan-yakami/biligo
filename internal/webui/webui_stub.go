//go:build !embed_web

package webui

import "io/fs"

func FS() (fs.FS, error) {
	return nil, nil
}
