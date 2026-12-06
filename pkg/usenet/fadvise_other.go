//go:build !linux

package usenet

import "os"

func dropFileCache(_ *os.File) {}
