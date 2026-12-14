//go:build !unix

package fabrica

import "os"

func flockExclusive(*os.File) error { return ErrPersistenceUnsupported }
func funlock(*os.File) error        { return ErrPersistenceUnsupported }
