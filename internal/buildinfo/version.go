// Package buildinfo owns the application version supplied by the entry point.
package buildinfo

var version = "dev"

// SetVersion initializes build metadata before the application starts workers.
func SetVersion(value string) {
	if value != "" {
		version = value
	}
}

// Version returns the same version used by startup logging and delivery history.
func Version() string { return version }
