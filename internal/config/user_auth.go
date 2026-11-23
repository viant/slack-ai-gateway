package config

import (
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
)

// UserAuthSettings configures the single browser-login listener. Agently owns
// the OAuth client registration, token exchange and token refresh policy.
type UserAuthSettings struct {
	Listen    string `yaml:"listen"`
	PublicURL string `yaml:"public_url"`
}

func (s *UserAuthSettings) Validate() error {
	if s == nil {
		return fmt.Errorf("settings are required for user_oauth")
	}
	_, port, err := net.SplitHostPort(s.Listen)
	if err != nil {
		return fmt.Errorf("listen must be a host:port address")
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 0 || n > 65535 {
		return fmt.Errorf("listen must contain a valid numeric port")
	}
	u, err := url.Parse(s.PublicURL)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Opaque != "" || (u.Scheme != "https" && u.Scheme != "http") || (u.Path != "" && u.Path != "/") {
		return fmt.Errorf("public_url must be an HTTP(S) origin without credentials, path, query or fragment")
	}
	ip := net.ParseIP(u.Hostname())
	if u.Scheme != "https" && !strings.EqualFold(u.Hostname(), "localhost") && (ip == nil || !ip.IsLoopback()) {
		return fmt.Errorf("public_url requires HTTPS outside loopback")
	}
	return nil
}
