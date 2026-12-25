package diagnostic

import (
	"context"
	"crypto/tls"
	"net"
	"net/url"
	"strings"

	"cd-snoop/internal/incident"
	"k8s.io/client-go/rest"
)

// Network phases use only the configured endpoint, verify TLS, and close every
// connection. No shell or source-log URL is involved. TLS follows configured client identity.
func network(ctx context.Context, cfg *rest.Config, kind string) incident.Check {
	c := incident.Check{Outcome: "fail", Perspective: "controller", ExitCode: -1}
	u, err := url.Parse(cfg.Host)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" {
		return gap("invalid network endpoint")
	}
	host := u.Hostname()
	port := u.Port()
	if port == "" {
		port = "443"
	}
	address := net.JoinHostPort(host, port)
	switch kind {
	case "dns":
		addresses, e := net.DefaultResolver.LookupIPAddr(ctx, host)
		err = e
		var ips []string
		for _, a := range addresses {
			if len(ips) >= 16 {
				break
			}
			ips = append(ips, a.String())
		}
		c.Detail = "DNS addresses: " + strings.Join(ips, ",")
	case "tcp":
		conn, e := (&net.Dialer{}).DialContext(ctx, "tcp", address)
		err = e
		if conn != nil {
			c.RemoteIP = conn.RemoteAddr().String()
			conn.Close()
		}
		c.Detail = "TCP connection"
	case "tls":
		if cfg.Insecure {
			return gap("TLS verification must be enabled")
		}
		tlsConfig, e := rest.TLSConfigFor(cfg)
		if e != nil {
			return gap("TLS configuration unavailable")
		}
		if tlsConfig == nil {
			tlsConfig = &tls.Config{MinVersion: tls.VersionTLS12}
		}
		tlsConfig = tlsConfig.Clone()
		if tlsConfig.ServerName == "" {
			tlsConfig.ServerName = host
		}
		conn, e := (&tls.Dialer{Config: tlsConfig}).DialContext(ctx, "tcp", address)
		err = e
		if conn != nil {
			c.RemoteIP = conn.RemoteAddr().String()
			conn.Close()
		}
		c.Detail = "TLS certificate and handshake"
	default:
		return gap("unknown network check")
	}
	if err == nil {
		c.Outcome = "pass"
	} else {
		c.Detail = kind + " connection failed"
	}
	if ctx.Err() != nil {
		c.Outcome = "timeout"
		c.Detail = "network probe deadline"
	}
	return c
}
