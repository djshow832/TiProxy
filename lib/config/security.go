// Copyright 2024 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package config

import (
	"crypto/tls"
	"slices"
	"strings"
	"time"

	"github.com/pingcap/tiproxy/lib/util/errors"
)

// RequireFrontendTLSWildcard matches every connection on one SQL entry.
const RequireFrontendTLSWildcard = "*"

// MaxRSAKeySize is the largest RSA modulus auto-certs will generate.
// Bigger sizes make key generation block for minutes while config reload runs.
const MaxRSAKeySize = 8192

type TLSConfig struct {
	Cert               string   `yaml:"cert,omitempty" toml:"cert,omitempty" json:"cert,omitempty" reloadable:"true"`
	Key                string   `yaml:"key,omitempty" toml:"key,omitempty" json:"key,omitempty" reloadable:"true"`
	CA                 string   `yaml:"ca,omitempty" toml:"ca,omitempty" json:"ca,omitempty" reloadable:"true"`
	MinTLSVersion      string   `yaml:"min-tls-version,omitempty" toml:"min-tls-version,omitempty" json:"min-tls-version,omitempty" reloadable:"true"`
	CertAllowedCN      []string `yaml:"cert-allowed-cn,omitempty" toml:"cert-allowed-cn,omitempty" json:"cert-allowed-cn,omitempty" reloadable:"true"`
	AutoCerts          bool     `yaml:"auto-certs,omitempty" toml:"auto-certs,omitempty" json:"auto-certs,omitempty" reloadable:"true"`
	RSAKeySize         int      `yaml:"rsa-key-size,omitempty" toml:"rsa-key-size,omitempty" json:"rsa-key-size,omitempty" reloadable:"true"`
	AutoExpireDuration string   `yaml:"autocert-expire-duration,omitempty" toml:"autocert-expire-duration,omitempty" json:"autocert-expire-duration,omitempty" reloadable:"true"`
	SkipCA             bool     `yaml:"skip-ca,omitempty" toml:"skip-ca,omitempty" json:"skip-ca,omitempty" reloadable:"true"`
}

func (c TLSConfig) HasCert() bool {
	return !(c.Cert == "" && c.Key == "")
}

func (c TLSConfig) HasCA() bool {
	return c.CA != ""
}

// HasFrontendCert reports whether the SQL listener can terminate client TLS.
func (c TLSConfig) HasFrontendCert() bool {
	return (c.Cert != "" && c.Key != "") || c.AutoCerts
}

func (s *Security) Check() error {
	fields := []struct {
		name string
		size int
	}{
		{"security.server-tls.rsa-key-size", s.ServerSQLTLS.RSAKeySize},
		{"security.server-http-tls.rsa-key-size", s.ServerHTTPTLS.RSAKeySize},
		{"security.cluster-tls.rsa-key-size", s.ClusterTLS.RSAKeySize},
		{"security.sql-tls.rsa-key-size", s.SQLTLS.RSAKeySize},
	}
	for _, field := range fields {
		// 0 selects the default size. Values below 1024 are raised to 1024 when the key is generated.
		if field.size < 0 || field.size > MaxRSAKeySize {
			return errors.Wrapf(ErrInvalidConfigValue, "invalid %s, must be between 0 and %d", field.name, MaxRSAKeySize)
		}
	}
	tlsFields := []struct {
		name string
		ver  string
	}{
		{"security.server-tls.min-tls-version", s.ServerSQLTLS.MinTLSVersion},
		{"security.server-http-tls.min-tls-version", s.ServerHTTPTLS.MinTLSVersion},
		{"security.cluster-tls.min-tls-version", s.ClusterTLS.MinTLSVersion},
		{"security.sql-tls.min-tls-version", s.SQLTLS.MinTLSVersion},
	}
	for _, field := range tlsFields {
		if _, err := ParseMinTLSVersion(field.ver); err != nil {
			return errors.Wrapf(ErrInvalidConfigValue, "invalid %s %q, must be 1.2 or 1.3", field.name, field.ver)
		}
	}
	expireFields := []struct {
		name string
		raw  string
	}{
		{"security.server-tls.autocert-expire-duration", s.ServerSQLTLS.AutoExpireDuration},
		{"security.server-http-tls.autocert-expire-duration", s.ServerHTTPTLS.AutoExpireDuration},
		{"security.cluster-tls.autocert-expire-duration", s.ClusterTLS.AutoExpireDuration},
		{"security.sql-tls.autocert-expire-duration", s.SQLTLS.AutoExpireDuration},
	}
	for _, field := range expireFields {
		if _, err := ParseAutoExpireDuration(field.raw); err != nil {
			return errors.Wrapf(err, "invalid %s", field.name)
		}
	}
	if err := s.RequireFrontendTLS.Check(); err != nil {
		return err
	}
	if s.RequireFrontendTLS.Active() && !s.ServerSQLTLS.HasFrontendCert() {
		return errors.Wrapf(ErrInvalidConfigValue, "security.require-frontend-tls requires a usable security.server-tls certificate")
	}
	return nil
}

// RequireFrontendTLS controls whether new frontend SQL connections must use TLS.
// Dedicated clusters use Enabled. Premium and Essential V2 list keyspaces per entry.
type RequireFrontendTLS struct {
	Enabled          bool     `yaml:"enabled" toml:"enabled" json:"enabled" reloadable:"true"`
	PublicKeyspaces  []string `yaml:"public-keyspaces,omitempty" toml:"public-keyspaces,omitempty" json:"public-keyspaces,omitempty" reloadable:"true"`
	PrivateKeyspaces []string `yaml:"private-keyspaces,omitempty" toml:"private-keyspaces,omitempty" json:"private-keyspaces,omitempty" reloadable:"true"`
}

// Clone returns a copy that does not share keyspace slices with the original.
func (r RequireFrontendTLS) Clone() RequireFrontendTLS {
	r.PublicKeyspaces = slices.Clone(r.PublicKeyspaces)
	r.PrivateKeyspaces = slices.Clone(r.PrivateKeyspaces)
	return r
}

// Active reports whether any frontend TLS requirement is configured.
func (r RequireFrontendTLS) Active() bool {
	return r.Enabled || len(r.PublicKeyspaces) > 0 || len(r.PrivateKeyspaces) > 0
}

// Check validates the frontend TLS requirement.
func (r *RequireFrontendTLS) Check() error {
	if r.Enabled && (len(r.PublicKeyspaces) > 0 || len(r.PrivateKeyspaces) > 0) {
		return errors.Wrapf(ErrInvalidConfigValue, "security.require-frontend-tls.enabled requires empty public-keyspaces and private-keyspaces")
	}
	public, err := normalizeRequireFrontendTLSKeyspaces(r.PublicKeyspaces, "security.require-frontend-tls.public-keyspaces")
	if err != nil {
		return err
	}
	private, err := normalizeRequireFrontendTLSKeyspaces(r.PrivateKeyspaces, "security.require-frontend-tls.private-keyspaces")
	if err != nil {
		return err
	}
	r.PublicKeyspaces = public
	r.PrivateKeyspaces = private
	return nil
}

func normalizeRequireFrontendTLSKeyspaces(keyspaces []string, field string) ([]string, error) {
	if len(keyspaces) == 0 {
		return keyspaces, nil
	}
	normalized := make([]string, 0, len(keyspaces))
	seen := make(map[string]struct{}, len(keyspaces))
	for i, keyspace := range keyspaces {
		keyspace = strings.TrimSpace(keyspace)
		if keyspace == "" {
			return nil, errors.Wrapf(ErrInvalidConfigValue, "%s[%d] is empty", field, i)
		}
		if _, ok := seen[keyspace]; ok {
			return nil, errors.Wrapf(ErrInvalidConfigValue, "duplicate %s value %s", field, keyspace)
		}
		seen[keyspace] = struct{}{}
		normalized = append(normalized, keyspace)
	}
	if _, hasWildcard := seen[RequireFrontendTLSWildcard]; hasWildcard && len(normalized) != 1 {
		return nil, errors.Wrapf(ErrInvalidConfigValue, "%s can use %q only as the sole element", field, RequireFrontendTLSWildcard)
	}
	return normalized, nil
}

// RequiresTLS reports whether a new connection on this entry must use TLS.
// lookupKeyspace is called only when the entry lists specific keyspaces.
func (r RequireFrontendTLS) RequiresTLS(fromPublic bool, lookupKeyspace func() (string, error)) (bool, error) {
	if r.Enabled {
		return true, nil
	}
	keyspaces := r.PrivateKeyspaces
	if fromPublic {
		keyspaces = r.PublicKeyspaces
	}
	switch {
	case len(keyspaces) == 0:
		return false, nil
	case len(keyspaces) == 1 && keyspaces[0] == RequireFrontendTLSWildcard:
		return true, nil
	}
	keyspace, err := lookupKeyspace()
	if err != nil {
		return false, err
	}
	if keyspace == "" {
		return false, errors.New("failed to resolve a unique keyspace")
	}
	return slices.Contains(keyspaces, keyspace), nil
}

// ParseAutoExpireDuration parses autocert-expire-duration.
// An empty value returns 0, which means the 90-day default.
func ParseAutoExpireDuration(raw string) (time.Duration, error) {
	if raw == "" {
		return 0, nil
	}
	dur, err := time.ParseDuration(raw)
	if err != nil || dur <= 0 {
		return 0, errors.Wrapf(ErrInvalidConfigValue, "invalid autocert-expire-duration %q, must be a positive duration such as 72h", raw)
	}
	return dur, nil
}

// ParseMinTLSVersion maps a configured minimum TLS version to a crypto/tls constant.
// An empty value selects TLS 1.2. Versions below 1.2 and unrecognized values are rejected.
func ParseMinTLSVersion(ver string) (uint16, error) {
	if strings.TrimSpace(ver) == "" {
		return tls.VersionTLS12, nil
	}
	switch canonicalMinTLSVersion(ver) {
	case "1.2":
		return tls.VersionTLS12, nil
	case "1.3":
		return tls.VersionTLS13, nil
	default:
		return 0, errors.Wrapf(ErrInvalidConfigValue, "invalid min-tls-version %q, must be 1.2 or 1.3", ver)
	}
}

// canonicalMinTLSVersion strips an optional "TLS" and "v" prefix so "1.2", "v1.2", and "TLSv1.2" match.
func canonicalMinTLSVersion(ver string) string {
	ver = strings.TrimSpace(ver)
	ver = strings.ToLower(ver)
	ver = strings.TrimPrefix(ver, "tls")
	ver = strings.TrimPrefix(ver, "v")
	return ver
}

type Security struct {
	ServerSQLTLS       TLSConfig          `yaml:"server-tls,omitempty" toml:"server-tls,omitempty" json:"server-tls,omitempty"`
	ServerHTTPTLS      TLSConfig          `yaml:"server-http-tls,omitempty" toml:"server-http-tls,omitempty" json:"server-http-tls,omitempty"`
	ClusterTLS         TLSConfig          `yaml:"cluster-tls,omitempty" toml:"cluster-tls,omitempty" json:"cluster-tls,omitempty"`
	SQLTLS             TLSConfig          `yaml:"sql-tls,omitempty" toml:"sql-tls,omitempty" json:"sql-tls,omitempty"`
	EncryptionKeyPath  string             `yaml:"encryption-key-path,omitempty" toml:"encryption-key-path,omitempty" json:"encryption-key-path,omitempty" reloadable:"true"`
	RequireBackendTLS  bool               `yaml:"require-backend-tls,omitempty" toml:"require-backend-tls,omitempty" json:"require-backend-tls,omitempty" reloadable:"true"`
	RequireFrontendTLS RequireFrontendTLS `yaml:"require-frontend-tls,omitempty" toml:"require-frontend-tls,omitempty" json:"require-frontend-tls,omitempty"`
	RedactInfoLog      RedactInfoLogType  `yaml:"redact-info-log" toml:"redact-info-log" json:"redact-info-log" reloadable:"true"`
}
