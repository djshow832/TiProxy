// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package config

import (
	"encoding/json"
	"testing"

	"github.com/BurntSushi/toml"
	"github.com/stretchr/testify/require"
)

func TestRedactInfoLogDefault(t *testing.T) {
	require.Equal(t, RedactInfoLogOn, NewConfig().Security.RedactInfoLog)
}

func TestSQLRedactMode(t *testing.T) {
	require.Equal(t, "OFF", RedactInfoLogOff.SQLRedactMode())
	require.Equal(t, "ON", RedactInfoLogOn.SQLRedactMode())
	require.Equal(t, "MARKER", RedactInfoLogMarker.SQLRedactMode())
	require.Equal(t, "ON", RedactInfoLogType(99).SQLRedactMode())
}

func TestRedactInfoLogTOML(t *testing.T) {
	testcases := []struct {
		name      string
		value     string
		expected  RedactInfoLogType
		canonical string
	}{
		{name: "false", value: "false", expected: RedactInfoLogOff, canonical: "false"},
		{name: "true", value: "true", expected: RedactInfoLogOn, canonical: "true"},
		{name: "string false", value: `"false"`, expected: RedactInfoLogOff, canonical: "false"},
		{name: "uppercase string false", value: `"FALSE"`, expected: RedactInfoLogOff, canonical: "false"},
		{name: "mixed-case string false", value: `"False"`, expected: RedactInfoLogOff, canonical: "false"},
		{name: "string true", value: `"true"`, expected: RedactInfoLogOn, canonical: "true"},
		{name: "uppercase string true", value: `"TRUE"`, expected: RedactInfoLogOn, canonical: "true"},
		{name: "mixed-case string true", value: `"True"`, expected: RedactInfoLogOn, canonical: "true"},
		{name: "lowercase marker", value: `"marker"`, expected: RedactInfoLogMarker, canonical: `"MARKER"`},
		{name: "uppercase marker", value: `"MARKER"`, expected: RedactInfoLogMarker, canonical: `"MARKER"`},
		{name: "mixed-case marker", value: `"Marker"`, expected: RedactInfoLogMarker, canonical: `"MARKER"`},
	}

	for _, testcase := range testcases {
		t.Run(testcase.name, func(t *testing.T) {
			cfg := NewConfig()
			require.NoError(t, toml.Unmarshal([]byte("security.redact-info-log = "+testcase.value), cfg))
			require.Equal(t, testcase.expected, cfg.Security.RedactInfoLog)

			data, err := cfg.ToBytes()
			require.NoError(t, err)
			require.Contains(t, string(data), "redact-info-log = "+testcase.canonical)

			decoded := NewConfig()
			require.NoError(t, toml.Unmarshal(data, decoded))
			require.Equal(t, testcase.expected, decoded.Security.RedactInfoLog)
		})
	}
}

func TestInvalidRedactInfoLogTOML(t *testing.T) {
	for _, value := range []string{`"on"`, `"off"`, `""`, "1", "1.0"} {
		t.Run(value, func(t *testing.T) {
			cfg := NewConfig()
			err := toml.Unmarshal([]byte("security.redact-info-log = "+value), cfg)
			require.ErrorContains(t, err, invalidRedactInfoLogTypeErrMsg)
			require.Equal(t, RedactInfoLogOn, cfg.Security.RedactInfoLog)
		})
	}
}

func TestRedactInfoLogJSON(t *testing.T) {
	testcases := []struct {
		value     string
		expected  RedactInfoLogType
		canonical string
	}{
		{value: "false", expected: RedactInfoLogOff, canonical: "false"},
		{value: "true", expected: RedactInfoLogOn, canonical: "true"},
		{value: `"false"`, expected: RedactInfoLogOff, canonical: "false"},
		{value: `"FALSE"`, expected: RedactInfoLogOff, canonical: "false"},
		{value: `"False"`, expected: RedactInfoLogOff, canonical: "false"},
		{value: `"true"`, expected: RedactInfoLogOn, canonical: "true"},
		{value: `"TRUE"`, expected: RedactInfoLogOn, canonical: "true"},
		{value: `"True"`, expected: RedactInfoLogOn, canonical: "true"},
		{value: `"marker"`, expected: RedactInfoLogMarker, canonical: `"MARKER"`},
		{value: `"Marker"`, expected: RedactInfoLogMarker, canonical: `"MARKER"`},
	}

	for _, testcase := range testcases {
		t.Run(testcase.value, func(t *testing.T) {
			value := RedactInfoLogOn
			require.NoError(t, json.Unmarshal([]byte(testcase.value), &value))
			require.Equal(t, testcase.expected, value)

			data, err := json.Marshal(value)
			require.NoError(t, err)
			require.JSONEq(t, testcase.canonical, string(data))
		})
	}
}

func TestInvalidRedactInfoLogJSON(t *testing.T) {
	for _, data := range []string{`"on"`, `"off"`, `""`, "1", "null", `{}`} {
		t.Run(data, func(t *testing.T) {
			value := RedactInfoLogOn
			err := json.Unmarshal([]byte(data), &value)
			require.EqualError(t, err, invalidRedactInfoLogTypeErrMsg)
			require.Equal(t, RedactInfoLogOn, value)
		})
	}
}

func TestRequireFrontendTLSCheck(t *testing.T) {
	validCert := TLSConfig{Cert: "cert", Key: "key"}
	tests := []struct {
		name    string
		mutate  func(*Config)
		wantErr string
	}{
		{
			name: "default allows plaintext",
		},
		{
			name: "enabled requires cert",
			mutate: func(cfg *Config) {
				cfg.Security.RequireFrontendTLS.Enabled = true
			},
			wantErr: "usable security.server-tls certificate",
		},
		{
			name: "enabled with cert",
			mutate: func(cfg *Config) {
				cfg.Security.ServerSQLTLS = validCert
				cfg.Security.RequireFrontendTLS.Enabled = true
			},
		},
		{
			name: "enabled with auto certs",
			mutate: func(cfg *Config) {
				cfg.Security.ServerSQLTLS.AutoCerts = true
				cfg.Security.RequireFrontendTLS.Enabled = true
			},
		},
		{
			name: "enabled rejects keyspace lists",
			mutate: func(cfg *Config) {
				cfg.Security.ServerSQLTLS = validCert
				cfg.Security.RequireFrontendTLS.Enabled = true
				cfg.Security.RequireFrontendTLS.PublicKeyspaces = []string{"ks-a"}
			},
			wantErr: "requires empty public-keyspaces and private-keyspaces",
		},
		{
			name: "empty list item",
			mutate: func(cfg *Config) {
				cfg.Security.ServerSQLTLS = validCert
				cfg.Security.RequireFrontendTLS.PublicKeyspaces = []string{" "}
			},
			wantErr: "public-keyspaces[0] is empty",
		},
		{
			name: "duplicate list item",
			mutate: func(cfg *Config) {
				cfg.Security.ServerSQLTLS = validCert
				cfg.Security.RequireFrontendTLS.PrivateKeyspaces = []string{"101", "101"}
			},
			wantErr: "duplicate security.require-frontend-tls.private-keyspaces value 101",
		},
		{
			name: "wildcard must be sole element",
			mutate: func(cfg *Config) {
				cfg.Security.ServerSQLTLS = validCert
				cfg.Security.RequireFrontendTLS.PublicKeyspaces = []string{"*", "ks-a"}
			},
			wantErr: "can use \"*\" only as the sole element",
		},
		{
			name: "wildcard alone is valid",
			mutate: func(cfg *Config) {
				cfg.Security.ServerSQLTLS = validCert
				cfg.Security.RequireFrontendTLS.PublicKeyspaces = []string{"*"}
			},
		},
		{
			name: "lists require cert",
			mutate: func(cfg *Config) {
				cfg.Security.RequireFrontendTLS.PrivateKeyspaces = []string{"101"}
			},
			wantErr: "usable security.server-tls certificate",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg := NewConfig()
			if test.mutate != nil {
				test.mutate(cfg)
			}
			err := cfg.Security.Check()
			if test.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, test.wantErr)
		})
	}
}

func TestRequireFrontendTLSRequired(t *testing.T) {
	lookup := func(keyspace string) func() (string, error) {
		return func() (string, error) {
			return keyspace, nil
		}
	}
	mustRequire := func(t *testing.T, policy RequireFrontendTLS, fromPublic bool, keyspace string, want bool) {
		t.Helper()
		got, err := policy.RequiresTLS(fromPublic, lookup(keyspace))
		require.NoError(t, err)
		require.Equal(t, want, got)
	}

	policy := RequireFrontendTLS{Enabled: true}
	called := false
	got, err := policy.RequiresTLS(true, func() (string, error) {
		called = true
		return "", nil
	})
	require.NoError(t, err)
	require.True(t, got)
	require.False(t, called)
	mustRequire(t, policy, false, "ks-a", true)

	policy = RequireFrontendTLS{
		PublicKeyspaces:  []string{"101", "102"},
		PrivateKeyspaces: []string{"102", "103"},
	}
	mustRequire(t, policy, true, "101", true)
	mustRequire(t, policy, true, "103", false)
	mustRequire(t, policy, false, "103", true)
	mustRequire(t, policy, false, "101", false)

	policy = RequireFrontendTLS{PublicKeyspaces: []string{RequireFrontendTLSWildcard}}
	called = false
	got, err = policy.RequiresTLS(true, func() (string, error) {
		called = true
		return "101", nil
	})
	require.NoError(t, err)
	require.True(t, got)
	require.False(t, called)
	mustRequire(t, policy, false, "101", false)

	_, err = RequireFrontendTLS{PublicKeyspaces: []string{"101"}}.RequiresTLS(true, lookup(""))
	require.Error(t, err)
}

func TestRequireFrontendTLSTOML(t *testing.T) {
	cfg := NewConfig()
	require.NoError(t, toml.Unmarshal([]byte(`
[security.server-tls]
auto-certs = true

[security.require-frontend-tls]
public-keyspaces = ["101", "102"]
private-keyspaces = ["102", "103"]
`), cfg))
	require.NoError(t, cfg.Check())
	require.Equal(t, []string{"101", "102"}, cfg.Security.RequireFrontendTLS.PublicKeyspaces)
	require.Equal(t, []string{"102", "103"}, cfg.Security.RequireFrontendTLS.PrivateKeyspaces)
}
