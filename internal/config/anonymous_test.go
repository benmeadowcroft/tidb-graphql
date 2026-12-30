package config

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAllowAnonymous(t *testing.T) {
	const field = "server.auth.allow_anonymous"
	const oidc = "    oidc_enabled: true\n    oidc_issuer_url: https://issuer.example\n    oidc_audience: a\n"
	for _, tt := range []struct {
		name, file, envAllow, envOIDC, flag string
		refused, warns                      bool
	}{
		{name: "nothing set", refused: true},
		{name: "OIDC off in the file", file: "    oidc_enabled: false\n", refused: true},
		{name: "not allowed in the file", file: "    allow_anonymous: false\n", refused: true},
		{name: "allowed in the file", file: "    allow_anonymous: true\n", warns: true},
		{name: "allowed in the environment", envAllow: "true", warns: true},
		{name: "allowed by a flag", flag: "true", warns: true},
		{name: "the environment comes before the file", file: "    allow_anonymous: true\n", envAllow: "false", refused: true},
		{name: "a flag comes first", file: "    allow_anonymous: true\n", envAllow: "true", flag: "false", refused: true},
		{name: "OIDC", file: oidc},
		{name: "OIDC and allowed", file: oidc + "    allow_anonymous: true\n", warns: true},
		{name: "OIDC turned off in the environment", file: oidc, envOIDC: "false", refused: true},
		{name: "OIDC turned off and allowed", file: oidc, envOIDC: "false", envAllow: "true", warns: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("TIGQL_SERVER_AUTH_ALLOW_ANONYMOUS", tt.envAllow)
			t.Setenv("TIGQL_SERVER_AUTH_OIDC_ENABLED", tt.envOIDC)
			var args []string
			if tt.flag != "" {
				args = []string{"--server.auth.allow_anonymous=" + tt.flag}
			}
			file := ""
			if tt.file != "" {
				file = "server:\n  auth:\n" + tt.file
			}
			cfg, err := load(t, file, args...)
			require.NoError(t, err)
			result := cfg.Validate()
			refused, warns := false, false
			for _, e := range result.Errors {
				refused = refused || e.Field == field
			}
			for _, w := range result.Warnings {
				warns = warns || w.Field == field
			}
			assert.Equal(t, tt.refused, refused)
			assert.Equal(t, tt.warns, warns)
			assert.Equal(t, tt.refused, result.HasErrors(), "with nothing else set, the defaults are valid: %s", result.Error())
		})
	}
}
