package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The examples start as they are. The defaults don't, because someone has to choose who can use the server.
func TestExampleConfigurations(t *testing.T) {
	const root = "../../"
	files := map[string]string{}
	paths, err := filepath.Glob(root + "examples/compose/*/config/tidb-graphql/*.yaml")
	require.NoError(t, err)
	require.NotEmpty(t, paths)
	for _, path := range append(paths, root+"config/defaults.yaml", root+"tidb-graphql.yaml.example") {
		content, err := os.ReadFile(path)
		require.NoError(t, err)
		files[strings.TrimPrefix(path, root)] = string(content)
	}
	manifest, err := os.ReadFile(root + "examples/k8s/quickstart/manifests/20-tidb-graphql-config.yaml")
	require.NoError(t, err)
	for document := range strings.SplitSeq(string(manifest), "\n---\n") {
		v := viper.New()
		v.SetConfigType("yaml")
		require.NoError(t, v.ReadConfig(strings.NewReader(document)))
		if content := v.GetStringMapString("data")["tidb-graphql.yaml"]; content != "" {
			files["k8s"] = content
		}
	}
	require.Contains(t, files, "k8s")

	dsn := filepath.Join(t.TempDir(), "dsn")
	require.NoError(t, os.WriteFile(dsn, []byte("u:p@tcp(zero.example:4000)/tidb_graphql_tutorial?parseTime=true&loc=UTC&tls=true\n"), 0o600))
	for name, content := range files {
		cfg, err := load(t, strings.ReplaceAll(content, "/run/secrets/tidb-zero.dsn", dsn))
		require.NoError(t, err, name)
		problems := cfg.Validate().Errors
		if name == "config/defaults.yaml" || name == "tidb-graphql.yaml.example" {
			require.Len(t, problems, 1, name)
			assert.Equal(t, "server.auth.allow_anonymous", problems[0].Field)
			continue
		}
		assert.Empty(t, problems, name)
	}
}
