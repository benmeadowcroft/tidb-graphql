package config

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/spf13/pflag"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestResponseTimeoutNames(t *testing.T) {
	// Each place has values for the old name and the new one. Without either, it isn't set there.
	type names struct{ old, new string }
	for _, tt := range []struct {
		name            string
		file, env, flag names
		want            time.Duration
		warns           bool
		fails           string
	}{
		{name: "default", want: 15 * time.Second},
		{name: "new in the file", file: names{new: "1s"}, want: time.Second},
		{name: "new in the environment", env: names{new: "1s"}, want: time.Second},
		{name: "new as a flag", flag: names{new: "1s"}, want: time.Second},
		{name: "old in the file", file: names{old: "1s"}, want: time.Second, warns: true},
		{name: "old in the environment", env: names{old: "1s"}, want: time.Second, warns: true},
		{name: "old as a flag", flag: names{old: "1s"}, want: time.Second, warns: true},
		{name: "old everywhere", file: names{old: "1s"}, env: names{old: "2s"}, flag: names{old: "3s"}, want: 3 * time.Second, warns: true},

		{name: "0 in the file", file: names{old: "0"}, warns: true},
		{name: "0 in the environment", env: names{old: "0"}, warns: true},
		{name: "0 as a flag", flag: names{old: "0"}, warns: true},
		{name: "0 comes first", file: names{new: "1s"}, env: names{old: "0"}, warns: true},

		{name: "old environment, new file", file: names{new: "1s"}, env: names{old: "2s"}, want: 2 * time.Second, warns: true},
		{name: "new environment, old file", file: names{old: "1s"}, env: names{new: "2s"}, want: 2 * time.Second, warns: true},
		{name: "old flag, new environment", env: names{new: "1s"}, flag: names{old: "2s"}, want: 2 * time.Second, warns: true},
		{name: "new flag, old environment", env: names{old: "1s"}, flag: names{new: "2s"}, want: 2 * time.Second, warns: true},
		{name: "new flag, old everywhere else", file: names{old: "3s"}, env: names{old: "1s"}, flag: names{new: "2s"}, want: 2 * time.Second, warns: true},
		{name: "old, new, old", file: names{old: "3s"}, env: names{new: "1s"}, flag: names{old: "2s"}, want: 2 * time.Second, warns: true},

		{name: "bad old value that loses", file: names{old: "soon"}, env: names{new: "2s"}, want: 2 * time.Second, warns: true},

		{name: "both in the file", file: names{"1s", "2s"}, fails: "server.write_timeout and server.response_timeout are both set in the config file: remove server.write_timeout, which is the old name"},
		{name: "both in the environment", env: names{"1s", "1s"}, fails: "TIGQL_SERVER_WRITE_TIMEOUT and TIGQL_SERVER_RESPONSE_TIMEOUT are both set in the environment: remove TIGQL_SERVER_WRITE_TIMEOUT, which is the old name"},
		{name: "both as flags", flag: names{"0", "1s"}, fails: "--server.write_timeout and --server.response_timeout are both set in the flags: remove --server.write_timeout, which is the old name"},
		{name: "both in a place that doesn't win", file: names{"1s", "2s"}, env: names{new: "3s"}, fails: "in the config file"},
		{name: "not a duration", env: names{old: "soon"}, fails: "soon"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			v := viper.New()
			setDefaults(v)
			v.SetConfigType("yaml")
			file := "server:\n  port: 8080\n"
			flags := pflag.NewFlagSet("", pflag.ContinueOnError)
			flags.Duration(writeTimeoutKey, 0, "")
			flags.Duration(responseTimeoutKey, 0, "")
			for key, values := range map[string][3]string{
				"write_timeout":    {tt.file.old, tt.env.old, tt.flag.old},
				"response_timeout": {tt.file.new, tt.env.new, tt.flag.new},
			} {
				if values[0] != "" {
					file += "  " + key + ": " + values[0] + "\n"
				}
				t.Setenv("TIGQL_SERVER_"+strings.ToUpper(key), values[1]) // an empty one is as good as none
				if values[2] != "" {
					require.NoError(t, flags.Set("server."+key, values[2]))
				}
			}
			require.NoError(t, v.ReadConfig(strings.NewReader(file)))
			v.SetEnvPrefix("TIGQL")
			v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
			v.AutomaticEnv()
			flags.Visit(func(f *pflag.Flag) { v.Set(f.Name, f.Value.String()) })

			err := applyOldName(v, flags, writeTimeoutKey, responseTimeoutKey)
			var cfg *Config
			if err == nil {
				cfg, err = unmarshal(v)
			}
			if tt.fails != "" {
				require.ErrorContains(t, err, tt.fails)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, cfg.Server.ResponseTimeout)
			warned := slices.ContainsFunc(cfg.Validate().Warnings, func(w ValidationWarning) bool { return w.Field == writeTimeoutKey })
			assert.Equal(t, tt.warns, warned)
			if tt.warns {
				assert.Equal(t, tt.want, *cfg.Server.OldWriteTimeout)
			}
		})
	}
}
