package config

import (
	"fmt"
	"os"
	"strings"

	"github.com/spf13/pflag"
	"github.com/spf13/viper"
)

const (
	writeTimeoutKey    = "server.write_timeout" // the old name of the next one
	responseTimeoutKey = "server.response_timeout"
)

// applyOldName gives a setting the value that it has under its old name, unless the new name is used in a place that
// comes first. The order is flags, the environment, then the file. If the old name is used at all, it is set to the same
// value, so that there can be a warning.
func applyOldName(v *viper.Viper, flags *pflag.FlagSet, oldKey, newKey string) error {
	envName := func(key string) string {
		return "TIGQL_" + strings.ToUpper(strings.ReplaceAll(key, ".", "_"))
	}
	plain := func(key string) string { return key }
	winner, oldUsed := "", false
	for _, source := range []struct {
		where string
		name  func(key string) string
		has   func(key string) bool
	}{
		{"flags", func(key string) string { return "--" + key }, flags.Changed},
		// Like viper, ignore an empty variable.
		{"environment", envName, func(key string) bool { return os.Getenv(envName(key)) != "" }},
		{"config file", plain, v.InConfig},
	} {
		hasOld, hasNew := source.has(oldKey), source.has(newKey)
		if hasOld && hasNew {
			return fmt.Errorf("%s and %s are both set in the %s: remove %[1]s, which is the old name", source.name(oldKey), source.name(newKey), source.where)
		}
		oldUsed = oldUsed || hasOld
		switch {
		case winner != "":
		case hasOld:
			winner = oldKey
		case hasNew:
			winner = newKey
		}
	}
	if winner == oldKey {
		v.Set(newKey, v.Get(oldKey))
	}
	if oldUsed {
		// Viper doesn't list a key that is only in the environment, and a value that lost might not be valid.
		v.Set(oldKey, v.Get(newKey))
	}
	return nil
}
