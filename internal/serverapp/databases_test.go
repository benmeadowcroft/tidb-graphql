package serverapp

import (
	"context"
	"reflect"
	"testing"
	"time"

	"tidb-graphql/internal/config"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewConnectors(t *testing.T) {
	plain, err := mysql.NewConnector(mysql.NewConfig())
	require.NoError(t, err)
	for _, roles := range []bool{false, true} {
		cfg := &config.Config{Database: config.DatabaseConfig{Host: "db", Port: 4000, User: "u", Password: "p@ss/w:rd", Database: "shop"}}
		cfg.Server.Auth.DBRoleEnabled = roles
		cfg.Server.GraphQLTimeout = 10 * time.Second
		requests, schema, err := newConnectors(cfg)
		require.NoError(t, err)
		assert.NotEqual(t, reflect.TypeOf(plain), reflect.TypeOf(requests))
		assert.IsType(t, plain, schema)
		limited := schema

		cfg.Server.GraphQLTimeout = 0
		requests, schema, err = newConnectors(cfg)
		require.NoError(t, err)
		assert.Equal(t, schema, requests, "0 adds no limits")
		assert.Equal(t, limited, schema, "the limits for requests don't change the other pool")
	}
}

func TestCloseDatabases(t *testing.T) {
	for _, instrumented := range []bool{false, true} {
		cfg := &config.Config{Database: config.DatabaseConfig{Host: "db", Port: 4000, User: "u", Database: "shop"}}
		cfg.Observability.TracingEnabled = instrumented
		dbs, err := connectDB(cfg, testLogger())
		require.NoError(t, err)
		require.NoError(t, dbs.close())
		assert.EqualError(t, dbs.requests.PingContext(context.Background()), "sql: database is closed")
		assert.EqualError(t, dbs.schema.PingContext(context.Background()), "sql: database is closed")
	}
}
