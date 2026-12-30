//go:build integration
// +build integration

package integration

import (
	"context"
	"database/sql"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidb-graphql/internal/introspection"
	"tidb-graphql/internal/testutil/tidbcloud"
)

// With roles on, the server's user may only have roles on the databases that it serves. TiDB decides what a grant covers.
func TestOwnPrivileges(t *testing.T) {
	requireDisposableTiDB(t)
	db := tidbcloud.NewTestDB(t)
	const shop, second, other, user, role = "own_Shop_é", "own_İ_second", "own_other", "own_privileges", "own_reader"
	cleanUp := []string{"DROP USER IF EXISTS " + user, "DROP ROLE IF EXISTS " + role, "DROP DATABASE IF EXISTS `" + shop + "`", "DROP DATABASE IF EXISTS `" + second + "`", "DROP DATABASE IF EXISTS " + other}
	runSQL(t, db, cleanUp...)
	t.Cleanup(func() { runSQL(t, db, cleanUp...) })
	runSQL(t, db, "CREATE DATABASE `"+shop+"`", "CREATE DATABASE `"+second+"`", "CREATE DATABASE "+other, "CREATE ROLE "+role,
		"CREATE TABLE `"+shop+"`.t (id INT PRIMARY KEY, v INT)", "CREATE TABLE "+other+".t (id INT PRIMARY KEY)", "CREATE TABLE `"+second+"`.t (id INT PRIMARY KEY)",
		"GRANT SELECT ON `"+shop+"`.* TO "+role, "GRANT SELECT ON `"+second+"`.* TO "+role)

	connect := func(t *testing.T) *sql.DB {
		return openPool(t, limitedConnector(t, db, 10*time.Second, func(cfg *mysql.Config) { cfg.User, cfg.Passwd, cfg.DBName = user, "", "" }))
	}
	var client string
	require.NoError(t, db.DB.QueryRow("SELECT SUBSTRING_INDEX(USER(), '@', -1)").Scan(&client))

	type test struct {
		statements []string // {shop} and {second} are the server's databases, and {user} the server's user
		refused    bool     // because of the first database
		second     bool     // because of the second one
	}
	tests := map[string]test{
		"only the role":            {},
		"a default role":           {[]string{"SET DEFAULT ROLE " + role + " TO {user}"}, false, false},
		"the grant in the guide":   {[]string{"GRANT SELECT ON mysql.role_edges TO {user}"}, false, false},
		"another database":         {[]string{"GRANT ALL PRIVILEGES ON " + other + ".* TO {user}"}, false, false},
		"columns":                  {[]string{"GRANT SELECT(id), UPDATE(v) ON {shop}.t TO {user}"}, true, false},
		"name in another case":     {[]string{"GRANT SELECT ON `OWN_SHOP_É`.* TO {user}"}, true, false},
		"table in another case":    {[]string{"GRANT SELECT ON `OWN_SHOP_É`.T TO {user}"}, true, false},
		"wildcard":                 {[]string{"GRANT SELECT ON `own\\_s%`.* TO {user}"}, true, false},
		"wildcard for another one": {[]string{"GRANT SELECT ON `own\\_o%`.* TO {user}"}, false, false},
		"revoked":                  {[]string{"GRANT SELECT ON {shop}.t TO {user}", "REVOKE SELECT ON {shop}.t FROM {user}"}, false, false},
		"dropped table": {[]string{"CREATE TABLE {shop}.gone (id INT)", "GRANT SELECT ON {shop}.gone TO {user}",
			"DROP TABLE {shop}.gone"}, true, false},
	}
	tests["only the second database"] = test{statements: []string{"GRANT SELECT ON {second}.t TO {user}"}, second: true}
	tests["both databases"] = test{[]string{"GRANT SELECT ON {shop}.t TO {user}", "GRANT DELETE ON {second}.* TO {user}"}, true, true}
	for _, privilege := range []string{"SELECT", "INSERT", "UPDATE", "DELETE", "CREATE", "DROP", "ALTER", "INDEX", "EXECUTE", "ALL PRIVILEGES"} {
		tests[privilege+" on everything"] = test{[]string{"GRANT " + privilege + " ON *.* TO {user}"}, true, true}
		if privilege != "EXECUTE" {
			tests[privilege+" on the database"] = test{[]string{"GRANT " + privilege + " ON {shop}.* TO {user}"}, true, false}
			tests[privilege+" on a table"] = test{[]string{"GRANT " + privilege + " ON {shop}.t TO {user}"}, true, false}
		}
	}
	tests["SHOW DATABASES"] = test{[]string{"GRANT SHOW DATABASES ON *.* TO {user}"}, true, true}
	for _, privilege := range []string{"PROCESS", "SUPER", "CREATE USER", "RELOAD", "FILE", "CONFIG", "LOCK TABLES", "ROLE_ADMIN", "RESOURCE_GROUP_ADMIN"} {
		tests[privilege] = test{[]string{"GRANT " + privilege + " ON *.* TO {user}"}, false, false}
	}
	for name, grant := range map[string]string{"database": "SELECT ON {shop}.*", "table": "DELETE ON {shop}.t", "columns": "SELECT(id) ON {shop}.t"} {
		tests["another account's "+name] = test{[]string{"CREATE USER " + user + "@'%'", "GRANT " + grant + " TO " + user + "@'%'"}, true, false}
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			// The user has the client's own host, so that another account with the same name can have any host.
			account := fmt.Sprintf("%s@'%s'", user, client)
			drop := []string{"DROP USER IF EXISTS " + account, "DROP USER IF EXISTS " + user}
			runSQL(t, db, drop...)
			t.Cleanup(func() { runSQL(t, db, drop...) })
			runSQL(t, db, "CREATE USER "+account, "GRANT "+role+" TO "+account)
			for _, statement := range tt.statements {
				runSQL(t, db, strings.NewReplacer("{shop}", "`"+shop+"`", "{second}", "`"+second+"`", "{user}", account).Replace(statement))
			}

			found, grants, err := introspection.OwnPrivileges(context.Background(), connect(t), []string{strings.ToLower(shop), strings.ToLower(second)})
			require.NoError(t, err)
			var want []string
			if tt.refused {
				want = append(want, strings.ToLower(shop))
			}
			if tt.second {
				want = append(want, strings.ToLower(second))
			}
			assert.Equal(t, want, found)
			assert.Equal(t, len(want) > 0, len(grants) > 0)
		})
	}
}

// A default role doesn't count as the user's own, because the role of a request replaces it.
func TestDefaultRoleIsReplaced(t *testing.T) {
	testDB := tidbcloud.NewRoleTestDB(t)
	testDB.LoadSchemaAdmin(t, "../fixtures/role_test_schema.sql")
	testDB.LoadFixturesAdmin(t, "../fixtures/role_test_seed.sql")
	roles := setupTestRoles(t, testDB)
	_, err := testDB.AdminDB.Exec(fmt.Sprintf("SET DEFAULT ROLE `%s` TO %s", roles.admin, runtimeUserForGrant(t, testDB)))
	require.NoError(t, err)
	testDB.RuntimeDB.SetMaxIdleConns(0) // so that each connection starts with the default role
	var current string
	require.NoError(t, testDB.RuntimeDB.QueryRow("SELECT CURRENT_ROLE()").Scan(&current))
	require.Contains(t, current, roles.admin)

	found, _, err := introspection.OwnPrivileges(context.Background(), testDB.RuntimeDB, []string{testDB.DatabaseName})
	require.NoError(t, err)
	assert.Empty(t, found)

	privateKey, publicPath := generateKeypair(t)
	jwksServer := newJWKSServer(t, publicPath, "test-key")
	t.Cleanup(jwksServer.Close)
	server := httptest.NewServer(buildRoleGraphQLHandler(t, testDB, jwksServer.URL, writeOIDCTestCAFile(t, jwksServer), roles.introspection, roles.all))
	t.Cleanup(server.Close)
	token := mintTokenWithRole(t, privateKey, jwksServer.URL, "tidb-graphql", "test-key", time.Now().Add(time.Hour), roles.viewer)
	requireAccessDenied(t, executeGraphQL(t, server.URL, token, `{ auditLogs { nodes { id } } }`))
	requireNoGraphQLErrors(t, executeGraphQL(t, server.URL, token, `{ users { nodes { id } } }`))
}
