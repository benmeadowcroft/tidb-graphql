package introspection

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDiscoverRoles(t *testing.T) {
	tests := []struct {
		name          string
		setupMock     func(sqlmock.Sqlmock)
		expectedRoles []string
		expectError   bool
	}{
		{
			name: "successful role discovery from mysql.role_edges",
			setupMock: func(mock sqlmock.Sqlmock) {
				rows := sqlmock.NewRows([]string{"role_name"}).
					AddRow("app_admin").
					AddRow("app_analyst").
					AddRow("app_viewer")
				mock.ExpectQuery("SELECT DISTINCT FROM_USER AS role_name FROM mysql.role_edges").
					WillReturnRows(rows)
			},
			expectedRoles: []string{"app_admin", "app_analyst", "app_viewer"},
			expectError:   false,
		},
		{
			name: "no roles granted",
			setupMock: func(mock sqlmock.Sqlmock) {
				rows := sqlmock.NewRows([]string{"role_name"})
				mock.ExpectQuery("SELECT DISTINCT FROM_USER AS role_name FROM mysql.role_edges").
					WillReturnRows(rows)
			},
			expectedRoles: []string{},
			expectError:   false,
		},
		{
			name: "fallback to information_schema when role_edges fails",
			setupMock: func(mock sqlmock.Sqlmock) {
				// First query fails (role_edges not accessible)
				mock.ExpectQuery("SELECT DISTINCT FROM_USER AS role_name FROM mysql.role_edges").
					WillReturnError(sql.ErrNoRows)

				// Second query succeeds (information_schema fallback)
				rows := sqlmock.NewRows([]string{"ROLE_NAME"}).
					AddRow("standard_role")
				mock.ExpectQuery("SELECT ROLE_NAME FROM information_schema.applicable_roles").
					WillReturnRows(rows)
			},
			expectedRoles: []string{"standard_role"},
			expectError:   false,
		},
		{
			name: "both queries fail",
			setupMock: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery("SELECT DISTINCT FROM_USER AS role_name FROM mysql.role_edges").
					WillReturnError(sql.ErrConnDone)
				mock.ExpectQuery("SELECT ROLE_NAME FROM information_schema.applicable_roles").
					WillReturnError(sql.ErrConnDone)
			},
			expectedRoles: nil,
			expectError:   true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatalf("failed to create mock db: %v", err)
			}
			defer db.Close()

			tt.setupMock(mock)

			roles, err := DiscoverRoles(context.Background(), db)

			if tt.expectError {
				if err == nil {
					t.Fatal("expected error but got none")
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if len(roles) != len(tt.expectedRoles) {
				t.Fatalf("expected %d roles, got %d", len(tt.expectedRoles), len(roles))
			}

			for i, expected := range tt.expectedRoles {
				if roles[i] != expected {
					t.Errorf("role[%d]: expected %q, got %q", i, expected, roles[i])
				}
			}

			if err := mock.ExpectationsWereMet(); err != nil {
				t.Errorf("unfulfilled expectations: %v", err)
			}
		})
	}
}

func TestDiscoverFromRoleEdges(t *testing.T) {
	tests := []struct {
		name          string
		setupMock     func(sqlmock.Sqlmock)
		expectedRoles []string
		expectError   bool
	}{
		{
			name: "successful query",
			setupMock: func(mock sqlmock.Sqlmock) {
				rows := sqlmock.NewRows([]string{"role_name"}).
					AddRow("app_admin").
					AddRow("app_analyst")
				mock.ExpectQuery("SELECT DISTINCT FROM_USER AS role_name FROM mysql.role_edges").
					WillReturnRows(rows)
			},
			expectedRoles: []string{"app_admin", "app_analyst"},
			expectError:   false,
		},
		{
			name: "query execution error",
			setupMock: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery("SELECT DISTINCT FROM_USER AS role_name FROM mysql.role_edges").
					WillReturnError(sql.ErrNoRows)
			},
			expectedRoles: nil,
			expectError:   true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatalf("failed to create mock db: %v", err)
			}
			defer db.Close()

			tt.setupMock(mock)

			roles, err := discoverFromRoleEdges(context.Background(), db)

			if tt.expectError {
				if err == nil {
					t.Fatal("expected error but got none")
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if len(roles) != len(tt.expectedRoles) {
				t.Fatalf("expected %d roles, got %d", len(tt.expectedRoles), len(roles))
			}

			for i, expected := range tt.expectedRoles {
				if roles[i] != expected {
					t.Errorf("role[%d]: expected %q, got %q", i, expected, roles[i])
				}
			}

			if err := mock.ExpectationsWereMet(); err != nil {
				t.Errorf("unfulfilled expectations: %v", err)
			}
		})
	}
}

func TestDiscoverFromInformationSchema(t *testing.T) {
	tests := []struct {
		name          string
		setupMock     func(sqlmock.Sqlmock)
		expectedRoles []string
		expectError   bool
	}{
		{
			name: "successful query",
			setupMock: func(mock sqlmock.Sqlmock) {
				rows := sqlmock.NewRows([]string{"ROLE_NAME"}).
					AddRow("role1").
					AddRow("role2")
				mock.ExpectQuery("SELECT ROLE_NAME FROM information_schema.applicable_roles").
					WillReturnRows(rows)
			},
			expectedRoles: []string{"role1", "role2"},
			expectError:   false,
		},
		{
			name: "empty result",
			setupMock: func(mock sqlmock.Sqlmock) {
				rows := sqlmock.NewRows([]string{"ROLE_NAME"})
				mock.ExpectQuery("SELECT ROLE_NAME FROM information_schema.applicable_roles").
					WillReturnRows(rows)
			},
			expectedRoles: []string{},
			expectError:   false,
		},
		{
			name: "query error",
			setupMock: func(mock sqlmock.Sqlmock) {
				mock.ExpectQuery("SELECT ROLE_NAME FROM information_schema.applicable_roles").
					WillReturnError(sql.ErrConnDone)
			},
			expectedRoles: nil,
			expectError:   true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatalf("failed to create mock db: %v", err)
			}
			defer db.Close()

			tt.setupMock(mock)

			roles, err := discoverFromInformationSchema(context.Background(), db)

			if tt.expectError {
				if err == nil {
					t.Fatal("expected error but got none")
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if len(roles) != len(tt.expectedRoles) {
				t.Fatalf("expected %d roles, got %d", len(tt.expectedRoles), len(roles))
			}

			for i, expected := range tt.expectedRoles {
				if roles[i] != expected {
					t.Errorf("role[%d]: expected %q, got %q", i, expected, roles[i])
				}
			}

			if err := mock.ExpectationsWereMet(); err != nil {
				t.Errorf("unfulfilled expectations: %v", err)
			}
		})
	}
}

func TestOwnPrivileges(t *testing.T) {
	failed := errors.New("failed")
	databases := func(names ...string) *sqlmock.Rows {
		rows := sqlmock.NewRows([]string{"Database"})
		for _, name := range names {
			rows.AddRow(name)
		}
		return rows
	}
	grants := sqlmock.NewRows([]string{"Grants"}).AddRow("GRANT USAGE ON *.* TO 'u'@'%'").AddRow("GRANT SELECT ON `shop`.`t` TO 'u'@'%'")
	for name, tt := range map[string]struct {
		expect func(sqlmock.Sqlmock)
		found  []string
		err    string
	}{
		"roles only": {expect: func(m sqlmock.Sqlmock) {
			m.ExpectExec("SET ROLE NONE").WillReturnResult(sqlmock.NewResult(0, 0))
			m.ExpectQuery("SHOW DATABASES").WillReturnRows(databases("INFORMATION_SCHEMA", "mysql", "shopping"))
		}},
		"own privileges": {found: []string{"Shop", "café", "i"}, expect: func(m sqlmock.Sqlmock) {
			m.ExpectExec("SET ROLE NONE").WillReturnResult(sqlmock.NewResult(0, 0))
			m.ExpectQuery("SHOW DATABASES").WillReturnRows(databases("CAFÉ", "INFORMATION_SCHEMA", "shop", "İ"))
			m.ExpectQuery("SHOW GRANTS FOR CURRENT_USER()").WillReturnRows(grants)
		}},
		"roles can't be cleared": {err: "failed to clear roles", expect: func(m sqlmock.Sqlmock) {
			m.ExpectExec("SET ROLE NONE").WillReturnError(failed)
		}},
		"no list": {err: "failed to list databases", expect: func(m sqlmock.Sqlmock) {
			m.ExpectExec("SET ROLE NONE").WillReturnResult(sqlmock.NewResult(0, 0))
			m.ExpectQuery("SHOW DATABASES").WillReturnError(failed)
		}},
		"list ends early": {err: "failed to list databases", expect: func(m sqlmock.Sqlmock) {
			m.ExpectExec("SET ROLE NONE").WillReturnResult(sqlmock.NewResult(0, 0))
			m.ExpectQuery("SHOW DATABASES").WillReturnRows(databases("INFORMATION_SCHEMA", "mysql").RowError(1, failed))
		}},
		"no grants": {err: "failed to list grants", expect: func(m sqlmock.Sqlmock) {
			m.ExpectExec("SET ROLE NONE").WillReturnResult(sqlmock.NewResult(0, 0))
			m.ExpectQuery("SHOW DATABASES").WillReturnRows(databases("shop"))
			m.ExpectQuery("SHOW GRANTS FOR CURRENT_USER()").WillReturnError(failed)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			defer db.Close()
			tt.expect(mock)
			mock.ExpectClose() // The connection isn't used again.

			found, grants, err := OwnPrivileges(context.Background(), db, []string{"Shop", "other", "café", "i"})
			if tt.err != "" {
				require.ErrorIs(t, err, failed)
				require.ErrorContains(t, err, tt.err)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tt.found, found)
			assert.Equal(t, len(tt.found) > 0, len(grants) == 2)
			assert.Zero(t, db.Stats().OpenConnections)
			assert.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

// A panic is passed on, and the connection stays out of the pool.
func TestOwnPrivilegesPanic(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherFunc(func(_, actual string) error {
		if actual == "SHOW DATABASES" {
			panic("driver")
		}
		return nil
	})))
	require.NoError(t, err)
	defer db.Close()
	mock.ExpectExec("SET ROLE NONE").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery("SHOW DATABASES")

	recovered := make(chan any, 1)
	go func() {
		defer func() { recovered <- recover() }()
		_, _, _ = OwnPrivileges(context.Background(), db, []string{"shop"})
	}()
	select {
	case got := <-recovered:
		assert.Equal(t, "driver", got)
	case <-time.After(5 * time.Second):
		t.Fatal("the check waits forever")
	}
	assert.Zero(t, db.Stats().Idle)
}

func TestOwnPrivilegesTimeout(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer db.Close()
	mock.ExpectExec("SET ROLE NONE").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery("SHOW DATABASES").WillDelayFor(time.Minute).WillReturnRows(sqlmock.NewRows([]string{"Database"}))
	mock.ExpectClose()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, _, err = OwnPrivileges(ctx, db, []string{"shop"})
	require.ErrorContains(t, err, "failed to list databases")
	assert.Zero(t, db.Stats().OpenConnections)
	assert.NoError(t, mock.ExpectationsWereMet())
}
