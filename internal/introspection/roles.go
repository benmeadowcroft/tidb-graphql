package introspection

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"tidb-graphql/internal/dbexec"
)

// DiscoverRoles returns roles granted to the current database user.
// It attempts the standard MySQL view first and falls back to TiDB's mysql.role_edges table.
func DiscoverRoles(ctx context.Context, db *sql.DB) ([]string, error) {
	roles, err := discoverFromRoleEdges(ctx, db)
	if err == nil {
		return roles, nil
	}

	slog.Debug("role discovery fallback to information_schema",
		slog.String("error", err.Error()),
	)
	roles, fallbackErr := discoverFromInformationSchema(ctx, db)
	if fallbackErr != nil {
		return nil, fmt.Errorf("role discovery failed: %w", fallbackErr)
	}
	return roles, nil
}

func discoverFromInformationSchema(ctx context.Context, db *sql.DB) ([]string, error) {
	query := `
		SELECT ROLE_NAME
		FROM information_schema.applicable_roles
		WHERE GRANTEE = CURRENT_USER()
		ORDER BY ROLE_NAME
	`

	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = rows.Close()
	}()

	var roles []string
	for rows.Next() {
		var role string
		if err := rows.Scan(&role); err != nil {
			return nil, err
		}
		roles = append(roles, role)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	return roles, nil
}

func discoverFromRoleEdges(ctx context.Context, db *sql.DB) ([]string, error) {
	query := `
		SELECT DISTINCT FROM_USER AS role_name
		FROM mysql.role_edges
		WHERE TO_USER = SUBSTRING_INDEX(CURRENT_USER(), '@', 1)
		  AND TO_HOST = SUBSTRING_INDEX(CURRENT_USER(), '@', -1)
		ORDER BY role_name
	`

	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = rows.Close()
	}()

	var roles []string
	for rows.Next() {
		var role string
		if err := rows.Scan(&role); err != nil {
			return nil, err
		}
		roles = append(roles, role)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	return roles, nil
}

// OwnPrivileges returns which of databases the user has a privilege on without any role, and if there are any, the user's
// own grants. A role can't take these privileges away.
//
// SHOW DATABASES lists a database if any grant applies to it, also one on a table or a column. That leaves to TiDB how
// grants match, and shows grants that SHOW GRANTS doesn't, such as those of another account with the same name.
func OwnPrivileges(ctx context.Context, db *sql.DB, databases []string) (found, grants []string, err error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to acquire connection: %w", err)
	}
	found, grants, err = ownPrivileges(ctx, conn, databases)
	// Its roles are changed, so nothing else may use it. This isn't deferred, because it could wait forever after a panic in
	// the driver. The pool doesn't get the connection back then either.
	return found, grants, errors.Join(err, dbexec.DiscardConn(conn))
}

func ownPrivileges(ctx context.Context, conn *sql.Conn, databases []string) (found, grants []string, err error) {
	if _, err := conn.ExecContext(ctx, "SET ROLE NONE"); err != nil {
		return nil, nil, fmt.Errorf("failed to clear roles: %w", err)
	}
	visible, err := queryStrings(ctx, conn, "SHOW DATABASES")
	if err != nil {
		return nil, nil, fmt.Errorf("failed to list databases: %w", err)
	}
	// TiDB compares names in lower case. strings.EqualFold differs for a few letters, such as İ.
	for i := range visible {
		visible[i] = strings.ToLower(visible[i])
	}
	for _, name := range databases {
		if slices.Contains(visible, strings.ToLower(name)) {
			found = append(found, name)
		}
	}
	if len(found) == 0 {
		return nil, nil, nil
	}
	if grants, err = queryStrings(ctx, conn, "SHOW GRANTS FOR CURRENT_USER()"); err != nil {
		return nil, nil, fmt.Errorf("failed to list grants: %w", err)
	}
	return found, grants, nil
}

func queryStrings(ctx context.Context, conn *sql.Conn, query string) (values []string, err error) {
	rows, err := conn.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var value string
		if err := rows.Scan(&value); err != nil {
			return nil, err
		}
		values = append(values, value)
	}
	return values, rows.Err()
}
