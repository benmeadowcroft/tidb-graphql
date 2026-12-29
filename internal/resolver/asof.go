package resolver

import (
	"context"
	"fmt"
	"time"

	"tidb-graphql/internal/asof"
	"tidb-graphql/internal/dbexec"
	"tidb-graphql/internal/gqlrequest"

	"github.com/graphql-go/graphql"
)

const snapshotRowField = "__snapshot_read"

func asOfDirective() *graphql.Directive {
	return graphql.NewDirective(graphql.DirectiveConfig{
		Name:        asof.DirectiveName,
		Description: "Reads the selected root field subtree from an exact TiDB historical snapshot.",
		Locations:   []string{graphql.DirectiveLocationField},
		Args: graphql.FieldConfigArgument{
			asof.ArgTime: &graphql.ArgumentConfig{
				Type: graphql.DateTime,
			},
			asof.ArgOffsetSeconds: &graphql.ArgumentConfig{
				Type: graphql.Int,
			},
		},
	})
}

func (r *Resolver) withSnapshotContext(p graphql.ResolveParams) (graphql.ResolveParams, error) {
	ctx := p.Context
	if inherited, ok := snapshotReadFromSource(p.Source); ok {
		p.Context = dbexec.WithSnapshotRead(ctx, inherited)
		return p, nil
	}

	parentType := p.Info.ParentType
	if parentType == nil || parentType.Name() != "Query" {
		return p, nil
	}

	spec, err := agreedAsOf(p.Info, snapshotValidationTime(ctx))
	if err != nil {
		return p, err
	}
	if spec == nil {
		return p, nil
	}

	p.Context = dbexec.WithSnapshotRead(ctx, dbexec.SnapshotRead{Time: spec.Time})
	return p, nil
}

// agreedAsOf returns the time that every copy of a field reads at, or nil for the current data. One result can't come
// from two times, so it is an error if the copies differ.
func agreedAsOf(info graphql.ResolveInfo, now time.Time) (*asof.Spec, error) {
	var agreed *asof.Spec
	for i, field := range info.FieldASTs {
		spec, err := asof.ResolveFieldDirective(field, info.VariableValues, now)
		if err != nil {
			return nil, err
		}
		if i == 0 {
			agreed = spec
			continue
		}
		if (spec == nil) != (agreed == nil) || (spec != nil && !spec.Time.Equal(agreed.Time)) {
			return nil, fmt.Errorf("%q is selected more than once with different @asOf times; use an alias for each time", info.FieldName)
		}
	}
	return agreed, nil
}

// resolveNamespace returns the object that the fields of a namespace are read from. It carries the namespace's @asOf
// time to them, as rows do to their relationships.
func (r *Resolver) resolveNamespace(p graphql.ResolveParams) (any, error) {
	p, err := r.withSnapshotContext(p)
	if err != nil {
		return nil, err
	}
	return annotateRowWithSnapshot(p.Context, map[string]any{}), nil
}

func snapshotReadFromSource(source any) (dbexec.SnapshotRead, bool) {
	row, ok := source.(map[string]any)
	if !ok {
		return dbexec.SnapshotRead{}, false
	}
	snapshot, ok := row[snapshotRowField].(dbexec.SnapshotRead)
	return snapshot, ok
}

func annotateRowsWithSnapshot(ctx context.Context, rows []map[string]any) {
	if len(rows) == 0 {
		return
	}
	snapshot, ok := dbexec.SnapshotReadFromContext(ctx)
	if !ok {
		return
	}
	for _, row := range rows {
		if row != nil {
			row[snapshotRowField] = snapshot
		}
	}
}

func annotateRowWithSnapshot(ctx context.Context, row map[string]any) map[string]any {
	if row == nil {
		return nil
	}
	snapshot, ok := dbexec.SnapshotReadFromContext(ctx)
	if !ok {
		return row
	}
	row[snapshotRowField] = snapshot
	return row
}

func snapshotIdentityFromContext(ctx context.Context) string {
	snapshot, ok := dbexec.SnapshotReadFromContext(ctx)
	if !ok {
		return ""
	}
	return snapshot.Identity()
}

func snapshotKeyPart(ctx context.Context) string {
	identity := snapshotIdentityFromContext(ctx)
	if identity == "" {
		return "current"
	}
	return fmt.Sprintf("snapshot:%s", identity)
}

func snapshotValidationTime(ctx context.Context) time.Time {
	if analysis := gqlrequest.AnalysisFromContext(ctx); analysis != nil && !analysis.ValidationTime.IsZero() {
		return analysis.ValidationTime
	}
	return time.Now().UTC()
}
