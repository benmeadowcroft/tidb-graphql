package resolver

import (
	"fmt"

	"tidb-graphql/internal/gqlcost"
	"tidb-graphql/internal/introspection"
	"tidb-graphql/internal/naming"
	"tidb-graphql/internal/schemanaming"
	"tidb-graphql/internal/sqltype"
	"tidb-graphql/internal/tablekey"

	"github.com/graphql-go/graphql"
)

func (r *Resolver) applyNaming() {
	if r.dbSchema == nil {
		return
	}
	namingConfig := r.singularNamer.Config()
	namespaceMap := map[string]string(nil)
	if r.namespacedRoot {
		namespaceMap = r.namespaceMap
	}
	schemanaming.ApplyWithNamespaces(r.dbSchema, naming.New(namingConfig, nil), namespaceMap, nil)
}

func (r *Resolver) singularQueryName(table introspection.Table) string {
	key := table.MapKey()
	r.mu.RLock()
	if cached, ok := r.singularQueryCache[key]; ok {
		r.mu.RUnlock()
		return cached
	}
	r.mu.RUnlock()

	name := introspection.GraphQLSingleQueryName(table)

	r.mu.Lock()
	if cached, ok := r.singularQueryCache[key]; ok {
		r.mu.Unlock()
		return cached
	}
	r.singularQueryCache[key] = name
	r.mu.Unlock()

	return name
}

func (r *Resolver) singularTypeName(table introspection.Table) string {
	key := table.MapKey()
	r.mu.RLock()
	if cached, ok := r.singularTypeCache[key]; ok {
		r.mu.RUnlock()
		return cached
	}
	r.mu.RUnlock()

	name := introspection.GraphQLSingleTypeName(table)

	r.mu.Lock()
	if cached, ok := r.singularTypeCache[key]; ok {
		r.mu.Unlock()
		return cached
	}
	r.singularTypeCache[key] = name
	r.mu.Unlock()

	return name
}

// addTableQueries adds the queries for a table to the fields of the query type called owner.
func (r *Resolver) addTableQueries(owner string, fields graphql.Fields, table introspection.Table) graphql.Fields {
	if r.dbSchema != nil {
		if jc, ok := r.junctionConfigForTable(table); ok && jc.Type == introspection.JunctionTypePure {
			return fields
		}
	}

	// Create the GraphQL type for this table
	tableType := r.buildGraphQLType(table)

	fieldName := introspection.GraphQLQueryName(table)

	// Primary key query (supports both single and composite primary keys)
	// Uses singular name (e.g., "user" not "user_by_pk") for cleaner API
	pkCols := introspection.PrimaryKeyColumns(table)
	if len(pkCols) > 0 {
		pkFieldName := r.singularQueryName(table)
		r.addPrimaryKeyQuery(owner, fields, table, tableType, pkFieldName, pkCols)
		r.addPrimaryKeyUniqueLookup(owner, fields, table, tableType, pkFieldName, pkCols)
	} else if table.UnusableKey {
		// Keep the names of the fields that are left out, because a vector search that got one would change what the field means.
		// BuildGraphQLSchema drops the empty fields.
		fields[r.singularQueryName(table)] = nil
		fields[fieldName] = nil
	}

	// Unique key queries
	r.addUniqueKeyQueries(owner, fields, table, tableType, r.singularQueryName(table))

	// Root collection query (connection shape, only for tables with primary keys).
	if len(pkCols) > 0 {
		connectionType := r.buildConnectionType(table, tableType)
		r.countAsList(owner, fieldName)
		fields[fieldName] = &graphql.Field{
			Type:    graphql.NewNonNull(connectionType),
			Args:    r.connectionFieldArgs(table),
			Resolve: r.makeConnectionResolver(table),
		}
	}

	r.addVectorSearchQueries(owner, fields, table, tableType, pkCols)

	return fields
}

// addSingleRowQuery adds a query field that returns a single row based on the given columns.
// Used for primary key and unique key lookups.
func (r *Resolver) addSingleRowQuery(owner string, fields graphql.Fields, table introspection.Table, tableType *graphql.Object, queryName string, cols []introspection.Column) {
	args := graphql.FieldConfigArgument{}
	for i := range cols {
		col := &cols[i]
		argName := introspection.GraphQLFieldName(*col)
		argType := r.mapColumnTypeToGraphQL(table, col)
		args[argName] = &graphql.ArgumentConfig{
			Type: graphql.NewNonNull(argType),
		}
	}

	r.countAs(gqlcost.Row, owner, queryName)
	fields[queryName] = &graphql.Field{
		Type:    tableType,
		Args:    args,
		Resolve: r.makeSingleRowResolver(table),
	}
}

// addPrimaryKeyQuery adds a query field that returns a single row by global node ID.
func (r *Resolver) addPrimaryKeyQuery(owner string, fields graphql.Fields, table introspection.Table, tableType *graphql.Object, queryName string, pkCols []introspection.Column) {
	r.countAs(gqlcost.Row, owner, queryName)
	fields[queryName] = &graphql.Field{
		Type: tableType,
		Args: graphql.FieldConfigArgument{
			"id": &graphql.ArgumentConfig{
				Type: graphql.NewNonNull(graphql.ID),
			},
		},
		Resolve: r.makePrimaryKeyResolver(table, pkCols),
	}
}

// addPrimaryKeyUniqueLookup adds a unique-key style lookup for raw primary key fields.
func (r *Resolver) addPrimaryKeyUniqueLookup(owner string, fields graphql.Fields, table introspection.Table, tableType *graphql.Object, baseName string, pkCols []introspection.Column) {
	if len(pkCols) == 0 {
		return
	}
	queryName := baseName + "_by"
	for _, col := range pkCols {
		queryName += "_" + introspection.GraphQLFieldName(col)
	}
	r.addSingleRowQuery(owner, fields, table, tableType, queryName, pkCols)
}

// addUniqueKeyQueries adds resolver fields for unique index lookups
func (r *Resolver) addUniqueKeyQueries(owner string, fields graphql.Fields, table introspection.Table, tableType *graphql.Object, fieldName string) {
	// Get column map for type lookup
	colMap := make(map[string]*introspection.Column)
	for i := range table.Columns {
		colMap[table.Columns[i].Name] = &table.Columns[i]
	}

	// Iterate through all unique indexes
	for _, idx := range table.Indexes {
		if !idx.IsLookupKey() {
			continue
		}

		// Collect columns for this index
		var cols []introspection.Column
		queryName := fieldName + "_by"
		for _, colName := range idx.Columns {
			col, exists := colMap[colName]
			if !exists {
				continue
			}
			cols = append(cols, *col)
			queryName += "_" + introspection.GraphQLFieldName(*col)
		}

		if len(cols) > 0 {
			r.addSingleRowQuery(owner, fields, table, tableType, queryName, cols)
		}
	}
}

func (r *Resolver) addVectorSearchQueries(owner string, fields graphql.Fields, table introspection.Table, tableType *graphql.Object, pkCols []introspection.Column) {
	if len(pkCols) == 0 && !table.UnusableKey {
		return
	}
	vectorColumns := introspection.VectorColumns(table)
	if len(vectorColumns) == 0 {
		return
	}

	r.mu.RLock()
	cfg := r.vectorSearch
	r.mu.RUnlock()

	for _, vectorCol := range vectorColumns {
		if cfg.RequireIndex && !introspection.HasVectorIndexForColumn(table, vectorCol.Name) {
			continue
		}

		fieldName := uniqueRootFieldName(fields, r.vectorSearchFieldName(table, vectorCol))
		if table.UnusableKey {
			// Keep the name, as in addTableQueries.
			fields[fieldName] = nil
			continue
		}
		connType := r.buildVectorConnectionType(table, vectorCol, tableType)

		args := graphql.FieldConfigArgument{
			"metric": &graphql.ArgumentConfig{
				Type: r.vectorDistanceMetricEnum(),
			},
			"first": &graphql.ArgumentConfig{
				Type: r.nonNegativeIntScalar(),
			},
			"after": &graphql.ArgumentConfig{
				Type: graphql.String,
			},
		}
		if introspection.IsAutoEmbeddingVectorColumn(vectorCol) {
			args["vector"] = &graphql.ArgumentConfig{
				Type: r.vectorScalar(),
			}
			args["queryText"] = &graphql.ArgumentConfig{
				Type: graphql.String,
			}
		} else {
			args["vector"] = &graphql.ArgumentConfig{
				Type: graphql.NewNonNull(r.vectorScalar()),
			}
		}
		if whereInput := r.whereInput(table); whereInput != nil {
			args["where"] = &graphql.ArgumentConfig{
				Type: whereInput,
			}
		}

		r.countAsVectorList(owner, fieldName, cfg)
		fields[fieldName] = &graphql.Field{
			Type:    graphql.NewNonNull(connType),
			Args:    args,
			Resolve: r.makeVectorConnectionResolver(table, vectorCol, cfg),
		}
	}
}

func (r *Resolver) vectorSearchFieldName(table introspection.Table, vectorCol introspection.Column) string {
	tablePart := r.singularNamer.ToGraphQLTypeName(introspection.GraphQLQueryName(table))
	columnPart := r.singularNamer.ToGraphQLTypeName(introspection.GraphQLFieldName(vectorCol))
	return "search" + tablePart + "By" + columnPart + "Vector"
}

func uniqueRootFieldName(fields graphql.Fields, base string) string {
	if _, exists := fields[base]; !exists {
		return base
	}
	for i := 2; ; i++ {
		candidate := fmt.Sprintf("%s%d", base, i)
		if _, exists := fields[candidate]; !exists {
			return candidate
		}
	}
}

func (r *Resolver) buildGraphQLType(table introspection.Table) *graphql.Object {
	typeName := introspection.GraphQLTypeName(table)

	// Check cache first
	r.mu.RLock()
	cached, ok := r.typeCache[typeName]
	r.mu.RUnlock()
	if ok {
		return cached
	}

	interfaces := []*graphql.Interface{}
	if len(introspection.PrimaryKeyColumns(table)) > 0 {
		interfaces = append(interfaces, r.nodeInterfaceType())
	}

	// Create type with FieldsThunk for lazy field initialization
	// This prevents circular reference issues
	objType := graphql.NewObject(graphql.ObjectConfig{
		Name:        typeName,
		Description: table.Comment,
		Fields: graphql.FieldsThunk(func() graphql.Fields {
			return r.buildFieldsForTable(table)
		}),
		Interfaces: interfaces,
	})

	// Cache immediately before building fields (important for circular refs)
	r.mu.Lock()
	if cached, ok := r.typeCache[typeName]; ok {
		r.mu.Unlock()
		return cached
	}
	r.typeCache[typeName] = objType
	r.mu.Unlock()

	return objType
}

// buildFieldsForTable builds the GraphQL fields for a table (called lazily by FieldsThunk)
func (r *Resolver) buildFieldsForTable(table introspection.Table) graphql.Fields {
	typeName := introspection.GraphQLTypeName(table)
	fields := graphql.Fields{}

	// Add scalar fields from columns
	for _, col := range table.Columns {
		// The node ID isn't offered without a usable key. No column gets its name, because that would change what the field means.
		if table.UnusableKey && introspection.GraphQLFieldName(col) == "id" {
			continue
		}
		fieldType := r.mapColumnTypeToGraphQL(table, &col)
		if !col.IsNullable {
			fieldType = graphql.NewNonNull(fieldType)
		}

		field := &graphql.Field{
			Type:        fieldType,
			Description: col.Comment,
		}
		if introspection.EffectiveGraphQLType(col) == sqltype.TypeUUID {
			field.Resolve = r.uuidColumnResolver(col)
		}
		if introspection.EffectiveGraphQLType(col) == sqltype.TypeSet {
			field.Resolve = setColumnResolver(col)
		}
		r.countAs(gqlcost.Value, typeName, introspection.GraphQLFieldName(col))
		fields[introspection.GraphQLFieldName(col)] = field
	}

	pkCols := introspection.PrimaryKeyColumns(table)
	if len(pkCols) > 0 {
		r.countAs(gqlcost.Value, typeName, "id")
		fields["id"] = &graphql.Field{
			Type:    graphql.NewNonNull(graphql.ID),
			Resolve: r.makeNodeIDResolver(table, pkCols),
		}
	}

	// Add relationship fields
	for _, rel := range table.Relationships {
		if rel.IsManyToOne {
			// Many-to-one: returns single object
			relatedTable, err := r.findRelationshipRemoteTable(rel)
			if err != nil {
				// Log error but continue - this shouldn't happen if schema was built correctly
				// The error will be caught at query time instead
				continue
			}
			relatedType := r.buildGraphQLType(relatedTable)

			// Keep many-to-one fields nullable even when FK is NOT NULL.
			// Row-level/table-level security can hide the related row; non-null would
			// bubble errors and null out parent objects/lists.
			r.countAs(gqlcost.Row, typeName, rel.GraphQLFieldName)
			fields[rel.GraphQLFieldName] = &graphql.Field{
				Type:    relatedType,
				Resolve: r.makeManyToOneResolver(table, rel),
			}
		} else if rel.IsOneToMany {
			// One-to-many: returns connection (only when related table has PK)
			relatedTable, err := r.findRelationshipRemoteTable(rel)
			if err != nil {
				// Log error but continue - this shouldn't happen if schema was built correctly
				// The error will be caught at query time instead
				continue
			}
			relatedType := r.buildGraphQLType(relatedTable)
			relPKCols := introspection.PrimaryKeyColumns(relatedTable)
			if len(relPKCols) > 0 {
				connType := r.buildConnectionType(relatedTable, relatedType)
				r.addRelConnectionField(typeName, fields, rel.GraphQLFieldName, connType, r.connectionFieldArgs(relatedTable), r.makeOneToManyConnectionResolver(table, rel))
			}
		} else if rel.IsManyToMany {
			// Many-to-many through pure junction: returns connection (only when related table has PK)
			relatedTable, err := r.findRelationshipRemoteTable(rel)
			if err != nil {
				continue
			}
			relatedType := r.buildGraphQLType(relatedTable)
			relPKCols := introspection.PrimaryKeyColumns(relatedTable)
			if len(relPKCols) > 0 {
				connType := r.buildConnectionType(relatedTable, relatedType)
				r.addRelConnectionField(typeName, fields, rel.GraphQLFieldName, connType, r.connectionFieldArgs(relatedTable), r.makeManyToManyConnectionResolver(table, rel))
			}
		} else if rel.IsEdgeList {
			// Edge list through attribute junction: returns connection (only when junction table has PK)
			junctionTable, err := r.findRelationshipJunctionTable(rel)
			if err != nil {
				continue
			}
			edgeType := r.buildGraphQLType(junctionTable)
			relPKCols := introspection.PrimaryKeyColumns(junctionTable)
			if len(relPKCols) > 0 {
				connType := r.buildConnectionType(junctionTable, edgeType)
				r.addRelConnectionField(typeName, fields, rel.GraphQLFieldName, connType, r.connectionFieldArgs(junctionTable), r.makeEdgeListConnectionResolver(table, rel))
			}
		}
	}

	return fields
}

func (r *Resolver) addRelConnectionField(owner string, fields graphql.Fields, name string, connType *graphql.Object, args graphql.FieldConfigArgument, resolve graphql.FieldResolveFn) {
	r.countAsList(owner, name)
	fields[name] = &graphql.Field{
		Type:    graphql.NewNonNull(connType),
		Args:    args,
		Resolve: resolve,
	}
}

func (r *Resolver) connectionFieldArgs(table introspection.Table) graphql.FieldConfigArgument {
	args := graphql.FieldConfigArgument{
		"first": &graphql.ArgumentConfig{
			Type: r.nonNegativeIntScalar(),
		},
		"after": &graphql.ArgumentConfig{
			Type: graphql.String,
		},
		"last": &graphql.ArgumentConfig{
			Type: r.nonNegativeIntScalar(),
		},
		"before": &graphql.ArgumentConfig{
			Type: graphql.String,
		},
	}

	if orderByArgType := r.orderByArgType(table); orderByArgType != nil {
		args["orderBy"] = &graphql.ArgumentConfig{
			Type: orderByArgType,
		}
		args["orderByPolicy"] = &graphql.ArgumentConfig{
			Type: r.orderByPolicyEnum(),
		}
	}
	if whereInput := r.whereInput(table); whereInput != nil {
		args["where"] = &graphql.ArgumentConfig{
			Type: whereInput,
		}
	}
	return args
}

// findTable finds a table by bare name. In single-database mode this is
// unambiguous. In multi-database mode, prefer findTableByKey when the fully-
// qualified key is available.
func (r *Resolver) findTable(tableName string) (introspection.Table, error) {
	if r.tableIndex != nil {
		if t, ok := r.tableIndex[tableName]; ok {
			return *t, nil
		}
	}
	// Fallback to linear scan (handles zero-Key tables or stale index)
	for _, table := range r.dbSchema.Tables {
		if table.Name == tableName {
			return table, nil
		}
	}
	return introspection.Table{}, fmt.Errorf("table not found: %s", tableName)
}

// findTableByKey finds a table by its fully-qualified TableKey.MapKey(). This
// is the preferred lookup in multi-database mode where bare table names may
// collide across databases.
func (r *Resolver) findTableByKey(key tablekey.TableKey) (introspection.Table, error) {
	if t, ok := r.tableIndex[key.MapKey()]; ok {
		return *t, nil
	}
	for _, table := range r.dbSchema.Tables {
		if table.Key.Matches(key) {
			return table, nil
		}
	}
	return introspection.Table{}, fmt.Errorf("table not found: %s", key.MapKey())
}

func (r *Resolver) findRelationshipRemoteTable(rel introspection.Relationship) (introspection.Table, error) {
	if !rel.RemoteTableKey.IsZero() {
		return r.findTableByKey(rel.RemoteTableKey)
	}
	return r.findTable(rel.RemoteTable)
}

func (r *Resolver) findRelationshipJunctionTable(rel introspection.Relationship) (introspection.Table, error) {
	if !rel.JunctionTableKey.IsZero() {
		return r.findTableByKey(rel.JunctionTableKey)
	}
	return r.findTable(rel.JunctionTable)
}

func (r *Resolver) junctionConfigForTable(table introspection.Table) (introspection.JunctionConfig, bool) {
	if r.dbSchema == nil {
		return introspection.JunctionConfig{}, false
	}
	if jc, ok := r.dbSchema.Junctions[table.MapKey()]; ok {
		return jc, true
	}
	if jc, ok := r.dbSchema.Junctions[table.Name]; ok {
		return jc, true
	}
	return introspection.JunctionConfig{}, false
}

// buildAggregateFieldsType creates the aggregate fields container.
// Example: EmployeeAggregateFields { count: Int!, avg: EmployeeAvgFields, ... }
func (r *Resolver) buildAggregateFieldsType(table introspection.Table) *graphql.Object {
	typeName := introspection.GraphQLTypeName(table) + "AggregateFields"

	r.mu.RLock()
	if cached, ok := r.aggregateCache[typeName]; ok {
		r.mu.RUnlock()
		return cached
	}
	r.mu.RUnlock()

	fields := graphql.Fields{
		"count": &graphql.Field{
			Type: graphql.NewNonNull(graphql.Int),
		},
	}

	// Add avg/sum fields if table has numeric columns
	numericCols := introspection.NumericColumns(table)
	if len(numericCols) > 0 {
		fields["avg"] = &graphql.Field{
			Type: r.buildNumericAggregateFieldsType(table, "Avg"),
		}
		fields["sum"] = &graphql.Field{
			Type: r.buildNumericAggregateFieldsType(table, "Sum"),
		}
	}

	// Add min/max fields for comparable columns
	comparableCols := introspection.ComparableColumns(table)
	if len(comparableCols) > 0 {
		fields["countDistinct"] = &graphql.Field{
			Type: r.buildCountDistinctFieldsType(table),
		}
		fields["min"] = &graphql.Field{
			Type: r.buildComparableAggregateFieldsType(table, "Min"),
		}
		fields["max"] = &graphql.Field{
			Type: r.buildComparableAggregateFieldsType(table, "Max"),
		}
	}

	r.countAllAs(gqlcost.Plain, typeName, fields)
	objType := graphql.NewObject(graphql.ObjectConfig{
		Name:   typeName,
		Fields: fields,
	})

	r.mu.Lock()
	if cached, ok := r.aggregateCache[typeName]; ok {
		r.mu.Unlock()
		return cached
	}
	r.aggregateCache[typeName] = objType
	r.mu.Unlock()

	return objType
}

// buildNumericAggregateFieldsType creates fields for avg/sum operations.
// Example: EmployeeAvgFields { salary: Float, age: Float }
func (r *Resolver) buildNumericAggregateFieldsType(table introspection.Table, suffix string) *graphql.Object {
	typeName := introspection.GraphQLTypeName(table) + suffix + "Fields"

	r.mu.RLock()
	if cached, ok := r.aggregateCache[typeName]; ok {
		r.mu.RUnlock()
		return cached
	}
	r.mu.RUnlock()

	fields := graphql.Fields{}
	for _, col := range introspection.NumericColumns(table) {
		fieldName := introspection.GraphQLFieldName(col)
		fields[fieldName] = &graphql.Field{
			Type: graphql.Float, // AVG/SUM always returns Float
		}
	}

	r.countAllAs(gqlcost.Plain, typeName, fields)
	objType := graphql.NewObject(graphql.ObjectConfig{
		Name:   typeName,
		Fields: fields,
	})

	r.mu.Lock()
	if cached, ok := r.aggregateCache[typeName]; ok {
		r.mu.Unlock()
		return cached
	}
	r.aggregateCache[typeName] = objType
	r.mu.Unlock()

	return objType
}

// buildComparableAggregateFieldsType creates fields for min/max operations.
// Example: EmployeeMinFields { salary: Float, name: String, hireDate: String }
func (r *Resolver) buildComparableAggregateFieldsType(table introspection.Table, suffix string) *graphql.Object {
	typeName := introspection.GraphQLTypeName(table) + suffix + "Fields"

	r.mu.RLock()
	if cached, ok := r.aggregateCache[typeName]; ok {
		r.mu.RUnlock()
		return cached
	}
	r.mu.RUnlock()

	fields := graphql.Fields{}
	for _, col := range introspection.ComparableColumns(table) {
		fieldName := introspection.GraphQLFieldName(col)
		// MIN/MAX preserve the original column type
		fields[fieldName] = &graphql.Field{
			Type: r.mapColumnTypeToGraphQL(table, &col),
		}
		if introspection.EffectiveGraphQLType(col) == sqltype.TypeSet {
			fields[fieldName].Resolve = setColumnResolver(col)
		}
	}

	r.countAllAs(gqlcost.Plain, typeName, fields)
	objType := graphql.NewObject(graphql.ObjectConfig{
		Name:   typeName,
		Fields: fields,
	})

	r.mu.Lock()
	if cached, ok := r.aggregateCache[typeName]; ok {
		r.mu.Unlock()
		return cached
	}
	r.aggregateCache[typeName] = objType
	r.mu.Unlock()

	return objType
}

func (r *Resolver) buildCountDistinctFieldsType(table introspection.Table) *graphql.Object {
	typeName := introspection.GraphQLTypeName(table) + "CountDistinctFields"

	r.mu.RLock()
	if cached, ok := r.aggregateCache[typeName]; ok {
		r.mu.RUnlock()
		return cached
	}
	r.mu.RUnlock()

	fields := graphql.Fields{}
	for _, col := range introspection.ComparableColumns(table) {
		fieldName := introspection.GraphQLFieldName(col)
		fields[fieldName] = &graphql.Field{
			Type: graphql.NewNonNull(graphql.Int),
		}
	}

	r.countAllAs(gqlcost.Plain, typeName, fields)
	objType := graphql.NewObject(graphql.ObjectConfig{
		Name:   typeName,
		Fields: fields,
	})

	r.mu.Lock()
	if cached, ok := r.aggregateCache[typeName]; ok {
		r.mu.Unlock()
		return cached
	}
	r.aggregateCache[typeName] = objType
	r.mu.Unlock()

	return objType
}
