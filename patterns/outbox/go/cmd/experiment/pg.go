package main

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// runSchema is a Postgres schema holding one run's orders and outbox tables,
// the way the postgres package's tests isolate themselves. A run then counts
// only its own orders, and its relay drains only its own outbox, whatever a
// demo or an earlier run left in the public tables.
type runSchema struct {
	schema string
	dsn    string // the caller's DSN with search_path set to schema
	admin  *pgxpool.Pool
	pool   *pgxpool.Pool // search_path = schema
}

func openRunSchema(ctx context.Context, dsn, schema, schemaDir string) (*runSchema, error) {
	files, err := filepath.Glob(filepath.Join(schemaDir, "*.sql"))
	if err != nil || len(files) == 0 {
		return nil, fmt.Errorf("no schema files in %s (set -schema-dir): %v", schemaDir, err)
	}

	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("connect to postgres: %w", err)
	}
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		admin.Close()
		return nil, fmt.Errorf("create schema %s: %w", schema, err)
	}
	rs := &runSchema{schema: schema, admin: admin}

	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		rs.close(false)
		return nil, fmt.Errorf("parse dsn: %w", err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	if rs.pool, err = pgxpool.NewWithConfig(ctx, cfg); err != nil {
		rs.close(false)
		return nil, fmt.Errorf("connect in schema %s: %w", schema, err)
	}
	for _, f := range files {
		sql, err := os.ReadFile(f)
		if err != nil {
			rs.close(false)
			return nil, fmt.Errorf("read %s: %w", f, err)
		}
		if _, err := rs.pool.Exec(ctx, string(sql)); err != nil {
			rs.close(false)
			return nil, fmt.Errorf("apply %s in schema %s: %w", f, schema, err)
		}
	}
	if rs.dsn, err = withSearchPath(dsn, schema); err != nil {
		rs.close(false)
		return nil, err
	}
	return rs, nil
}

// orderIDs reads back every order the run's schema holds.
func (rs *runSchema) orderIDs(ctx context.Context) ([]string, error) {
	rows, err := rs.pool.Query(ctx, `SELECT id::text FROM orders`)
	if err != nil {
		return nil, fmt.Errorf("list orders: %w", err)
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan order id: %w", err)
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// close drops the schema unless keep is set, and releases both pools.
func (rs *runSchema) close(keep bool) {
	if rs.pool != nil {
		rs.pool.Close()
	}
	if keep {
		fmt.Printf("kept schema %s\n", rs.schema)
	} else {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if _, err := rs.admin.Exec(ctx, "DROP SCHEMA "+rs.schema+" CASCADE"); err != nil {
			fmt.Fprintf(os.Stderr, "experiment: drop schema %s: %v\n", rs.schema, err)
		}
	}
	rs.admin.Close()
}

// withSearchPath adds search_path to a URL or keyword/value DSN. pgx passes
// parameters it does not recognise to the server as run-time settings.
func withSearchPath(dsn, schema string) (string, error) {
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		u, err := url.Parse(dsn)
		if err != nil {
			return "", fmt.Errorf("parse dsn: %w", err)
		}
		q := u.Query()
		q.Set("search_path", schema)
		u.RawQuery = q.Encode()
		return u.String(), nil
	}
	return strings.TrimSpace(dsn) + " search_path=" + schema, nil
}
