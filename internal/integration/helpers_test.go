// SPDX-License-Identifier: AGPL-3.0-or-later

package integration

import (
	"bytes"
	"context"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/icodehq/icode-platform/internal/storage"
)

const testDatabaseEnv = "ICODE_TEST_DATABASE_URL"

// setupTestDatabase creates a fresh schema, applies migrations, and returns a
// DSN scoped to that schema plus a query pool on the same schema.
func setupTestDatabase(t *testing.T) (string, *pgxpool.Pool) {
	t.Helper()
	base := os.Getenv(testDatabaseEnv)
	if base == "" {
		t.Skipf("%s is not set; skipping integration test", testDatabaseEnv)
	}

	ctx := context.Background()
	admin, err := pgxpool.New(ctx, base)
	if err != nil {
		t.Fatalf("open admin pool: %v", err)
	}
	schema := "integration_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+pgx.Identifier{schema}.Sanitize()); err != nil {
		admin.Close()
		t.Fatalf("create test schema: %v", err)
	}

	dsn, err := withSearchPath(base, schema)
	if err != nil {
		admin.Close()
		t.Fatalf("build schema DSN: %v", err)
	}
	if err := storage.Migrate(ctx, dsn); err != nil {
		dropTestSchema(admin, schema)
		admin.Close()
		t.Fatalf("migrate test schema: %v", err)
	}
	queryPool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		dropTestSchema(admin, schema)
		admin.Close()
		t.Fatalf("open test query pool: %v", err)
	}

	t.Cleanup(func() {
		queryPool.Close()
		dropTestSchema(admin, schema)
		admin.Close()
	})
	return dsn, queryPool
}

func dropTestSchema(pool *pgxpool.Pool, schema string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, _ = pool.Exec(ctx, "DROP SCHEMA IF EXISTS "+pgx.Identifier{schema}.Sanitize()+" CASCADE")
}

func withSearchPath(raw, schema string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return "", err
	}
	q := u.Query()
	delete(q, "search_path")
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	return u.String(), nil
}

type workerProcess struct {
	cmd    *exec.Cmd
	stdout bytes.Buffer
	stderr bytes.Buffer
	waitCh chan error
}

func startWorkerProcess(t *testing.T, env map[string]string) *workerProcess {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestWorkerHelperProcess$")
	cmd.Env = helperEnv(env)
	p := &workerProcess{cmd: cmd, waitCh: make(chan error, 1)}
	cmd.Stdout = &p.stdout
	cmd.Stderr = &p.stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start worker helper: %v", err)
	}
	go func() {
		p.waitCh <- cmd.Wait()
	}()
	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
	})
	return p
}

func (p *workerProcess) logs() string {
	return "stdout:\n" + p.stdout.String() + "\nstderr:\n" + p.stderr.String()
}

func (p *workerProcess) terminate(t *testing.T) {
	t.Helper()
	if err := p.cmd.Process.Signal(os.Interrupt); err != nil {
		t.Fatalf("interrupt worker: %v", err)
	}
	select {
	case err := <-p.waitCh:
		if err != nil {
			t.Fatalf("worker terminate: %v\n%s", err, p.logs())
		}
	case <-time.After(5 * time.Second):
		_ = p.cmd.Process.Kill()
		t.Fatalf("worker did not stop after interrupt\n%s", p.logs())
	}
}

func helperEnv(overrides map[string]string) []string {
	env := make([]string, 0, len(os.Environ())+len(overrides))
	for _, entry := range os.Environ() {
		name, _, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(name, "ICODE_") {
			continue
		}
		env = append(env, entry)
	}
	for key, value := range overrides {
		env = append(env, key+"="+value)
	}
	return env
}
