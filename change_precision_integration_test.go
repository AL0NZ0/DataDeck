//go:build integration

package main

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func testChangePrecision(t *testing.T, ctx context.Context, orders *changeService, s *source) {
	for _, stmt := range []string{
		"CREATE TABLE fixed_values (id INT PRIMARY KEY, amount DECIMAL(10,2), exact_value DECIMAL(24,2))",
		"INSERT INTO fixed_values VALUES (1, 1.01, 0)",
	} {
		if _, err := s.db.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	for _, stmt := range []string{
		"UPDATE fixed_values SET amount=1.239 WHERE id=1",
		"INSERT INTO fixed_values (id, amount) VALUES (2,'1.239')",
		"UPDATE fixed_values SET amount=1239e-3 WHERE id=1",
		"DELETE FROM fixed_values WHERE amount='1.239'",
		"UPDATE fixed_values SET amount=100000000 WHERE id=1",
	} {
		errValid := func(err error) bool {
			return err != nil && strings.Contains(err.Error(), "amount") && strings.Contains(err.Error(), "(10,2)") && !strings.Contains(err.Error(), "1.239")
		}
		if _, err := assessChange(ctx, s, stmt); !errValid(err) {
			t.Fatalf("lossy assessment not rejected safely: %v", err)
		}
		if _, err := orders.submit(ctx, changeRequest{Source: s.Info.ID, SQL: stmt}); !errValid(err) {
			t.Fatalf("lossy submission not rejected safely: %v", err)
		}
	}
	countRows(t, s, "SELECT COUNT(*) FROM fixed_values WHERE id=1 AND amount=1.01", 1)
	id := submitFixture(t, orders, s, "UPDATE fixed_values SET amount=12300e-4, exact_value='12345678901234567890.1200' WHERE id=1")
	approveFixture(t, orders, id)
	req := changeRequest{Source: s.Info.ID, Action: "execute", Confirm: s.Info.Name, Actor: "operator"}
	if _, err := orders.execute(ctx, id, req); err != nil {
		t.Fatal(err)
	}
	countRows(t, s, "SELECT COUNT(*) FROM fixed_values WHERE amount=1.23 AND exact_value=12345678901234567890.12", 1)

	id = submitFixture(t, orders, s, "UPDATE fixed_values SET amount=9.12 WHERE id=1")
	approveFixture(t, orders, id)
	alter := "ALTER TABLE fixed_values MODIFY amount DECIMAL(10,1)"
	if s.Info.Kind == "postgres" {
		alter = "ALTER TABLE fixed_values ALTER COLUMN amount TYPE NUMERIC(10,1)"
	}
	if _, err := s.db.ExecContext(ctx, alter); err != nil {
		t.Fatal(err)
	}
	if _, err := orders.execute(ctx, id, req); !errors.Is(err, changedTarget) {
		t.Fatalf("stale approval accepted after scale reduction: %v", err)
	}
	countRows(t, s, "SELECT COUNT(*) FROM fixed_values WHERE amount=1.2", 1)
}
